// Copyright (C) 2019-2026 Algorand Foundation Ltd.
// This file is part of go-algorand
//
// go-algorand is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as
// published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.
//
// go-algorand is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with go-algorand.  If not, see <https://www.gnu.org/licenses/>.

package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/config"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/ledger/store/blockdb"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/util/db"
)

// chain checks that consecutive blocks are linked by their hashes.
type chain struct {
	network string
	// prev is the hash of the last block checked, valid if linked is set.
	prev   bookkeeping.BlockHash
	linked bool
}

// check verifies that blk is the block of round rnd, follows the previously
// checked block, belongs to c.network and holds the transactions its header
// commits to.
func (c *chain) check(rnd basics.Round, blk *bookkeeping.Block) error {
	if blk.Round() != rnd {
		return fmt.Errorf("round %d: block claims round %d", rnd, blk.Round())
	}
	if c.linked && blk.Branch != c.prev {
		return fmt.Errorf("round %d: block does not follow the block of round %d", rnd, rnd-1)
	}
	// Headers of early protocol versions carry no genesis ID.
	if id := blk.GenesisID(); id != "" && c.network != "" && id != c.network {
		return fmt.Errorf("round %d: block belongs to network %q, not %q", rnd, id, c.network)
	}
	// MakeGenesisBlock commits to the empty genesis payset with
	// Payset.CommitGenesis, which PaysetCommit does not reproduce.
	if rnd != 0 && !blk.ContentsMatchHeader() {
		return fmt.Errorf("round %d: transactions do not match the block header", rnd)
	}
	c.prev = blk.Hash()
	c.linked = true
	return nil
}

// checkCert verifies that cert claims to certify blk. It does not check the
// votes in cert. The genesis block has an empty certificate.
func checkCert(blk *bookkeeping.Block, cert *agreement.Certificate) error {
	rnd := blk.Round()
	if rnd == 0 {
		return nil
	}
	if cert.Round != rnd {
		return fmt.Errorf("round %d: certificate is for round %d", rnd, cert.Round)
	}
	if cert.Proposal.BlockDigest != blk.Digest() {
		return fmt.Errorf("round %d: certificate is for a different block", rnd)
	}
	return nil
}

func decodeBlock(rnd basics.Round, data []byte) (bookkeeping.Block, error) {
	var blk bookkeeping.Block
	if err := protocol.Decode(data, &blk); err != nil {
		return blk, fmt.Errorf("round %d: decoding block: %w", rnd, err)
	}
	return blk, nil
}

func decodeCert(rnd basics.Round, data []byte) (agreement.Certificate, error) {
	var cert agreement.Certificate
	if err := protocol.Decode(data, &cert); err != nil {
		return cert, fmt.Errorf("round %d: decoding certificate: %w", rnd, err)
	}
	return cert, nil
}

func verifyBlockDBGenesis(src db.Accessor, genesisFile, network string) (string, error) {
	genesis, err := bookkeeping.LoadGenesisFromFile(genesisFile)
	if err != nil {
		return "", fmt.Errorf("loading genesis file: %w", err)
	}
	if network != "" && genesis.ID() != network {
		return "", fmt.Errorf("genesis file belongs to network %q, not %q", genesis.ID(), network)
	}

	var earliest basics.Round
	var firstBlock bookkeeping.Block
	err = src.Atomic(func(ctx context.Context, tx *sql.Tx) error {
		var err error
		earliest, err = blockdb.BlockEarliest(tx)
		if err != nil {
			return err
		}
		firstBlock, err = blockdb.BlockGet(tx, earliest)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("reading source genesis block: %w", err)
	}
	if earliest != 0 || firstBlock.Round() != 0 {
		return "", fmt.Errorf("source database begins at round %d, not genesis round 0", earliest)
	}
	if firstBlock.GenesisID() != genesis.ID() {
		return "", fmt.Errorf("source genesis block belongs to network %q, not %q", firstBlock.GenesisID(), genesis.ID())
	}
	params, ok := config.Consensus[genesis.Proto]
	if !ok {
		return "", fmt.Errorf("unsupported genesis protocol %q", genesis.Proto)
	}
	if params.SupportGenesisHash && firstBlock.GenesisHash() != genesis.Hash() {
		return "", fmt.Errorf("source genesis block hash %v does not match genesis file hash %v", firstBlock.GenesisHash(), genesis.Hash())
	}
	return genesis.ID(), nil
}

type importStats struct {
	// first and next bound the imported rounds: first..next-1.
	first, next basics.Round
	// newSegments and knownSegments count block segments the archive did
	// not have and already had.
	newSegments, knownSegments int
	certsAdded                 int
	// skippedHead and skippedTail count rounds of the database outside the
	// imported range.
	skippedHead, skippedTail uint64
	// unanchored is set if the first imported block could not be checked
	// against its predecessor.
	unanchored bool
}

// importDB adds all whole segments of the block database src to the archive
// in store, creating the archive if needed. Rounds below start are left out.
// If report is not nil, it is called after each segment with the next round
// to import.
func importDB(store blockarchive.Store, src db.Accessor, network string, segmentRounds uint64, start basics.Round, report func(next basics.Round)) (stats importStats, err error) {
	var earliest, latest basics.Round
	var firstBlock bookkeeping.Block
	err = src.Atomic(func(ctx context.Context, tx *sql.Tx) (err0 error) {
		if earliest, err0 = blockdb.BlockEarliest(tx); err0 != nil {
			return err0
		}
		if latest, err0 = blockdb.BlockLatest(tx); err0 != nil {
			return err0
		}
		firstBlock, err0 = blockdb.BlockGet(tx, earliest)
		return err0
	})
	if err != nil {
		return stats, fmt.Errorf("reading block database: %w", err)
	}
	if network == "" {
		network = firstBlock.GenesisID()
	}
	if network == "" {
		return stats, errors.New("the blocks do not name their network; use --network")
	}
	a, err := blockarchive.Open(store, blockarchive.Options{Network: network, Create: true, SegmentRounds: segmentRounds})
	if err != nil {
		return stats, err
	}

	seg := basics.Round(a.SegmentRounds())
	first := a.SegmentFirst(max(earliest, start) + seg - 1)
	stats.first, stats.next = first, first
	stats.skippedHead = uint64(first - earliest)
	stats.skippedTail = uint64(latest + 1 - earliest)
	if first > latest {
		stats.skippedHead = stats.skippedTail
		stats.skippedTail = 0
		return stats, nil
	}

	c := chain{network: network}
	if first > 0 {
		// Link the first imported block to what the archive already holds.
		data, err := a.Block(first - 1)
		switch {
		case errors.Is(err, blockarchive.ErrNotFound):
			stats.unanchored = true
		case err != nil:
			return stats, err
		default:
			prev, err := decodeBlock(first-1, data)
			if err != nil {
				return stats, err
			}
			c.prev, c.linked = prev.Hash(), true
		}
	}

	for ; first+seg-1 <= latest; first += seg {
		blocks, certs, err := readDBSegment(src, &c, first, seg)
		if err != nil {
			return stats, err
		}
		existing, err := a.SegmentBlocks(first)
		known := err == nil
		if err != nil && !errors.Is(err, blockarchive.ErrNotFound) {
			return stats, err
		}
		if known {
			if len(existing) != len(blocks) {
				return stats, fmt.Errorf("round %d: existing archive segment has %d blocks, imported segment has %d", first, len(existing), len(blocks))
			}
			for i := range blocks {
				if !bytes.Equal(existing[i], blocks[i]) {
					return stats, fmt.Errorf("round %d: %w", first+basics.Round(i), blockarchive.ErrConflict)
				}
			}
		}
		added, err := a.PutCerts(first, certs)
		if err != nil {
			return stats, err
		}
		if err = a.PutBlocks(first, blocks); err != nil {
			return stats, err
		}
		if known {
			stats.knownSegments++
		} else {
			stats.newSegments++
		}
		stats.certsAdded += added
		stats.next = first + seg
		if report != nil {
			report(stats.next)
		}
	}
	stats.skippedTail = uint64(latest + 1 - stats.next)
	return stats, nil
}

// readDBSegment reads and checks the blocks and certificates of rounds
// first..first+seg-1 from a block database. It returns them re-encoded, so
// that databases written by different versions of the node yield the same
// bytes for the same block.
func readDBSegment(src db.Accessor, c *chain, first, seg basics.Round) (blocks, certs [][]byte, err error) {
	blocks = make([][]byte, 0, seg)
	certs = make([][]byte, 0, seg)
	start := *c
	err = src.Atomic(func(ctx context.Context, tx *sql.Tx) error {
		// Atomic may run this function again after a busy database.
		blocks, certs = blocks[:0], certs[:0]
		*c = start
		rows, err := tx.QueryContext(ctx, "SELECT rnd, blkdata, certdata FROM blocks WHERE rnd >= ? AND rnd < ? ORDER BY rnd", first, first+seg)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var rnd basics.Round
			var blkdata, certdata []byte
			if err = rows.Scan(&rnd, &blkdata, &certdata); err != nil {
				return err
			}
			if want := first + basics.Round(len(blocks)); rnd != want {
				return fmt.Errorf("round %d is missing from the block database", want)
			}
			blk, err := decodeBlock(rnd, blkdata)
			if err == nil {
				err = c.check(rnd, &blk)
			}
			var cert agreement.Certificate
			if err == nil {
				cert, err = decodeCert(rnd, certdata)
			}
			if err == nil {
				err = checkCert(&blk, &cert)
			}
			if err != nil {
				return err
			}
			blocks = append(blocks, protocol.Encode(&blk))
			certs = append(certs, protocol.Encode(&cert))
		}
		return rows.Err()
	})
	if err == nil && basics.Round(len(blocks)) != seg {
		err = fmt.Errorf("round %d is missing from the block database", first+basics.Round(len(blocks)))
	}
	if err != nil {
		*c = start
	}
	return blocks, certs, err
}

type verifyStats struct {
	blocks, certs int
	// multiCertRounds counts rounds with more than one certificate.
	multiCertRounds int
}

// verifyArchive checks all blocks from round 0 to a.NextRound and their
// certificates.
func verifyArchive(a *blockarchive.Archive) (stats verifyStats, err error) {
	next, err := a.NextRound()
	if err != nil {
		return stats, err
	}
	c := chain{network: a.Network()}
	seg := basics.Round(a.SegmentRounds())
	for first := basics.Round(0); first < next; first += seg {
		blocks, err := a.SegmentBlocks(first)
		if err != nil {
			return stats, err
		}
		certs, err := a.SegmentCerts(first)
		if err != nil {
			return stats, err
		}
		for i, data := range blocks {
			rnd := first + basics.Round(i)
			blk, err := decodeBlock(rnd, data)
			if err != nil {
				return stats, err
			}
			if err = c.check(rnd, &blk); err != nil {
				return stats, err
			}
			stats.blocks++
			if len(certs[i]) == 0 {
				return stats, fmt.Errorf("round %d: no certificate", rnd)
			}
			if len(certs[i]) > 1 {
				stats.multiCertRounds++
			}
			for _, certdata := range certs[i] {
				cert, err := decodeCert(rnd, certdata)
				if err != nil {
					return stats, err
				}
				if err = checkCert(&blk, &cert); err != nil {
					return stats, err
				}
				stats.certs++
			}
		}
	}
	return stats, nil
}

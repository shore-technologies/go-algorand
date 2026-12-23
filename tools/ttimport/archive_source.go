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
	"fmt"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/ledger/store/blockdb"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/util/db"
)

type archiveSource struct {
	archive *blockarchive.Archive
}

func openArchiveSource(path, genesisID string, genesisHash crypto.Digest) (*archiveSource, basics.Round, error) {
	archive, err := blockarchive.Open(blockarchive.NewFSStore(path), blockarchive.Options{Network: genesisID})
	if err != nil {
		return nil, 0, fmt.Errorf("opening block archive %s: %w", path, err)
	}
	source := &archiveSource{archive: archive}
	first, err := source.block(0)
	if err != nil {
		return nil, 0, fmt.Errorf("block archive %s has no genesis block: %w", path, err)
	}
	// Every block, including round 0, names the genesis hash in its header.
	// Block 0's own hash is a different value.
	archiveGenesisHash := first.GenesisHash()
	if archiveGenesisHash != genesisHash {
		return nil, 0, fmt.Errorf("block archive %s genesis hash %v does not match data directory genesis hash %v (genesis ID %q)", path, archiveGenesisHash, genesisHash, genesisID)
	}
	next, err := archive.NextRound()
	if err != nil {
		return nil, 0, fmt.Errorf("reading block archive %s tip: %w", path, err)
	}
	if next == 0 {
		return nil, 0, fmt.Errorf("block archive %s has no complete segments", path)
	}
	tip := next - 1
	last, err := source.block(tip)
	if err != nil {
		return nil, 0, fmt.Errorf("reading block archive %s tip at round %d: %w", path, tip, err)
	}
	if tip > 0 && last.GenesisHash() != genesisHash {
		return nil, 0, fmt.Errorf("block archive %s belongs to a different genesis (tip genesis hash %v)", path, last.GenesisHash())
	}
	return source, tip, nil
}

func (s *archiveSource) block(round basics.Round) (bookkeeping.Block, error) {
	data, err := s.archive.Block(round)
	if err != nil {
		return bookkeeping.Block{}, fmt.Errorf("reading round %d: %w", round, err)
	}
	var block bookkeeping.Block
	if err = protocol.Decode(data, &block); err != nil {
		return bookkeeping.Block{}, fmt.Errorf("decoding round %d: %w", round, err)
	}
	if block.Round() != round {
		return bookkeeping.Block{}, fmt.Errorf("round %d contains block %d", round, block.Round())
	}
	return block, nil
}

func (s *archiveSource) blockCert(round basics.Round) (bookkeeping.Block, agreement.Certificate, error) {
	block, err := s.block(round)
	if err != nil {
		return bookkeeping.Block{}, agreement.Certificate{}, err
	}
	if round == 0 {
		return block, agreement.Certificate{}, nil
	}
	certificates, err := s.archive.Certs(round)
	if err != nil {
		return bookkeeping.Block{}, agreement.Certificate{}, fmt.Errorf("reading certificate for round %d: %w", round, err)
	}
	for _, data := range certificates {
		var cert agreement.Certificate
		if protocol.Decode(data, &cert) == nil && cert.Round == round && cert.Proposal.BlockDigest == block.Digest() {
			return block, cert, nil
		}
	}
	return bookkeeping.Block{}, agreement.Certificate{}, fmt.Errorf("block archive has no certificate matching round %d", round)
}

func (s *archiveSource) header(round basics.Round) (bookkeeping.BlockHeader, bool) {
	block, err := s.block(round)
	if err != nil {
		return bookkeeping.BlockHeader{}, false
	}
	return block.BlockHeader, true
}

func (s *archiveSource) tailStart(tip basics.Round) basics.Round {
	segmentRounds := basics.Round(s.archive.SegmentRounds())
	if segmentRounds == 0 || tip < segmentRounds-1 {
		return 0
	}
	return tip - (segmentRounds - 1)
}

func copyArchiveBlocks(source *archiveSource, dstPath string, lo, hi basics.Round) (bool, error) {
	if lo > hi {
		return false, fmt.Errorf("invalid block range %d..%d", lo, hi)
	}
	dst, err := db.MakeAccessor(dstPath, false, false)
	if err != nil {
		return false, err
	}
	defer dst.Close()
	tx, err := dst.Handle.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err = blockdb.BlockInit(tx, nil); err != nil {
		return false, err
	}
	dstNext, err := blockdb.BlockNext(tx)
	if err != nil {
		return false, err
	}
	// A ledger that has followed its node past the archive's last full
	// segment holds rounds the archive does not have yet. Leave them alone:
	// replacing them with the archive's tail would lose them.
	if dstNext > hi+1 {
		return false, nil
	}
	if dstNext > hi {
		dstEarliest, earliestErr := blockdb.BlockEarliest(tx)
		if earliestErr == nil && dstEarliest <= lo {
			return false, nil
		}
	}
	if _, err = tx.Exec("DELETE FROM blocks"); err != nil {
		return false, err
	}
	for round := lo; ; round++ {
		block, cert, readErr := source.blockCert(round)
		if readErr != nil {
			return false, readErr
		}
		_, err = tx.Exec("INSERT INTO blocks (rnd, proto, hdrdata, blkdata, certdata) VALUES (?, ?, ?, ?, ?)",
			block.Round(), block.CurrentProtocol, protocol.Encode(&block.BlockHeader), protocol.Encode(&block), protocol.Encode(&cert))
		if err != nil {
			return false, err
		}
		if round == hi {
			break
		}
	}
	return true, tx.Commit()
}

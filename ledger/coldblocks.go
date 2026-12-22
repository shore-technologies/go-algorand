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

package ledger

import (
	"errors"
	"fmt"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/ledgercore"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/util/metrics"
)

// coldBlocks answers reads of blocks the block database no longer holds from
// a shared block archive. The ledger only reads the archive; another process
// keeps it up to date. The block database does not forget a block before the
// archive holds it, so every committed round stays readable.
type coldBlocks struct {
	archive *blockarchive.Archive
}

// openColdBlocks opens the archive in dir and checks that it belongs to the
// network that starts with genesis.
func openColdBlocks(dir string, genesis bookkeeping.Block) (*coldBlocks, error) {
	archive, err := blockarchive.Open(blockarchive.NewFSStore(dir), blockarchive.Options{})
	if err != nil {
		return nil, err
	}
	cb := &coldBlocks{archive: archive}
	blk, err := cb.block(0)
	if err != nil {
		return nil, fmt.Errorf("block archive %s: reading the genesis block: %w", dir, err)
	}
	if blk.Hash() != genesis.Hash() {
		return nil, fmt.Errorf("block archive %s belongs to another network: its genesis block is %v, not %v", dir, blk.Hash(), genesis.Hash())
	}
	return cb, nil
}

// next returns the first round the archive has no block for.
func (cb *coldBlocks) next() (basics.Round, error) {
	return cb.archive.NextRound()
}

func (cb *coldBlocks) encodedBlock(r basics.Round) ([]byte, error) {
	data, err := cb.archive.Block(r)
	if errors.Is(err, blockarchive.ErrNotFound) {
		return nil, ledgercore.ErrNoEntry{Round: r}
	}
	return data, err
}

func (cb *coldBlocks) block(r basics.Round) (blk bookkeeping.Block, err error) {
	data, err := cb.encodedBlock(r)
	if err != nil {
		return
	}
	if err = protocol.Decode(data, &blk); err != nil {
		return blk, fmt.Errorf("block archive: decoding block %d: %w", r, err)
	}
	if blk.Round() != r {
		return blk, fmt.Errorf("block archive: record of round %d holds block %d", r, blk.Round())
	}
	ledgerColdBlockCount.Inc(nil)
	return
}

// encodedBlockCert returns the block of round r and a certificate for it. The
// archive may hold several certificates for one round; any of them that
// certifies the block will do.
func (cb *coldBlocks) encodedBlockCert(r basics.Round) (blkdata []byte, certdata []byte, err error) {
	blk, cert, err := cb.blockCert(r)
	if err != nil {
		return
	}
	// The archive keeps the canonical encodings, so encoding again
	// reproduces what it holds.
	return protocol.Encode(&blk), protocol.Encode(&cert), nil
}

func (cb *coldBlocks) blockCert(r basics.Round) (blk bookkeeping.Block, cert agreement.Certificate, err error) {
	blk, err = cb.block(r)
	if err != nil {
		return
	}
	if r == 0 {
		// The genesis block has an empty certificate.
		return
	}
	certs, err := cb.archive.Certs(r)
	if errors.Is(err, blockarchive.ErrNotFound) {
		err = ledgercore.ErrNoEntry{Round: r}
	}
	if err != nil {
		return
	}
	digest := blk.Digest()
	for _, data := range certs {
		var c agreement.Certificate
		if protocol.Decode(data, &c) != nil {
			continue
		}
		if c.Round == r && c.Proposal.BlockDigest == digest {
			return blk, c, nil
		}
	}
	return blk, cert, fmt.Errorf("block archive: no certificate of round %d certifies its block", r)
}

var ledgerColdBlockCount = metrics.NewCounter("ledger_blockq_cold_block_count", "blocks read from the block archive")

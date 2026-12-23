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
	"context"
	"errors"
	"testing"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
)

// writeTestArchive fills dir with rounds 0..last of a chain whose genesis
// hash is genesisHash, in segments of one round, and returns the blocks.
func writeTestArchive(t *testing.T, dir, genesisID string, genesisHash crypto.Digest, last basics.Round) []bookkeeping.Block {
	t.Helper()
	archive, err := blockarchive.Open(blockarchive.NewFSStore(dir), blockarchive.Options{Network: genesisID, Create: true, SegmentRounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	var blocks []bookkeeping.Block
	for round := basics.Round(0); round <= last; round++ {
		var block bookkeeping.Block
		block.BlockHeader.Round = round
		block.BlockHeader.GenesisID = genesisID
		block.BlockHeader.GenesisHash = genesisHash
		blocks = append(blocks, block)
		if round > 0 {
			cert := agreement.Certificate{Round: round}
			cert.Proposal.BlockDigest = block.Digest()
			if _, err = archive.PutCerts(round, [][]byte{protocol.Encode(&cert)}); err != nil {
				t.Fatal(err)
			}
		}
		if err = archive.PutBlocks(round, [][]byte{protocol.Encode(&block)}); err != nil {
			t.Fatal(err)
		}
	}
	return blocks
}

func TestArchiveSourceServesItsRoundsAndRefusesOtherNetworks(t *testing.T) {
	genesisHash := crypto.Hash([]byte("fnet genesis"))
	dir := t.TempDir()
	writeTestArchive(t, dir, "fnet-v1", genesisHash, 3)

	if _, err := openArchiveSource(dir, "fnet-v1", crypto.Hash([]byte("other"))); err == nil {
		t.Fatal("opened an archive of another network")
	}
	if _, err := openArchiveSource(dir, "mainnet-v1.0", genesisHash); err == nil {
		t.Fatal("opened an archive under another network ID")
	}
	source, err := openArchiveSource(dir, "fnet-v1", genesisHash)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tip, err := source.latestRound(ctx)
	if err != nil || tip != 3 {
		t.Fatalf("latest round = %d, err = %v", tip, err)
	}
	id, hash, err := source.genesis(ctx)
	if err != nil || id != "fnet-v1" || hash != genesisHash {
		t.Fatalf("genesis = %q %v, err = %v", id, hash, err)
	}
	bc, err := source.blockCert(ctx, 2)
	if err != nil || bc.Block.Round() != 2 || bc.Certificate.Round != 2 {
		t.Fatalf("block 2 = round %d, cert round %d, err = %v", bc.Block.Round(), bc.Certificate.Round, err)
	}
	if _, err = source.blockCert(ctx, 4); !errors.Is(err, errSourceBehind) {
		t.Fatalf("round past the archive: err = %v, want %v", err, errSourceBehind)
	}
}

// TestChainedSourceHandsOverFromArchiveToNode is the tip handover: the
// archive holds rounds the node has pruned, the node holds rounds the
// archive does not have yet, and the follower sees one continuous source.
func TestChainedSourceHandsOverFromArchiveToNode(t *testing.T) {
	genesisHash := crypto.Hash([]byte("fnet genesis"))
	dir := t.TempDir()
	blocks := writeTestArchive(t, dir, "fnet-v1", genesisHash, 5)
	archive, err := openArchiveSource(dir, "fnet-v1", genesisHash)
	if err != nil {
		t.Fatal(err)
	}
	// the node has pruned everything the archive holds and has two more
	node := &testSource{tip: 7, blocks: map[basics.Round]rpcs.EncodedBlockCert{}}
	for round := basics.Round(6); round <= 7; round++ {
		var block bookkeeping.Block
		block.BlockHeader.Round = round
		node.blocks[round] = rpcs.EncodedBlockCert{Block: block, Certificate: agreement.Certificate{Round: round}}
	}
	source := &chainedSource{sources: []blockSource{archive, node}}
	ctx := context.Background()

	tip, err := source.latestRound(ctx)
	if err != nil || tip != 7 {
		t.Fatalf("latest round = %d, err = %v", tip, err)
	}
	for round := basics.Round(1); round <= 7; round++ {
		bc, err := source.blockCert(ctx, round)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if bc.Block.Round() != round {
			t.Fatalf("round %d: got block %d", round, bc.Block.Round())
		}
		if round <= 5 && bc.Block.GenesisHash() != blocks[round].GenesisHash() {
			t.Fatalf("round %d did not come from the archive", round)
		}
	}
	if _, err = source.blockCert(ctx, 8); !errors.Is(err, errSourceBehind) {
		t.Fatalf("round past both: err = %v, want %v", err, errSourceBehind)
	}

	// the node down: the archive's rounds still come through, the tip is
	// the archive's, and the node's rounds report its error
	node.err = errSourceUnavailable
	tip, err = source.latestRound(ctx)
	if err != nil || tip != 5 {
		t.Fatalf("latest round with the node down = %d, err = %v", tip, err)
	}
	if _, err = source.blockCert(ctx, 3); err != nil {
		t.Fatalf("archive round with the node down: %v", err)
	}
	if _, err = source.blockCert(ctx, 6); !errors.Is(err, errSourceUnavailable) {
		t.Fatalf("node round with the node down: err = %v", err)
	}
}

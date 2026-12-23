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
	"path/filepath"
	"strings"
	"testing"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/util/db"
)

func TestArchiveSourceValidatesGenesisAndCopiesRange(t *testing.T) {
	archiveDir := t.TempDir()
	// As on a real chain, round 0 names the genesis hash in its header, and
	// that hash differs from the hash of block 0 itself.
	genesisHash := crypto.Hash([]byte("testnet-v1.0 genesis"))
	genesis := bookkeeping.Block{}
	genesis.BlockHeader.GenesisHash = genesisHash
	blocks := []bookkeeping.Block{genesis}
	for round := basics.Round(1); round <= 2; round++ {
		block := bookkeeping.Block{}
		block.BlockHeader.Round = round
		block.BlockHeader.GenesisHash = genesisHash
		blocks = append(blocks, block)
	}
	archive, err := blockarchive.Open(blockarchive.NewFSStore(archiveDir), blockarchive.Options{
		Network:       "testnet-v1.0",
		Create:        true,
		SegmentRounds: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, block := range blocks {
		if err = archive.PutBlocks(block.Round(), [][]byte{protocol.Encode(&block)}); err != nil {
			t.Fatal(err)
		}
		if block.Round() > 0 {
			cert := agreement.Certificate{Round: block.Round()}
			cert.Proposal.BlockDigest = block.Digest()
			if _, err = archive.PutCerts(block.Round(), [][]byte{protocol.Encode(&cert)}); err != nil {
				t.Fatal(err)
			}
		}
	}

	source, tip, err := openArchiveSource(archiveDir, "testnet-v1.0", genesisHash)
	if err != nil {
		t.Fatal(err)
	}
	if tip != 2 {
		t.Fatalf("tip = %d, want 2", tip)
	}
	if _, _, err = openArchiveSource(archiveDir, "mainnet-v1.0", genesisHash); err == nil {
		t.Fatal("opened an archive with a different network ID")
	}
	wrongGenesis := genesisHash
	wrongGenesis[0]++
	if _, _, err = openArchiveSource(archiveDir, "testnet-v1.0", wrongGenesis); err == nil || !strings.Contains(err.Error(), wrongGenesis.String()) {
		t.Fatal("opened an archive with a different genesis hash")
	}
	blockZeroHash := crypto.Digest(genesis.Hash())
	if _, _, err = openArchiveSource(archiveDir, "testnet-v1.0", blockZeroHash); err == nil {
		t.Fatal("accepted the hash of block 0 as the genesis hash")
	}

	dstPath := filepath.Join(t.TempDir(), blockDBFile)
	copied, err := copyArchiveBlocks(source, dstPath, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !copied {
		t.Fatal("archive block range was not copied")
	}
	dst, err := db.MakeAccessor(dstPath, true, false)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	var first, last, count int
	if err = dst.Handle.QueryRow("SELECT MIN(rnd), MAX(rnd), COUNT(*) FROM blocks").Scan(&first, &last, &count); err != nil {
		t.Fatal(err)
	}
	if first != 1 || last != 2 || count != 2 {
		t.Fatalf("copied rounds = %d..%d (%d blocks), want 1..2 (2 blocks)", first, last, count)
	}
	var blockData, certData []byte
	if err = dst.Handle.QueryRow("SELECT blkdata, certdata FROM blocks WHERE rnd = 2").Scan(&blockData, &certData); err != nil {
		t.Fatal(err)
	}
	var gotBlock bookkeeping.Block
	var gotCert agreement.Certificate
	if err = protocol.Decode(blockData, &gotBlock); err != nil {
		t.Fatal(err)
	}
	if err = protocol.Decode(certData, &gotCert); err != nil {
		t.Fatal(err)
	}
	if gotBlock.Round() != 2 || gotCert.Round != 2 || gotCert.Proposal.BlockDigest != gotBlock.Digest() {
		t.Fatalf("copied block/certificate do not match: block round %d, certificate round %d", gotBlock.Round(), gotCert.Round)
	}

	// A ledger that followed its node past the archive holds rounds the
	// archive lacks. A restart must leave them in place.
	ahead := bookkeeping.Block{}
	ahead.BlockHeader.Round = 4
	ahead.BlockHeader.GenesisHash = genesisHash
	if _, err = dst.Handle.Exec("INSERT INTO blocks (rnd, proto, hdrdata, blkdata, certdata) VALUES (?, ?, ?, ?, ?)",
		4, "", protocol.Encode(&ahead.BlockHeader), protocol.Encode(&ahead), []byte{}); err != nil {
		t.Fatal(err)
	}
	copied, err = copyArchiveBlocks(source, dstPath, 1, 2)
	if err != nil || copied {
		t.Fatalf("copy into a block database ahead of the archive: copied = %v, err = %v", copied, err)
	}
	if err = dst.Handle.QueryRow("SELECT MIN(rnd), MAX(rnd), COUNT(*) FROM blocks").Scan(&first, &last, &count); err != nil {
		t.Fatal(err)
	}
	if first != 1 || last != 4 || count != 3 {
		t.Fatalf("rounds after the skipped copy = %d..%d (%d blocks), want 1..4 (3 blocks)", first, last, count)
	}
}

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
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/ledgercore"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/ledger/store/blockdb"
	"github.com/algorand/go-algorand/logging"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/test/partitiontest"
	"github.com/algorand/go-algorand/util/db"
)

const coldTestSegment = 10

func coldTestChain(n int) []blockEntry {
	chain := make([]blockEntry, n)
	for i := range chain {
		chain[i] = randomBlock(basics.Round(i))
		chain[i].cert.Proposal.BlockDigest = chain[i].block.Digest()
	}
	chain[0].cert = agreement.Certificate{}
	return chain
}

// coldTestArchive writes the first segments*coldTestSegment rounds of chain
// to a new archive and returns its directory.
func coldTestArchive(t *testing.T, chain []blockEntry, segments int) string {
	dir := t.TempDir()
	a, err := blockarchive.Open(blockarchive.NewFSStore(dir), blockarchive.Options{Network: "cold-test", Create: true, SegmentRounds: coldTestSegment})
	require.NoError(t, err)
	for s := 0; s < segments; s++ {
		first := s * coldTestSegment
		blocks := make([][]byte, coldTestSegment)
		certs := make([][]byte, coldTestSegment)
		for i := range blocks {
			e := chain[first+i]
			blocks[i] = protocol.Encode(&e.block)
			if first+i != 0 {
				certs[i] = protocol.Encode(&e.cert)
			}
		}
		require.NoError(t, a.PutBlocks(basics.Round(first), blocks))
		_, err = a.PutCerts(basics.Round(first), certs)
		require.NoError(t, err)
	}
	return dir
}

func coldTestQueue(t *testing.T, chain []blockEntry, cold *coldBlocks) (*blockQueue, db.Pair) {
	blockDBs, err := db.OpenPair(t.Name()+".block.sqlite", true)
	require.NoError(t, err)
	t.Cleanup(blockDBs.Close)
	log := logging.TestingLog(t)
	err = blockDBs.Wdb.Atomic(func(ctx context.Context, tx *sql.Tx) error {
		if err0 := initBlocksDB(tx, log, []bookkeeping.Block{}, false); err0 != nil {
			return err0
		}
		for _, e := range chain {
			if err0 := blockdb.BlockPut(tx, e.block, e.cert); err0 != nil {
				return err0
			}
		}
		return nil
	})
	require.NoError(t, err)
	l := &Ledger{log: log, blockDBs: blockDBs, trackers: trackerRegistry{log: log}}
	bq, _ := newBlockQueue(l)
	bq.cold = cold
	require.NoError(t, bq.start())
	t.Cleanup(bq.stop)
	return bq, blockDBs
}

func coldTestEarliest(t *testing.T, blockDBs db.Pair) (earliest basics.Round) {
	err := blockDBs.Rdb.Atomic(func(ctx context.Context, tx *sql.Tx) (err0 error) {
		earliest, err0 = blockdb.BlockEarliest(tx)
		return
	})
	require.NoError(t, err)
	return
}

// TestColdBlocks checks that the block queue forgets only blocks the archive
// holds and answers reads of forgotten rounds from the archive.
func TestColdBlocks(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	const rounds = 55
	chain := coldTestChain(rounds + 1)
	// The archive holds rounds 0..39; rounds 40..55 exist only in the database.
	dir := coldTestArchive(t, chain, 4)
	cold, err := openColdBlocks(dir, chain[0].block)
	require.NoError(t, err)
	bq, blockDBs := coldTestQueue(t, chain[:rounds], cold)
	bq.updateColdProgress()

	// With no tracker asking for blocks, committing a block lets the syncer
	// forget every earlier one. The archive holds it back at round 40.
	require.NoError(t, bq.putBlock(chain[rounds].block, chain[rounds].cert))
	bq.waitCommit(rounds)
	require.Eventually(t, func() bool { return coldTestEarliest(t, blockDBs) == 40 }, 10*time.Second, 10*time.Millisecond)
	// It stays there.
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, basics.Round(40), coldTestEarliest(t, blockDBs))

	for _, r := range []basics.Round{0, 1, 9, 10, 39, 40, rounds} {
		want := chain[r]
		blk, err := bq.getBlock(r)
		require.NoError(t, err, "round %d", r)
		require.Equal(t, want.block, blk)

		hdr, err := bq.getBlockHdr(r)
		require.NoError(t, err, "round %d", r)
		require.Equal(t, want.block.BlockHeader, hdr)

		blk, cert, err := bq.getBlockCert(r)
		require.NoError(t, err, "round %d", r)
		require.Equal(t, want.block, blk)
		require.Equal(t, want.cert, cert)

		blkdata, certdata, err := bq.getEncodedBlockCert(r)
		require.NoError(t, err, "round %d", r)
		require.Equal(t, protocol.Encode(&want.block), blkdata)
		require.Equal(t, protocol.Encode(&want.cert), certdata)
	}

	// A round that is not committed is not looked up in the archive.
	_, err = bq.getBlock(rounds + 1)
	var noEntry ledgercore.ErrNoEntry
	require.True(t, errors.As(err, &noEntry))
	require.Equal(t, basics.Round(rounds), noEntry.Latest)
}

// TestColdBlocksGrowingArchive checks that blocks are forgotten as the
// archive catches up.
func TestColdBlocksGrowingArchive(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	const rounds = 35
	chain := coldTestChain(rounds + 2)
	dir := coldTestArchive(t, chain, 1)
	cold, err := openColdBlocks(dir, chain[0].block)
	require.NoError(t, err)
	bq, blockDBs := coldTestQueue(t, chain[:rounds], cold)
	bq.updateColdProgress()

	require.NoError(t, bq.putBlock(chain[rounds].block, chain[rounds].cert))
	bq.waitCommit(rounds)
	require.Eventually(t, func() bool { return coldTestEarliest(t, blockDBs) == 10 }, 10*time.Second, 10*time.Millisecond)

	// Another process adds two segments.
	a, err := blockarchive.Open(blockarchive.NewFSStore(dir), blockarchive.Options{})
	require.NoError(t, err)
	for _, first := range []int{10, 20} {
		blocks := make([][]byte, coldTestSegment)
		certs := make([][]byte, coldTestSegment)
		for i := range blocks {
			blocks[i] = protocol.Encode(&chain[first+i].block)
			certs[i] = protocol.Encode(&chain[first+i].cert)
		}
		require.NoError(t, a.PutBlocks(basics.Round(first), blocks))
		_, err = a.PutCerts(basics.Round(first), certs)
		require.NoError(t, err)
	}
	bq.updateColdProgress()

	require.NoError(t, bq.putBlock(chain[rounds+1].block, chain[rounds+1].cert))
	bq.waitCommit(rounds + 1)
	require.Eventually(t, func() bool { return coldTestEarliest(t, blockDBs) == 30 }, 10*time.Second, 10*time.Millisecond)
	blk, err := bq.getBlock(25)
	require.NoError(t, err)
	require.Equal(t, chain[25].block, blk)
}

// TestColdBlocksOtherNetwork checks that an archive of another network is refused.
func TestColdBlocksOtherNetwork(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	dir := coldTestArchive(t, coldTestChain(coldTestSegment), 1)
	_, err := openColdBlocks(dir, coldTestChain(1)[0].block)
	require.ErrorContains(t, err, "belongs to another network")

	_, err = openColdBlocks(t.TempDir(), coldTestChain(1)[0].block)
	require.Error(t, err)
}

// TestColdBlocksWrongCert checks that a certificate for another block is not
// returned with a block.
func TestColdBlocksWrongCert(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := coldTestChain(coldTestSegment)
	chain[3].cert.Proposal.BlockDigest = chain[4].block.Digest()
	dir := coldTestArchive(t, chain, 1)
	cold, err := openColdBlocks(dir, chain[0].block)
	require.NoError(t, err)

	_, _, err = cold.blockCert(3)
	require.ErrorContains(t, err, "no certificate of round 3")
	_, _, err = cold.blockCert(2)
	require.NoError(t, err)
	blk, err := cold.block(3)
	require.NoError(t, err)
	require.Equal(t, chain[3].block, blk)
}

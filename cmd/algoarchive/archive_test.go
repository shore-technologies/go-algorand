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
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/ledger/store/blockdb"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/test/partitiontest"
	"github.com/algorand/go-algorand/util/db"
)

const testSegRounds = 10

type testEntry struct {
	block bookkeeping.Block
	cert  agreement.Certificate
}

// makeChain returns n linked blocks starting at round 0, each with a
// certificate naming it. Chains with different timestamps share no blocks.
func makeChain(t *testing.T, n int, timestamp int64) []testEntry {
	var genesis bookkeeping.Block
	genesis.CurrentProtocol = protocol.ConsensusCurrentVersion
	genesis.BlockHeader.GenesisID = "testnet"
	genesis.TimeStamp = timestamp
	genesis.RewardsPool = basics.Address{1}
	genesis.FeeSink = basics.Address{2}
	return extendChain(t, []testEntry{{block: genesis}}, n)
}

// extendChain returns a copy of chain with blocks added up to a length of n.
func extendChain(t *testing.T, chain []testEntry, n int) []testEntry {
	chain = append([]testEntry(nil), chain...)
	for len(chain) < n {
		blk := bookkeeping.MakeBlock(chain[len(chain)-1].block.BlockHeader)
		commit, err := blk.PaysetCommit()
		require.NoError(t, err)
		blk.TxnCommitments = commit
		var cert agreement.Certificate
		cert.Round = blk.Round()
		cert.Proposal.BlockDigest = blk.Digest()
		chain = append(chain, testEntry{block: blk, cert: cert})
	}
	return chain
}

// makeBlockDB writes chain to a new block database, the way a node would.
func makeBlockDB(t *testing.T, chain []testEntry) db.Accessor {
	return makeBlockDBAt(t, filepath.Join(t.TempDir(), "ledger.block.sqlite"), chain)
}

func makeBlockDBAt(t *testing.T, path string, chain []testEntry) db.Accessor {
	wdb, err := db.MakeAccessor(path, false, false)
	require.NoError(t, err)
	t.Cleanup(wdb.Close)
	err = wdb.Atomic(func(ctx context.Context, tx *sql.Tx) error {
		if err := blockdb.BlockInit(tx, []bookkeeping.Block{chain[0].block}); err != nil {
			return err
		}
		for _, e := range chain[1:] {
			if err := blockdb.BlockPut(tx, e.block, e.cert); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	return wdb
}

func writeGenesisFile(t *testing.T, genesis bookkeeping.Genesis) string {
	path := filepath.Join(t.TempDir(), "genesis.json")
	require.NoError(t, os.WriteFile(path, protocol.EncodeJSON(genesis), 0600))
	return path
}

func TestVerifyBlockDBGenesis(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	genesis := bookkeeping.Genesis{
		Network:  "testnet",
		SchemaID: "v1",
		Proto:    protocol.ConsensusCurrentVersion,
	}
	block := bookkeeping.Block{BlockHeader: bookkeeping.BlockHeader{
		Round:           0,
		GenesisID:       genesis.ID(),
		GenesisHash:     genesis.Hash(),
		CurrentProtocol: genesis.Proto,
	}}
	chain := extendChain(t, []testEntry{{block: block}}, 25)
	dbPath := filepath.Join(t.TempDir(), "ledger.block.sqlite")
	source := makeBlockDBAt(t, dbPath, chain)

	got, err := verifyBlockDBGenesis(source, writeGenesisFile(t, genesis), genesis.ID())
	require.NoError(t, err)
	require.Equal(t, genesis.ID(), got)

	wrongHash := genesis
	wrongHash.Timestamp++
	_, err = verifyBlockDBGenesis(source, writeGenesisFile(t, wrongHash), genesis.ID())
	require.ErrorContains(t, err, "genesis block hash")

	wrongID := genesis
	wrongID.SchemaID = "other"
	_, err = verifyBlockDBGenesis(source, writeGenesisFile(t, wrongID), genesis.ID())
	require.ErrorContains(t, err, "genesis file belongs to network")
}

func TestImportDBReadOnlySource(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 25, 0)
	dbPath := filepath.Join(t.TempDir(), "ledger.block.sqlite")
	writable := makeBlockDBAt(t, dbPath, chain)
	readonly, err := db.MakeAccessor(dbPath, true, false)
	require.NoError(t, err)
	defer readonly.Close()

	stats, err := importDB(blockarchive.NewFSStore(t.TempDir()), readonly, "testnet", testSegRounds, 0, nil)
	require.NoError(t, err)
	require.Equal(t, 2, stats.newSegments)

	var latest basics.Round
	require.NoError(t, writable.Atomic(func(ctx context.Context, tx *sql.Tx) error {
		var getErr error
		latest, getErr = blockdb.BlockLatest(tx)
		return getErr
	}))
	require.Equal(t, basics.Round(24), latest)
}

func forgetBefore(t *testing.T, wdb db.Accessor, rnd basics.Round) {
	err := wdb.Atomic(func(ctx context.Context, tx *sql.Tx) error {
		return blockdb.BlockForgetBefore(tx, rnd)
	})
	require.NoError(t, err)
}

func TestImportAndVerify(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 35, 0)
	store := blockarchive.NewFSStore(t.TempDir())

	// The first node's database fills three segments, with 5 rounds left over.
	stats, err := importDB(store, makeBlockDB(t, chain), "", testSegRounds, 0, nil)
	require.NoError(t, err)
	require.Equal(t, importStats{first: 0, next: 30, newSegments: 3, certsAdded: 30, skippedTail: 5}, stats)

	a, err := blockarchive.Open(store, blockarchive.Options{})
	require.NoError(t, err)
	require.Equal(t, "testnet", a.Network())
	vstats, err := verifyArchive(a)
	require.NoError(t, err)
	require.Equal(t, verifyStats{blocks: 30, certs: 30}, vstats)

	data, err := a.Block(17)
	require.NoError(t, err)
	require.Equal(t, protocol.Encode(&chain[17].block), data)

	// Importing the same database again adds nothing.
	stats, err = importDB(store, makeBlockDB(t, chain), "", 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, importStats{first: 0, next: 30, knownSegments: 3, skippedTail: 5}, stats)

	// A second node saw the same blocks, but certified rounds 4, 12 and 13
	// in a later period. Its database also reaches further, and it has
	// pruned the first 7 rounds.
	other := extendChain(t, chain, 50)
	for _, rnd := range []int{4, 12, 13} {
		other[rnd].cert.Period = 1
	}
	otherDB := makeBlockDB(t, other)
	forgetBefore(t, otherDB, 7)
	stats, err = importDB(store, otherDB, "", 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, importStats{first: 10, next: 50, newSegments: 2, knownSegments: 2, certsAdded: 22, skippedHead: 3}, stats)

	vstats, err = verifyArchive(a)
	require.NoError(t, err)
	// Round 4 was pruned from the second database, so only rounds 12 and
	// 13 have two certificates.
	require.Equal(t, verifyStats{blocks: 50, certs: 52, multiCertRounds: 2}, vstats)
	certs, err := a.Certs(12)
	require.NoError(t, err)
	require.ElementsMatch(t, [][]byte{protocol.Encode(&chain[12].cert), protocol.Encode(&other[12].cert)}, certs)
	certs, err = a.Certs(4)
	require.NoError(t, err)
	require.Len(t, certs, 1)
}

func TestImportRejects(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 30, 0)

	// A block that does not follow its predecessor.
	broken := append([]testEntry(nil), chain...)
	broken[14].block.Branch = bookkeeping.BlockHash{1}
	store := blockarchive.NewFSStore(t.TempDir())
	stats, err := importDB(store, makeBlockDB(t, broken), "", testSegRounds, 0, nil)
	require.ErrorContains(t, err, "round 14: block does not follow the block of round 13")
	require.EqualValues(t, 10, stats.next)

	// A block whose header commits to other transactions.
	broken = append([]testEntry(nil), chain...)
	broken[3].block.TxnCommitments.NativeSha512_256Commitment[0] ^= 1
	_, err = importDB(blockarchive.NewFSStore(t.TempDir()), makeBlockDB(t, broken), "", testSegRounds, 0, nil)
	require.ErrorContains(t, err, "round 3: transactions do not match the block header")

	// A certificate for another block.
	broken = append([]testEntry(nil), chain...)
	broken[5].cert.Proposal.BlockDigest[0] ^= 1
	_, err = importDB(blockarchive.NewFSStore(t.TempDir()), makeBlockDB(t, broken), "", testSegRounds, 0, nil)
	require.ErrorContains(t, err, "round 5: certificate is for a different block")

	// A different chain of the same network conflicts with archived blocks.
	stats, err = importDB(store, makeBlockDB(t, chain), "", 0, 0, nil)
	require.NoError(t, err)
	require.EqualValues(t, 30, stats.next)
	fork := makeChain(t, 30, 1)
	_, err = importDB(store, makeBlockDB(t, fork), "", 0, 0, nil)
	require.ErrorIs(t, err, blockarchive.ErrConflict)

	// A restart point skips the rounds before it, rounded up to a segment.
	var reported []basics.Round
	stats, err = importDB(store, makeBlockDB(t, chain), "", 0, 11, func(next basics.Round) { reported = append(reported, next) })
	require.NoError(t, err)
	require.Equal(t, importStats{first: 20, next: 30, knownSegments: 1, skippedHead: 20}, stats)
	require.Equal(t, []basics.Round{30}, reported)

	// A database of another network.
	_, err = importDB(store, makeBlockDB(t, chain), "mainnet", 0, 0, nil)
	require.ErrorContains(t, err, `archive is for network "testnet"`)

	// A database starting after the archive ends is imported, but reported
	// as not linked to it.
	late := makeBlockDB(t, makeChain(t, 60, 2))
	forgetBefore(t, late, 40)
	stats, err = importDB(store, late, "", 0, 0, nil)
	require.NoError(t, err)
	require.True(t, stats.unanchored)
	require.EqualValues(t, 40, stats.first)
	require.EqualValues(t, 60, stats.next)
}

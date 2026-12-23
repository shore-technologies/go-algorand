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

package timetravel

import (
	"encoding/binary"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/data/transactions"
	"github.com/algorand/go-algorand/ledger/ledgercore"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/test/partitiontest"
)

func addr(n byte) basics.Address {
	var a basics.Address
	a[0], a[31] = n, n
	return a
}

// ak is addr(n) as a map key.
func ak(n byte) string {
	a := addr(n)
	return string(a[:])
}

// indexBlock is a block with a payment, an app call that creates an app and
// runs two inner transactions (an asset transfer and a payment), an asset
// configuration that creates an asset, and a freeze.
func indexBlock(rnd basics.Round) bookkeeping.Block {
	var blk bookkeeping.Block
	blk.BlockHeader.Round = rnd
	blk.BlockHeader.GenesisID = "test-v1"
	blk.BlockHeader.GenesisHash = crypto.Digest{9}
	blk.BlockHeader.Proposer = addr(50)
	blk.BlockHeader.ParticipationUpdates.ExpiredParticipationAccounts = []basics.Address{addr(51)}
	blk.BlockHeader.ParticipationUpdates.AbsentParticipationAccounts = []basics.Address{addr(52)}
	blk.CurrentProtocol = protocol.ConsensusCurrentVersion

	pay := transactions.Transaction{Type: protocol.PaymentTx, Header: transactions.Header{Sender: addr(1), GenesisID: "test-v1", GenesisHash: crypto.Digest{9}, RekeyTo: addr(7)},
		PaymentTxnFields: transactions.PaymentTxnFields{Receiver: addr(2), Amount: basics.MicroAlgos{Raw: 0}, CloseRemainderTo: addr(3)}}
	appl := transactions.Transaction{Type: protocol.ApplicationCallTx, Header: transactions.Header{Sender: addr(4), GenesisID: "test-v1", GenesisHash: crypto.Digest{9}},
		ApplicationCallTxnFields: transactions.ApplicationCallTxnFields{Accounts: []basics.Address{addr(5)}, ForeignAssets: []basics.AssetIndex{77}, ForeignApps: []basics.AppIndex{88}}}
	inner1 := transactions.SignedTxnWithAD{SignedTxn: transactions.SignedTxn{Txn: transactions.Transaction{Type: protocol.AssetTransferTx, Header: transactions.Header{Sender: addr(100)},
		AssetTransferTxnFields: transactions.AssetTransferTxnFields{XferAsset: 77, AssetReceiver: addr(6), AssetAmount: 0}}}}
	inner2 := transactions.SignedTxnWithAD{SignedTxn: transactions.SignedTxn{Txn: transactions.Transaction{Type: protocol.PaymentTx, Header: transactions.Header{Sender: addr(100)},
		PaymentTxnFields: transactions.PaymentTxnFields{Receiver: addr(1)}}}}
	acfg := transactions.Transaction{Type: protocol.AssetConfigTx, Header: transactions.Header{Sender: addr(8), GenesisID: "test-v1", GenesisHash: crypto.Digest{9}},
		AssetConfigTxnFields: transactions.AssetConfigTxnFields{AssetParams: basics.AssetParams{Total: 10, Manager: addr(9), UnitName: "U", AssetName: "Name"}}}
	afrz := transactions.Transaction{Type: protocol.AssetFreezeTx, Header: transactions.Header{Sender: addr(9), GenesisID: "test-v1", GenesisHash: crypto.Digest{9}},
		AssetFreezeTxnFields: transactions.AssetFreezeTxnFields{FreezeAccount: addr(2), FreezeAsset: 77, AssetFrozen: true}}

	for _, t := range []struct {
		txn transactions.Transaction
		ad  transactions.ApplyData
		sgn basics.Address
	}{
		{pay, transactions.ApplyData{}, addr(40)},
		{appl, transactions.ApplyData{ApplicationID: 500, EvalDelta: transactions.EvalDelta{InnerTxns: []transactions.SignedTxnWithAD{inner1, inner2}}}, basics.Address{}},
		{acfg, transactions.ApplyData{ConfigAsset: 600}, basics.Address{}},
		{afrz, transactions.ApplyData{}, basics.Address{}},
	} {
		stxn := transactions.SignedTxn{Txn: t.txn, AuthAddr: t.sgn}
		stib, err := blk.EncodeSignedTxn(stxn, t.ad)
		if err != nil {
			panic(err)
		}
		blk.Payset = append(blk.Payset, stib)
	}
	return blk
}

func locations(t *testing.T, h History, prefix []byte) []Location {
	var out []Location
	require.NoError(t, h.IndexScan(prefix, nil, false, func(key, val []byte) bool {
		loc, err := LocationOf(key)
		require.NoError(t, err)
		out = append(out, loc)
		return true
	}))
	return out
}

func TestIndexChangesLocations(t *testing.T) {
	partitiontest.PartitionTest(t)
	blk := indexBlock(10)
	entries, err := IndexChanges(&blk, nil, nil)
	require.NoError(t, err)
	s, err := Open(t.TempDir(), Options{})
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, s.AddIndexedRound(10, nil, entries, []byte("h"), nil))

	payset, err := blk.DecodePaysetFlat()
	require.NoError(t, err)
	// positions count every transaction depth first: pay 0, appl 1, its
	// inners 2 and 3, acfg 4, afrz 5
	require.Equal(t, []Location{{10, 0}}, locations(t, s, TxidPrefix(payset[0].ID())))
	require.Equal(t, []Location{{10, 1}}, locations(t, s, TxidPrefix(payset[1].ID())))
	inners := payset[1].ApplyData.EvalDelta.InnerTxns
	require.Equal(t, []Location{{10, 2}}, locations(t, s, TxidPrefix(inners[0].ID())))
	require.Equal(t, []Location{{10, 3}}, locations(t, s, TxidPrefix(inners[1].ID())))
	require.Equal(t, []Location{{10, 4}}, locations(t, s, TxidPrefix(payset[2].ID())))
	require.Equal(t, []Location{{10, 5}}, locations(t, s, TxidPrefix(payset[3].ID())))

	// addr(1): sender of the zero-amount payment and receiver of an inner payment
	require.Equal(t, []Location{{10, 0}, {10, 3}}, locations(t, s, AddressPrefix(addr(1))))
	// addr(2): receiver of the payment and frozen account
	require.Equal(t, []Location{{10, 0}, {10, 5}}, locations(t, s, AddressPrefix(addr(2))))
	// addr(5): only named in the app call's accounts
	require.Equal(t, []Location{{10, 1}}, locations(t, s, AddressPrefix(addr(5))))
	// addr(7): rekey target; addr(40): the signer of the payment
	require.Equal(t, []Location{{10, 0}}, locations(t, s, AddressPrefix(addr(7))))
	require.Equal(t, []Location{{10, 0}}, locations(t, s, AddressPrefix(addr(40))))
	// addr(9): manager set by the asset config, and sender of the freeze
	require.Equal(t, []Location{{10, 4}, {10, 5}}, locations(t, s, AddressPrefix(addr(9))))
	// asset 77: foreign in the app call, transferred by its inner, frozen
	require.Equal(t, []Location{{10, 1}, {10, 2}, {10, 5}}, locations(t, s, AssetPrefix(77)))
	// asset 600 created; app 500 created; app 88 foreign
	require.Equal(t, []Location{{10, 4}}, locations(t, s, AssetPrefix(600)))
	require.Equal(t, []Location{{10, 1}}, locations(t, s, AppPrefix(500)))
	require.Equal(t, []Location{{10, 1}}, locations(t, s, AppPrefix(88)))

	// roles and types
	var seen []LocationValue
	require.NoError(t, s.IndexScan(AddressPrefix(addr(1)), nil, false, func(key, val []byte) bool {
		v, err := DecodeLocationValue(val)
		require.NoError(t, err)
		seen = append(seen, v)
		return true
	}))
	require.Equal(t, []LocationValue{{protocol.PaymentTx, RoleSender}, {protocol.PaymentTx, RoleReceiver}}, seen)
	seen = nil
	require.NoError(t, s.IndexScan(AssetPrefix(600), nil, false, func(key, val []byte) bool {
		v, err := DecodeLocationValue(val)
		require.NoError(t, err)
		seen = append(seen, v)
		return true
	}))
	require.Equal(t, []LocationValue{{protocol.AssetConfigTx, RoleAssetConfig | RoleCreated}}, seen)

	// header lists
	rounds := func(prefix []byte) []basics.Round {
		var out []basics.Round
		require.NoError(t, s.IndexScan(prefix, nil, false, func(key, val []byte) bool {
			r, err := RoundOfHeaderKey(key)
			require.NoError(t, err)
			out = append(out, r)
			return true
		}))
		return out
	}
	require.Equal(t, []basics.Round{10}, rounds(ProposerPrefix(addr(50))))
	require.Equal(t, []basics.Round{10}, rounds(ExpiredPrefix(addr(51))))
	require.Equal(t, []basics.Round{10}, rounds(AbsentPrefix(addr(52))))
	require.Empty(t, rounds(ProposerPrefix(addr(51))))

	// a scan after a key, and descending
	after := append(AddressPrefix(addr(1)), Location{10, 0}.tail()...)
	var got []Location
	require.NoError(t, s.IndexScan(AddressPrefix(addr(1)), after, false, func(key, val []byte) bool {
		loc, _ := LocationOf(key)
		got = append(got, loc)
		return true
	}))
	require.Equal(t, []Location{{10, 3}}, got)
	got = nil
	require.NoError(t, s.IndexScan(AddressPrefix(addr(1)), nil, true, func(key, val []byte) bool {
		loc, _ := LocationOf(key)
		got = append(got, loc)
		return true
	}))
	require.Equal(t, []Location{{10, 3}, {10, 0}}, got)
}

func TestIndexChangesLists(t *testing.T) {
	partitiontest.PartitionTest(t)
	var blk bookkeeping.Block
	blk.BlockHeader.Round = 3
	var delta ledgercore.StateDelta
	delta.Accts.Upsert(addr(1), ledgercore.AccountData{AccountBaseData: ledgercore.AccountBaseData{MicroAlgos: basics.MicroAlgos{Raw: 5}, AuthAddr: addr(9)}})
	delta.Accts.Upsert(addr(2), ledgercore.AccountData{AccountBaseData: ledgercore.AccountBaseData{MicroAlgos: basics.MicroAlgos{Raw: 5}}})
	delta.Accts.UpsertAssetResource(addr(1), 77, ledgercore.AssetParamsDelta{}, ledgercore.AssetHoldingDelta{Holding: &basics.AssetHolding{Amount: 1}})
	delta.Accts.UpsertAssetResource(addr(2), 77, ledgercore.AssetParamsDelta{}, ledgercore.AssetHoldingDelta{Deleted: true})
	delta.Accts.UpsertAssetResource(addr(3), 78, ledgercore.AssetParamsDelta{Params: &basics.AssetParams{AssetName: "Gold", UnitName: "AU"}}, ledgercore.AssetHoldingDelta{Holding: &basics.AssetHolding{Amount: 100}})
	delta.Accts.UpsertAssetResource(addr(3), 79, ledgercore.AssetParamsDelta{Deleted: true}, ledgercore.AssetHoldingDelta{Deleted: true})
	delta.Accts.UpsertAppResource(addr(1), 500, ledgercore.AppParamsDelta{}, ledgercore.AppLocalStateDelta{LocalState: &basics.AppLocalState{}})
	delta.Accts.UpsertAppResource(addr(2), 500, ledgercore.AppParamsDelta{}, ledgercore.AppLocalStateDelta{Deleted: true})

	// asset 79 was named "Old" before this round
	a3 := addr(3)
	oldParams := append([]byte(nil), a3[:]...)
	oldParams = append(oldParams, protocol.Encode(&basics.AssetParams{AssetName: "Old", UnitName: "OLD"})...)
	prev := func(key []byte) ([]byte, bool, error) {
		if string(key) == string(AssetParamsKey(79)) {
			return oldParams, true, nil
		}
		return nil, false, nil
	}
	entries, err := IndexChanges(&blk, &delta, prev)
	require.NoError(t, err)
	s, err := Open(t.TempDir(), Options{})
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, s.AddIndexedRound(3, nil, entries, []byte("h"), nil))

	markers := func(prefix []byte) map[string]bool {
		out := map[string]bool{}
		require.NoError(t, s.IndexScan(prefix, nil, false, func(key, val []byte) bool {
			out[string(key[len(prefix):])] = IsPresent(val)
			return true
		}))
		return out
	}
	require.Equal(t, map[string]bool{ak(1): true, ak(2): false}, markers(HoldersPrefix(77)))
	require.Equal(t, map[string]bool{ak(3): true}, markers(HoldersPrefix(78)))
	require.Equal(t, map[string]bool{ak(3): false}, markers(HoldersPrefix(79)))
	require.Equal(t, map[string]bool{ak(1): true, ak(2): false}, markers(LocalsPrefix(500)))
	require.Equal(t, map[string]bool{ak(1): true}, markers(AuthPrefix(addr(9))))
	id := func(n uint64) string { return string(binary.BigEndian.AppendUint64(nil, n)) }
	require.Equal(t, map[string]bool{id(78): true}, markers(AssetNamePrefix("Gold")))
	require.Equal(t, map[string]bool{id(78): true}, markers(AssetUnitPrefix("AU")))
	require.Equal(t, map[string]bool{id(79): false}, markers(AssetNamePrefix("Old")))
	require.Equal(t, map[string]bool{id(79): false}, markers(AssetUnitPrefix("OLD")))

	// without a reader for the destroyed asset's params the build fails
	_, err = IndexChanges(&blk, &delta, nil)
	require.Error(t, err)
}

// TestRangesIndexNewestMarkerWins checks that a list entry removed in a
// newer range hides the one a sealed range holds, and that locations and
// scans merge across ranges like a single store's.
func TestRangesIndexNewestMarkerWins(t *testing.T) {
	partitiontest.PartitionTest(t)
	single, err := Open(t.TempDir(), Options{})
	require.NoError(t, err)
	defer single.Close()
	ranges, err := OpenRanges(t.TempDir(), 4, Options{})
	require.NoError(t, err)
	defer ranges.Close()

	rng := rand.New(rand.NewSource(1))
	holders := HoldersPrefix(77)
	var state = map[byte]bool{}
	for rnd := uint64(0); rnd < 20; rnd++ {
		var index []Change
		// a few random holder changes per round
		for i := 0; i < 3; i++ {
			a := byte(rng.Intn(6))
			present := rng.Intn(2) == 0
			state[a] = present
			m := byte(MarkerRemoved)
			if present {
				m = MarkerPresent
			}
			ha := addr(a)
			index = append(index, Change{Key: append(append([]byte(nil), holders...), ha[:]...), Value: []byte{m}})
		}
		// one transaction location per round for addr(1)
		index = append(index, Change{Key: append(AddressPrefix(addr(1)), Location{basics.Round(rnd), 0}.tail()...), Value: encodeLocationValue(protocol.PaymentTx, RoleSender)})
		for _, h := range []History{single, ranges} {
			require.NoError(t, h.AddIndexedRound(rnd, nil, index, []byte("h"), nil))
		}
	}
	require.Len(t, ranges.Sealed(), 4)

	for _, h := range []History{single, ranges} {
		got := map[byte]bool{}
		require.NoError(t, h.IndexScan(holders, nil, false, func(key, val []byte) bool {
			a, err := AddressOfListKey(key)
			require.NoError(t, err)
			got[a[0]] = IsPresent(val)
			return true
		}))
		require.Equal(t, state, got)
		for a, present := range state {
			ha := addr(a)
			v, ok, err := h.IndexGet(append(append([]byte(nil), holders...), ha[:]...))
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, present, IsPresent(v))
		}
		locs := locations(t, h, AddressPrefix(addr(1)))
		require.Len(t, locs, 20)
		require.Equal(t, Location{0, 0}, locs[0])
		require.Equal(t, Location{19, 0}, locs[19])
		var desc []Location
		after := append(AddressPrefix(addr(1)), Location{10, 0}.tail()...)
		require.NoError(t, h.IndexScan(AddressPrefix(addr(1)), after, true, func(key, val []byte) bool {
			loc, _ := LocationOf(key)
			desc = append(desc, loc)
			return len(desc) < 3
		}))
		require.Equal(t, []Location{{9, 0}, {8, 0}, {7, 0}}, desc)
	}
	_, ok, err := ranges.IndexGet([]byte("xnothing"))
	require.NoError(t, err)
	require.False(t, ok)
	require.Error(t, single.AddIndexedRound(20, nil, []Change{{Key: []byte("not-index"), Value: []byte{1}}}, []byte("h"), nil))
}

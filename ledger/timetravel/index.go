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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/data/transactions"
	"github.com/algorand/go-algorand/ledger/ledgercore"
	"github.com/algorand/go-algorand/protocol"
)

// The lookup index lives beside the state history, in the keyspace under
// 'x', and is written in the same batch as each round's state. It stores
// locations, not transactions: where to find the transactions that name a
// transaction ID, address, asset or app, and which accounts currently hold
// an asset, have opted into an app, or are controlled by an auth address.
// Every answer is checked against the real transaction or state before it
// is returned, so keys may be shortened and lists may hold stale entries.
//
// Transaction locations, ordered by round then position in the block, where
// the position counts every transaction of the block depth first, inner
// transactions right after their parent:
//
//	x T txid[:12]  round(8) intra(4) -> empty
//	x A addr[:16]  round(8) intra(4) -> type, role flags
//	x S asset(8)   round(8) intra(4) -> type, role flags
//	x P app(8)     round(8) intra(4) -> type, role flags
//
// Current-state lists. A list entry's value is a marker: present or
// removed. Across ranges the newest marker wins, so a removal in a new
// range hides the entry a sealed range still holds.
//
//	x h asset(8) addr(32)            -> marker   holders of an asset
//	x l app(8) addr(32)              -> marker   accounts opted into an app
//	x a auth(32) addr(32)            -> marker   accounts whose auth address is auth
//	x n len name assetID(8)          -> marker   assets by name
//	x u len unit assetID(8)          -> marker   assets by unit name
//
// Block header lists:
//
//	x B p addr(32) round(8)          -> empty    rounds proposed by addr
//	x B e addr(32) round(8)          -> empty    rounds whose header expired addr
//	x B a addr(32) round(8)          -> empty    rounds whose header marked addr absent
const (
	indexPrefix     = 'x'
	idxTxid         = 'T'
	idxAddress      = 'A'
	idxAsset        = 'S'
	idxApp          = 'P'
	idxHolders      = 'h'
	idxLocals       = 'l'
	idxAuth         = 'a'
	idxAssetName    = 'n'
	idxAssetUnit    = 'u'
	idxHeader       = 'B'
	idxHdrProposer  = 'p'
	idxHdrExpired   = 'e'
	idxHdrAbsent    = 'a'
	txidKeyLen      = 12
	addrKeyLen      = 16
	MarkerPresent   = 1
	MarkerRemoved   = 0
	locationKeyTail = 8 + 4 // round, intra
)

// Role flags of an address, asset or app in a transaction.
const (
	RoleSender uint64 = 1 << iota
	RoleReceiver
	RoleCloseTo
	RoleAssetSender
	RoleAssetReceiver
	RoleAssetCloseTo
	RoleFreezeTarget
	RoleAppAccount
	RoleRekeyTo
	RoleAuthAddr // the account that signed for the sender
	RoleHeartbeat
	RoleAssetConfig // the asset configured, or created
	RoleAssetTransfer
	RoleAssetFreeze
	RoleForeign // in the foreign assets or apps of an app call
	RoleAppCall // the app called, or created
	RoleCreated // the asset or app was created by this transaction
	RoleManager // asset manager, reserve, freeze or clawback address set by the configuration
)

// txTypeCodes gives each transaction type one byte in index values.
var txTypeCodes = map[protocol.TxType]byte{
	protocol.PaymentTx:         1,
	protocol.KeyRegistrationTx: 2,
	protocol.AssetConfigTx:     3,
	protocol.AssetTransferTx:   4,
	protocol.AssetFreezeTx:     5,
	protocol.ApplicationCallTx: 6,
	protocol.StateProofTx:      7,
	protocol.HeartbeatTx:       8,
}

// TxTypeOf returns the transaction type a location value names.
func TxTypeOf(code byte) protocol.TxType {
	for t, c := range txTypeCodes {
		if c == code {
			return t
		}
	}
	return protocol.UnknownTx
}

// Location is where a transaction sits: its round and its position in the
// block, counting every transaction depth first.
type Location struct {
	Round basics.Round
	Intra uint32
}

func (l Location) tail() []byte {
	b := binary.BigEndian.AppendUint64(make([]byte, 0, locationKeyTail), uint64(l.Round))
	return binary.BigEndian.AppendUint32(b, l.Intra)
}

// LocationOf decodes the round and position from the end of a location key.
func LocationOf(key []byte) (Location, error) {
	if len(key) < locationKeyTail {
		return Location{}, errors.New("timetravel: short location key")
	}
	t := key[len(key)-locationKeyTail:]
	return Location{Round: basics.Round(binary.BigEndian.Uint64(t)), Intra: binary.BigEndian.Uint32(t[8:])}, nil
}

// LocationValue is the value of a location entry.
type LocationValue struct {
	Type  protocol.TxType
	Roles uint64
}

func encodeLocationValue(t protocol.TxType, roles uint64) []byte {
	return binary.AppendUvarint([]byte{txTypeCodes[t]}, roles)
}

// DecodeLocationValue decodes a location entry's value.
func DecodeLocationValue(v []byte) (LocationValue, error) {
	if len(v) == 0 {
		return LocationValue{}, nil
	}
	roles, n := binary.Uvarint(v[1:])
	if n <= 0 {
		return LocationValue{}, errors.New("timetravel: bad location value")
	}
	return LocationValue{Type: TxTypeOf(v[0]), Roles: roles}, nil
}

// TxidPrefix is the key prefix of the locations of a transaction ID.
func TxidPrefix(txid transactions.Txid) []byte {
	return append([]byte{indexPrefix, idxTxid}, txid[:txidKeyLen]...)
}

// AddressPrefix is the key prefix of the transaction locations of an address.
func AddressPrefix(addr basics.Address) []byte {
	return append([]byte{indexPrefix, idxAddress}, addr[:addrKeyLen]...)
}

// AssetPrefix is the key prefix of the transaction locations of an asset.
func AssetPrefix(aidx basics.AssetIndex) []byte {
	return binary.BigEndian.AppendUint64([]byte{indexPrefix, idxAsset}, uint64(aidx))
}

// AppPrefix is the key prefix of the transaction locations of an app.
func AppPrefix(aidx basics.AppIndex) []byte {
	return binary.BigEndian.AppendUint64([]byte{indexPrefix, idxApp}, uint64(aidx))
}

// HoldersPrefix is the key prefix of the holders of an asset.
func HoldersPrefix(aidx basics.AssetIndex) []byte {
	return binary.BigEndian.AppendUint64([]byte{indexPrefix, idxHolders}, uint64(aidx))
}

// LocalsPrefix is the key prefix of the accounts opted into an app.
func LocalsPrefix(aidx basics.AppIndex) []byte {
	return binary.BigEndian.AppendUint64([]byte{indexPrefix, idxLocals}, uint64(aidx))
}

// AuthPrefix is the key prefix of the accounts whose auth address is auth.
func AuthPrefix(auth basics.Address) []byte {
	return append([]byte{indexPrefix, idxAuth}, auth[:]...)
}

// AssetNamePrefix is the key prefix of the assets named name.
func AssetNamePrefix(name string) []byte {
	return append(binary.AppendUvarint([]byte{indexPrefix, idxAssetName}, uint64(len(name))), name...)
}

// AssetUnitPrefix is the key prefix of the assets with unit name unit.
func AssetUnitPrefix(unit string) []byte {
	return append(binary.AppendUvarint([]byte{indexPrefix, idxAssetUnit}, uint64(len(unit))), unit...)
}

// HeaderPrefix is the key prefix of the rounds whose header names addr in
// the given way: idxHdrProposer, idxHdrExpired or idxHdrAbsent.
func HeaderPrefix(kind byte, addr basics.Address) []byte {
	return append([]byte{indexPrefix, idxHeader, kind}, addr[:]...)
}

// ProposerPrefix is the key prefix of the rounds proposed by addr.
func ProposerPrefix(addr basics.Address) []byte { return HeaderPrefix(idxHdrProposer, addr) }

// ExpiredPrefix is the key prefix of the rounds whose header expired addr.
func ExpiredPrefix(addr basics.Address) []byte { return HeaderPrefix(idxHdrExpired, addr) }

// AbsentPrefix is the key prefix of the rounds whose header marked addr absent.
func AbsentPrefix(addr basics.Address) []byte { return HeaderPrefix(idxHdrAbsent, addr) }

// AddressOfListKey returns the address at the end of a list key.
func AddressOfListKey(key []byte) (basics.Address, error) {
	var addr basics.Address
	if len(key) < len(addr) {
		return addr, errors.New("timetravel: short list key")
	}
	copy(addr[:], key[len(key)-len(addr):])
	return addr, nil
}

// IDOfListKey returns the asset or app ID at the end of a list key.
func IDOfListKey(key []byte) (uint64, error) {
	if len(key) < 8 {
		return 0, errors.New("timetravel: short list key")
	}
	return binary.BigEndian.Uint64(key[len(key)-8:]), nil
}

// RoundOfHeaderKey returns the round at the end of a header list key.
func RoundOfHeaderKey(key []byte) (basics.Round, error) {
	if len(key) < 8 {
		return 0, errors.New("timetravel: short header key")
	}
	return basics.Round(binary.BigEndian.Uint64(key[len(key)-8:])), nil
}

// IsIndexKey reports whether key belongs to the lookup index.
func IsIndexKey(key []byte) bool { return len(key) > 0 && key[0] == indexPrefix }

// indexBuilder collects a round's index entries, merging the roles of an
// address, asset or app that a transaction names more than once.
type indexBuilder struct {
	round   basics.Round
	entries []Change
	roles   map[string]int // location key -> index into entries
}

func (b *indexBuilder) location(prefix []byte, loc Location, t protocol.TxType, roles uint64) {
	key := append(prefix, loc.tail()...)
	if i, ok := b.roles[string(key)]; ok {
		v, _ := DecodeLocationValue(b.entries[i].Value)
		b.entries[i].Value = encodeLocationValue(t, v.Roles|roles)
		return
	}
	b.roles[string(key)] = len(b.entries)
	b.entries = append(b.entries, Change{Key: key, Value: encodeLocationValue(t, roles)})
}

func (b *indexBuilder) marker(key []byte, present bool) {
	m := byte(MarkerRemoved)
	if present {
		m = MarkerPresent
	}
	b.entries = append(b.entries, Change{Key: key, Value: []byte{m}})
}

// IndexChanges returns the index entries of a block: the locations of its
// transactions, the header lists, and the list updates its state delta
// implies. prev reads the state just before the block, for the rare updates
// that need the old value: the name and unit of a destroyed asset.
func IndexChanges(blk *bookkeeping.Block, delta *ledgercore.StateDelta, prev func(key []byte) ([]byte, bool, error)) ([]Change, error) {
	b := &indexBuilder{round: blk.Round(), roles: map[string]int{}}
	payset, err := blk.DecodePaysetFlat()
	if err != nil {
		return nil, err
	}
	var intra uint32
	for i := range payset {
		b.transaction(&payset[i], &intra, true)
	}
	b.header(&blk.BlockHeader)
	if delta != nil {
		if err := b.lists(delta, prev); err != nil {
			return nil, err
		}
	}
	return b.entries, nil
}

// transaction indexes stxn and, after it, its inner transactions.
func (b *indexBuilder) transaction(stxn *transactions.SignedTxnWithAD, intra *uint32, root bool) {
	loc := Location{Round: b.round, Intra: *intra}
	*intra++
	txn := &stxn.Txn
	t := txn.Type
	b.location(TxidPrefix(stxn.ID()), loc, t, 0)

	addr := func(a basics.Address, role uint64) {
		if !a.IsZero() {
			b.location(AddressPrefix(a), loc, t, role)
		}
	}
	addr(txn.Sender, RoleSender)
	addr(txn.RekeyTo, RoleRekeyTo)
	if root && !stxn.AuthAddr.IsZero() {
		addr(stxn.AuthAddr, RoleAuthAddr)
	}
	switch t {
	case protocol.PaymentTx:
		addr(txn.Receiver, RoleReceiver)
		addr(txn.CloseRemainderTo, RoleCloseTo)
	case protocol.AssetTransferTx:
		addr(txn.AssetReceiver, RoleAssetReceiver)
		addr(txn.AssetSender, RoleAssetSender)
		addr(txn.AssetCloseTo, RoleAssetCloseTo)
		b.location(AssetPrefix(txn.XferAsset), loc, t, RoleAssetTransfer)
	case protocol.AssetFreezeTx:
		addr(txn.FreezeAccount, RoleFreezeTarget)
		b.location(AssetPrefix(txn.FreezeAsset), loc, t, RoleAssetFreeze)
	case protocol.AssetConfigTx:
		aidx := txn.ConfigAsset
		roles := RoleAssetConfig
		if aidx == 0 {
			aidx = stxn.ApplyData.ConfigAsset
			roles |= RoleCreated
		}
		if aidx != 0 {
			b.location(AssetPrefix(aidx), loc, t, roles)
		}
		for _, a := range []basics.Address{txn.AssetParams.Manager, txn.AssetParams.Reserve, txn.AssetParams.Freeze, txn.AssetParams.Clawback} {
			addr(a, RoleManager)
		}
	case protocol.ApplicationCallTx:
		aidx := txn.ApplicationID
		roles := RoleAppCall
		if aidx == 0 {
			aidx = stxn.ApplyData.ApplicationID
			roles |= RoleCreated
		}
		if aidx != 0 {
			b.location(AppPrefix(aidx), loc, t, roles)
		}
		for _, a := range txn.Accounts {
			addr(a, RoleAppAccount)
		}
		for _, fa := range txn.ForeignAssets {
			b.location(AssetPrefix(fa), loc, t, RoleForeign)
		}
		for _, fa := range txn.ForeignApps {
			b.location(AppPrefix(fa), loc, t, RoleForeign)
		}
	case protocol.HeartbeatTx:
		if txn.HeartbeatTxnFields != nil {
			addr(txn.HbAddress, RoleHeartbeat)
		}
	}
	for i := range stxn.ApplyData.EvalDelta.InnerTxns {
		b.transaction(&stxn.ApplyData.EvalDelta.InnerTxns[i], intra, false)
	}
}

func (b *indexBuilder) header(hdr *bookkeeping.BlockHeader) {
	rnd := binary.BigEndian.AppendUint64(nil, uint64(hdr.Round))
	if !hdr.Proposer.IsZero() {
		b.entries = append(b.entries, Change{Key: append(ProposerPrefix(hdr.Proposer), rnd...), Value: []byte{}})
	}
	for _, a := range hdr.ParticipationUpdates.ExpiredParticipationAccounts {
		b.entries = append(b.entries, Change{Key: append(ExpiredPrefix(a), rnd...), Value: []byte{}})
	}
	for _, a := range hdr.ParticipationUpdates.AbsentParticipationAccounts {
		b.entries = append(b.entries, Change{Key: append(AbsentPrefix(a), rnd...), Value: []byte{}})
	}
}

// lists derives the current-state list updates from the delta.
func (b *indexBuilder) lists(delta *ledgercore.StateDelta, prev func(key []byte) ([]byte, bool, error)) error {
	for i := range delta.Accts.Accts {
		br := &delta.Accts.Accts[i]
		if !br.AccountData.AuthAddr.IsZero() {
			// an entry for a former auth address stays until a query checks
			// it against the account; rekeys are rare
			b.marker(append(AuthPrefix(br.AccountData.AuthAddr), br.Addr[:]...), true)
		}
	}
	for _, r := range delta.Accts.AssetResources {
		if r.Holding.Deleted {
			b.marker(append(HoldersPrefix(r.Aidx), r.Addr[:]...), false)
		} else if r.Holding.Holding != nil {
			b.marker(append(HoldersPrefix(r.Aidx), r.Addr[:]...), true)
		}
		id := binary.BigEndian.AppendUint64(nil, uint64(r.Aidx))
		switch {
		case r.Params.Deleted:
			// the destroyed asset's name and unit come from its last params
			if prev == nil {
				return fmt.Errorf("timetravel: asset %d destroyed without a reader for its params", r.Aidx)
			}
			v, ok, err := prev(AssetParamsKey(r.Aidx))
			if err != nil {
				return err
			}
			if !ok || len(v) < len(basics.Address{}) {
				continue // created and destroyed in one round: never listed
			}
			var p basics.AssetParams
			if err := protocol.Decode(v[len(basics.Address{}):], &p); err != nil {
				return fmt.Errorf("timetravel: decoding params of destroyed asset %d: %w", r.Aidx, err)
			}
			if p.AssetName != "" {
				b.marker(append(AssetNamePrefix(p.AssetName), id...), false)
			}
			if p.UnitName != "" {
				b.marker(append(AssetUnitPrefix(p.UnitName), id...), false)
			}
		case r.Params.Params != nil:
			if r.Params.Params.AssetName != "" {
				b.marker(append(AssetNamePrefix(r.Params.Params.AssetName), id...), true)
			}
			if r.Params.Params.UnitName != "" {
				b.marker(append(AssetUnitPrefix(r.Params.Params.UnitName), id...), true)
			}
		}
	}
	for _, r := range delta.Accts.AppResources {
		if r.State.Deleted {
			b.marker(append(LocalsPrefix(r.Aidx), r.Addr[:]...), false)
		} else if r.State.LocalState != nil {
			b.marker(append(LocalsPrefix(r.Aidx), r.Addr[:]...), true)
		}
	}
	return nil
}

// GenesisIndexChanges returns the list entries of the genesis allocation:
// its holdings, opt-ins, auth addresses and asset names. Genesis has no
// transactions and no proposer.
func GenesisIndexChanges(accts map[basics.Address]basics.AccountData) []Change {
	b := &indexBuilder{roles: map[string]int{}}
	for addr, ad := range accts {
		if !ad.AuthAddr.IsZero() {
			b.marker(append(AuthPrefix(ad.AuthAddr), addr[:]...), true)
		}
		for aidx := range ad.Assets {
			b.marker(append(HoldersPrefix(aidx), addr[:]...), true)
		}
		for aidx, p := range ad.AssetParams {
			id := binary.BigEndian.AppendUint64(nil, uint64(aidx))
			if p.AssetName != "" {
				b.marker(append(AssetNamePrefix(p.AssetName), id...), true)
			}
			if p.UnitName != "" {
				b.marker(append(AssetUnitPrefix(p.UnitName), id...), true)
			}
		}
		for aidx := range ad.AppLocalStates {
			b.marker(append(LocalsPrefix(aidx), addr[:]...), true)
		}
	}
	return b.entries
}

// IsPresent reports whether a list entry's marker says present.
func IsPresent(marker []byte) bool { return len(marker) == 1 && marker[0] == MarkerPresent }

// indexKeyAfter returns the smallest key greater than every key with prefix
// p, or nil if there is none.
func indexKeyAfter(p []byte) []byte { return prefixEnd(p) }

// indexBounds returns the Pebble iterator bounds of a prefix scan that
// starts after (ascending) or before (descending) the key after, which may
// be nil for the whole prefix.
func indexBounds(prefix, after []byte, desc bool) (lower, upper []byte) {
	lower, upper = prefix, indexKeyAfter(prefix)
	if after == nil || !bytes.HasPrefix(after, prefix) {
		return lower, upper
	}
	if desc {
		return lower, after
	}
	return append(append([]byte(nil), after...), 0), upper
}

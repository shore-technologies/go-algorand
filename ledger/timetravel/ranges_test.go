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
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/test/partitiontest"
)

// workload is a random history: per round, a set of changes over a small
// key space, with repeats, deletions and re-creations, so that version
// lists and scans have boundaries to get wrong.
type workload struct {
	rounds   [][]Change
	hdrs     [][]byte
	expired  []*uint64
	keys     [][]byte
	prefixes [][]byte
}

func makeWorkload(rng *rand.Rand, rounds, objects int) workload {
	var w workload
	for i := 0; i < objects; i++ {
		// two prefixes, as boxes and holdings have, with a few keys each
		pfx := byte('a' + i%3)
		w.keys = append(w.keys, append([]byte{pfx}, binary.BigEndian.AppendUint32(nil, uint32(i))...))
	}
	w.prefixes = [][]byte{{'a'}, {'b'}, {'c'}, nil}
	state := map[string][]byte{}
	for rnd := 0; rnd < rounds; rnd++ {
		var changes []Change
		n := rng.Intn(4)
		if rnd == 0 {
			n = objects / 2
		}
		for i := 0; i < n; i++ {
			key := w.keys[rng.Intn(len(w.keys))]
			switch r := rng.Intn(10); {
			case r < 2 && state[string(key)] != nil:
				changes = append(changes, Change{Key: key, Deleted: true})
				delete(state, string(key))
			case r < 4 && state[string(key)] != nil:
				// a no-op write: the same value again
				changes = append(changes, Change{Key: key, Value: append([]byte(nil), state[string(key)]...)})
			default:
				v := make([]byte, 1+rng.Intn(12))
				rng.Read(v)
				changes = append(changes, Change{Key: key, Value: v})
				state[string(key)] = v
			}
		}
		// the store takes the last change of a key in a round
		seen := map[string]bool{}
		var dedup []Change
		for i := len(changes) - 1; i >= 0; i-- {
			if !seen[string(changes[i].Key)] {
				seen[string(changes[i].Key)] = true
				dedup = append([]Change{changes[i]}, dedup...)
			}
		}
		w.rounds = append(w.rounds, dedup)
		w.hdrs = append(w.hdrs, binary.BigEndian.AppendUint64([]byte("hdr"), uint64(rnd)))
		var e *uint64
		if rnd%3 == 0 {
			x := uint64(rnd * 7)
			e = &x
		}
		w.expired = append(w.expired, e)
	}
	return w
}

func (w workload) write(t *testing.T, h History, from, to int) {
	for rnd := from; rnd < to; rnd++ {
		require.NoError(t, h.AddRound(uint64(rnd), w.rounds[rnd], w.hdrs[rnd], w.expired[rnd]))
	}
	require.NoError(t, h.Sync())
}

type version struct {
	rnd uint64
	val []byte
	ok  bool
}

func collectVersions(t *testing.T, h History, obj []byte, lo, hi uint64, desc bool, limit int) []version {
	var out []version
	require.NoError(t, h.Versions(obj, lo, hi, desc, func(rnd uint64, val []byte, ok bool) bool {
		out = append(out, version{rnd, append([]byte(nil), val...), ok})
		return limit <= 0 || len(out) < limit
	}))
	return out
}

type scanned struct {
	obj, val []byte
}

func collectScan(t *testing.T, h History, prefix, after []byte, rnd uint64, limit int) []scanned {
	var out []scanned
	require.NoError(t, h.Scan(prefix, after, rnd, func(obj, val []byte) bool {
		out = append(out, scanned{append([]byte(nil), obj...), append([]byte(nil), val...)})
		return limit <= 0 || len(out) < limit
	}))
	return out
}

func collectObjects(t *testing.T, h History, prefix []byte) [][]byte {
	var out [][]byte
	require.NoError(t, h.Objects(prefix, func(obj []byte) bool {
		out = append(out, append([]byte(nil), obj...))
		return true
	}))
	return out
}

// requireSameHistory checks that two histories answer every read the same
// way over the workload, for rounds up to last.
func requireSameHistory(t *testing.T, w workload, want, got History, last uint64, rng *rand.Rand) {
	t.Helper()
	wl, wok := want.Last()
	gl, gok := got.Last()
	require.Equal(t, wok, gok)
	require.Equal(t, wl, gl)
	for rnd := uint64(0); rnd <= last; rnd++ {
		for _, key := range w.keys {
			wv, wok, err := want.Get(key, rnd)
			require.NoError(t, err)
			gv, gok, err := got.Get(key, rnd)
			require.NoError(t, err)
			require.Equal(t, wok, gok, "object %x at round %d", key, rnd)
			require.Equal(t, wv, gv, "object %x at round %d", key, rnd)
		}
		for _, f := range []func(History) ([]byte, bool, error){
			func(h History) ([]byte, bool, error) { return h.Header(rnd) },
			func(h History) ([]byte, bool, error) { return h.Digest(rnd) },
		} {
			wv, wok, err := f(want)
			require.NoError(t, err)
			gv, gok, err := f(got)
			require.NoError(t, err)
			require.Equal(t, wok, gok, "round %d", rnd)
			require.Equal(t, wv, gv, "round %d", rnd)
		}
		we, wok, err := want.ExpiredStake(rnd)
		require.NoError(t, err)
		ge, gok, err := got.ExpiredStake(rnd)
		require.NoError(t, err)
		require.Equal(t, wok, gok)
		require.Equal(t, we, ge)
	}
	for _, key := range w.keys {
		for _, desc := range []bool{false, true} {
			require.Equal(t, collectVersions(t, want, key, 0, last, desc, 0), collectVersions(t, got, key, 0, last, desc, 0), "versions of %x, desc %v", key, desc)
			lo := uint64(rng.Intn(int(last) + 1))
			hi := lo + uint64(rng.Intn(int(last-lo)+1))
			require.Equal(t, collectVersions(t, want, key, lo, hi, desc, 0), collectVersions(t, got, key, lo, hi, desc, 0), "versions of %x in %d..%d, desc %v", key, lo, hi, desc)
			require.Equal(t, collectVersions(t, want, key, 0, last, desc, 2), collectVersions(t, got, key, 0, last, desc, 2), "first two versions of %x, desc %v", key, desc)
		}
	}
	for _, prefix := range w.prefixes {
		require.Equal(t, collectObjects(t, want, prefix), collectObjects(t, got, prefix), "objects with prefix %x", prefix)
		for i := 0; i < 8; i++ {
			rnd := uint64(rng.Intn(int(last) + 1))
			require.Equal(t, collectScan(t, want, prefix, nil, rnd, 0), collectScan(t, got, prefix, nil, rnd, 0), "scan of %x at round %d", prefix, rnd)
			after := w.keys[rng.Intn(len(w.keys))]
			require.Equal(t, collectScan(t, want, prefix, after, rnd, 3), collectScan(t, got, prefix, after, rnd, 3), "scan of %x after %x at round %d", prefix, after, rnd)
		}
	}
	// reads past the end return the latest state, as the store does
	for _, key := range w.keys[:4] {
		wv, wok, err := want.Get(key, last+5)
		require.NoError(t, err)
		gv, gok, err := got.Get(key, last+5)
		require.NoError(t, err)
		require.Equal(t, wok, gok)
		require.Equal(t, wv, gv)
	}
}

func TestRangesMatchSingleStore(t *testing.T) {
	partitiontest.PartitionTest(t)
	for _, tc := range []struct {
		name      string
		n         uint64
		size      uint64
		rangeOpts Options
	}{
		{"n1", 1, 16, Options{CheckpointInterval: 1}},
		{"n4", 4, 16, Options{CheckpointInterval: 4}},
		{"n4-incremental", 4, 16, Options{CheckpointInterval: 4, Incremental: true}},
		{"n1-nodedup", 1, 8, Options{CheckpointInterval: 1, DedupEntries: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(len(tc.name))))
			w := makeWorkload(rng, 70, 24)
			single, err := Open(t.TempDir(), tc.rangeOpts)
			require.NoError(t, err)
			defer single.Close()
			dir := t.TempDir()
			var sealedSeen []RangeInfo
			ranges, err := OpenRanges(dir, tc.size, tc.rangeOpts)
			require.NoError(t, err)
			ranges.hooks.Sealed = func(info RangeInfo) { sealedSeen = append(sealedSeen, info) }

			w.write(t, single, 0, 70)
			w.write(t, ranges, 0, 70)
			require.Len(t, ranges.Sealed(), int(70/tc.size), "70 rounds in ranges of %d", tc.size)
			require.Len(t, sealedSeen, int(70/tc.size))
			for _, info := range ranges.Sealed() {
				require.NotEmpty(t, info.Checksum)
				require.NoError(t, ranges.Verify(info.First))
				_, err := os.Stat(ranges.filterPath(info.First))
				require.NoError(t, err, "filter of range %d", info.First)
				// a sealed range is compacted and carries no write-ahead logs
				entries, err := os.ReadDir(info.Location)
				require.NoError(t, err)
				var ssts int
				for _, e := range entries {
					require.NotEqual(t, ".log", filepath.Ext(e.Name()), "range %d keeps %s", info.First, e.Name())
					if filepath.Ext(e.Name()) == ".sst" {
						ssts++
					}
				}
				require.Equal(t, 1, ssts, "range %d is one sstable after compaction", info.First)
			}
			requireSameHistory(t, w, single, ranges, 69, rng)

			// Reopened, the ranges answer the same.
			require.NoError(t, ranges.Close())
			ranges, err = OpenRanges(dir, 0, tc.rangeOpts)
			require.NoError(t, err)
			defer ranges.Close()
			require.EqualValues(t, tc.size, ranges.RangeRounds())
			requireSameHistory(t, w, single, ranges, 69, rng)

			// Replaying rounds already stored is harmless, in sealed ranges too.
			w.write(t, ranges, 0, 70)
			requireSameHistory(t, w, single, ranges, 69, rng)
		})
	}
}

func TestRangesRejectGaps(t *testing.T) {
	partitiontest.PartitionTest(t)
	r, err := OpenRanges(t.TempDir(), 4, Options{})
	require.NoError(t, err)
	defer r.Close()
	_, ok := r.Last()
	require.False(t, ok)
	require.NoError(t, r.AddRound(0, nil, []byte("h0"), nil))
	require.Error(t, r.AddRound(2, nil, []byte("h2"), nil), "round 1 is missing")
	require.NoError(t, r.AddRound(1, nil, []byte("h1"), nil))
	_, err = OpenRanges(t.TempDir(), 6, Options{CheckpointInterval: 4})
	require.Error(t, err, "the range size must be a multiple of the checkpoint interval")
}

func TestRangesStartLate(t *testing.T) {
	partitiontest.PartitionTest(t)
	// A history that starts at round 10, as a store does: the first range
	// is the aligned one holding round 10.
	rng := rand.New(rand.NewSource(3))
	w := makeWorkload(rng, 40, 12)
	single, err := Open(t.TempDir(), Options{})
	require.NoError(t, err)
	defer single.Close()
	ranges, err := OpenRanges(t.TempDir(), 8, Options{})
	require.NoError(t, err)
	defer ranges.Close()
	w.write(t, single, 10, 40)
	w.write(t, ranges, 10, 40)
	require.Equal(t, uint64(8), ranges.Sealed()[0].First)
	require.Len(t, ranges.Sealed(), 3)
	requireSameHistory(t, w, single, ranges, 39, rng)
}

func TestRangesRecoverFromInterruptedSeal(t *testing.T) {
	partitiontest.PartitionTest(t)
	rng := rand.New(rand.NewSource(5))
	w := makeWorkload(rng, 40, 12)
	single, err := Open(t.TempDir(), Options{})
	require.NoError(t, err)
	defer single.Close()
	dir := t.TempDir()
	ranges, err := OpenRanges(dir, 8, Options{})
	require.NoError(t, err)
	w.write(t, single, 0, 40)
	// a range is sealed when the first round past it is written
	w.write(t, ranges, 0, 25)
	require.Len(t, ranges.Sealed(), 3)
	require.NoError(t, ranges.Close())

	// A crash after the third range was sealed but before it was catalogued:
	// the catalog still names it as current, and its filter is missing. The
	// round written to the next range is lost with it, as an unsynced round
	// would be.
	cat, err := readCatalog(filepath.Join(dir, catalogFile))
	require.NoError(t, err)
	cat.Sealed = cat.Sealed[:2]
	first := uint64(16)
	cat.CurrentFirst = &first
	require.NoError(t, writeCatalog(filepath.Join(dir, catalogFile), cat))
	require.NoError(t, os.Remove(ranges.filterPath(16)))
	require.NoError(t, os.RemoveAll(filepath.Join(dir, rangeDirName(24))))

	ranges, err = OpenRanges(dir, 0, Options{})
	require.NoError(t, err)
	defer ranges.Close()
	require.Len(t, ranges.Sealed(), 2)
	last, ok := ranges.Last()
	require.True(t, ok)
	require.EqualValues(t, 23, last)
	w.write(t, ranges, 24, 40)
	require.Len(t, ranges.Sealed(), 4)
	_, err = os.Stat(ranges.filterPath(16))
	require.NoError(t, err, "the filter was rebuilt when the range was sealed again")
	requireSameHistory(t, w, single, ranges, 39, rng)
}

func TestRangesRefuseMissingRange(t *testing.T) {
	partitiontest.PartitionTest(t)
	rng := rand.New(rand.NewSource(7))
	w := makeWorkload(rng, 20, 8)
	dir := t.TempDir()
	ranges, err := OpenRanges(dir, 8, Options{})
	require.NoError(t, err)
	w.write(t, ranges, 0, 20)
	require.NoError(t, ranges.Close())
	require.NoError(t, os.RemoveAll(filepath.Join(dir, rangeDirName(8))))
	_, err = OpenRanges(dir, 0, Options{})
	require.ErrorIs(t, err, ErrRangeMissing)
}

func TestRangesMoveAndVerify(t *testing.T) {
	partitiontest.PartitionTest(t)
	rng := rand.New(rand.NewSource(11))
	w := makeWorkload(rng, 40, 16)
	single, err := Open(t.TempDir(), Options{})
	require.NoError(t, err)
	defer single.Close()
	dir := t.TempDir()
	ranges, err := OpenRanges(dir, 8, Options{})
	require.NoError(t, err)
	w.write(t, single, 0, 40)
	w.write(t, ranges, 0, 40)

	// Moved elsewhere, with the source kept, the range answers the same; the
	// catalog names the new place; a reopen reads from there.
	cold := filepath.Join(t.TempDir(), "cold")
	require.NoError(t, ranges.Move(8, filepath.Join(cold, "r8"), false))
	infos := ranges.Sealed()
	require.Equal(t, filepath.Join(cold, "r8"), infos[1].Location)
	require.NoError(t, ranges.Verify(8))
	requireSameHistory(t, w, single, ranges, 39, rng)
	require.Error(t, ranges.Move(8, filepath.Join(cold, "r8"), false), "already there")
	require.Error(t, ranges.Move(40, cold, false), "not a sealed range")
	require.NoError(t, ranges.Close())
	ranges, err = OpenRanges(dir, 0, Options{})
	require.NoError(t, err)
	requireSameHistory(t, w, single, ranges, 39, rng)

	// Moved back, removing the cold copy.
	require.NoError(t, ranges.Move(8, filepath.Join(dir, "back-r8"), true))
	_, err = os.Stat(filepath.Join(cold, "r8"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Equal(t, filepath.Join(dir, "back-r8"), ranges.Sealed()[1].Location)
	requireSameHistory(t, w, single, ranges, 39, rng)

	// A copy that does not match its checksum is not served.
	broken := filepath.Join(t.TempDir(), "broken")
	require.NoError(t, copyDir(ranges.Sealed()[0].Location, broken))
	entries, err := os.ReadDir(broken)
	require.NoError(t, err)
	var sst string
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".sst" {
			sst = filepath.Join(broken, e.Name())
		}
	}
	require.NotEmpty(t, sst)
	b, err := os.ReadFile(sst)
	require.NoError(t, err)
	b[len(b)/2] ^= 0xff
	require.NoError(t, os.WriteFile(sst, b, 0o644))
	// the move copies the good source over the broken copy and passes
	require.NoError(t, ranges.Move(0, broken, false))
	require.NoError(t, ranges.Verify(0))
	// but tampering with the served copy is caught by Verify
	require.NoError(t, os.WriteFile(filepath.Join(broken, "extra.sst"), []byte("x"), 0o644))
	require.Error(t, ranges.Verify(0))
	require.NoError(t, ranges.Close())
}

func TestRangesChecksumIgnoresLockFile(t *testing.T) {
	partitiontest.PartitionTest(t)
	dir := t.TempDir()
	s, err := Open(dir, Options{})
	require.NoError(t, err)
	require.NoError(t, s.AddRound(0, []Change{{Key: []byte("k"), Value: []byte("v")}}, []byte("h"), nil))
	require.NoError(t, s.Close())
	before, err := DirChecksum(dir)
	require.NoError(t, err)
	require.NoError(t, os.Remove(filepath.Join(dir, "LOCK")))
	after, err := DirChecksum(dir)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "x.tmp"), []byte("partial"), 0o644))
	after, err = DirChecksum(dir)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestKeyFilter(t *testing.T) {
	partitiontest.PartitionTest(t)
	f := newKeyFilter(10_000)
	for i := 0; i < 10_000; i++ {
		f.add([]byte(fmt.Sprintf("key-%d", i)))
	}
	for i := 0; i < 10_000; i++ {
		require.True(t, f.mayContain([]byte(fmt.Sprintf("key-%d", i))))
	}
	var falsePositives int
	for i := 0; i < 10_000; i++ {
		if f.mayContain([]byte(fmt.Sprintf("other-%d", i))) {
			falsePositives++
		}
	}
	require.Less(t, falsePositives, 300, "about 1%% expected at ten bits per key")

	g, err := unmarshalKeyFilter(f.marshal())
	require.NoError(t, err)
	require.Equal(t, f.bits, g.bits)
	require.Equal(t, f.keys, g.keys)
	_, err = unmarshalKeyFilter([]byte("nope"))
	require.Error(t, err)
	var nilFilter *keyFilter
	require.True(t, nilFilter.mayContain([]byte("anything")), "no filter: every key may be present")
}

func TestRangesSkipRangesByFilter(t *testing.T) {
	partitiontest.PartitionTest(t)
	dir := t.TempDir()
	r, err := OpenRanges(dir, 4, Options{})
	require.NoError(t, err)
	defer r.Close()
	// one object written only in the first range, another only in the third
	for rnd := uint64(0); rnd < 13; rnd++ {
		var changes []Change
		if rnd == 1 {
			changes = append(changes, Change{Key: []byte("early"), Value: []byte("e")})
		}
		if rnd == 9 {
			changes = append(changes, Change{Key: []byte("late"), Value: []byte("l")})
		}
		require.NoError(t, r.AddRound(rnd, changes, []byte("h"), nil))
	}
	sealed := r.Sealed()
	require.Len(t, sealed, 3)
	require.EqualValues(t, 1, sealed[0].Keys)
	require.EqualValues(t, 0, sealed[1].Keys)
	require.EqualValues(t, 1, sealed[2].Keys)
	require.True(t, r.sealed[0].filter.mayContain([]byte("early")))
	require.False(t, r.sealed[1].filter.mayContain([]byte("early")))
	require.False(t, r.sealed[0].filter.mayContain([]byte("late")))
	v, ok, err := r.Get([]byte("early"), 12)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("e"), v)
	_, ok, err = r.Get([]byte("late"), 5)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, []version{{1, []byte("e"), true}}, collectVersions(t, r, []byte("early"), 0, 12, false, 0))
}

func TestRangesSealedStoreIsReadOnly(t *testing.T) {
	partitiontest.PartitionTest(t)
	r, err := OpenRanges(t.TempDir(), 2, Options{})
	require.NoError(t, err)
	defer r.Close()
	for rnd := uint64(0); rnd < 3; rnd++ {
		require.NoError(t, r.AddRound(rnd, nil, []byte("h"), nil))
	}
	require.True(t, r.sealed[0].store.readOnly)
	require.ErrorIs(t, r.sealed[0].store.AddRound(5, nil, nil, nil), ErrReadOnly)
	require.NotEmpty(t, r.sealed[0].entry.Checksum)
}

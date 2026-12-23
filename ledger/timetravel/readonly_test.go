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
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/test/partitiontest"
)

// sealedValue is the deterministic value of object obj at round rnd in a
// store written by writeSealed: objects change every (obj%7+1) rounds.
func sealedValue(obj, rnd uint64) []byte {
	period := obj%7 + 1
	version := rnd / period
	v := make([]byte, 40+obj%200)
	rng := rand.New(rand.NewSource(int64(obj*1_000_003 + version)))
	rng.Read(v)
	return v
}

func sealedKey(obj uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{'a'}, obj)
}

// writeSealed fills dir with rounds 0..rounds-1 of objects objects, then
// closes the store, so it can be opened read-only anywhere.
func writeSealed(dir string, objects, rounds uint64, o Options) error {
	s, err := Open(dir, o)
	if err != nil {
		return err
	}
	for rnd := uint64(0); rnd < rounds; rnd++ {
		var changes []Change
		for obj := uint64(0); obj < objects; obj++ {
			if rnd%(obj%7+1) == 0 {
				changes = append(changes, Change{Key: sealedKey(obj), Value: sealedValue(obj, rnd)})
			}
		}
		hdr := binary.BigEndian.AppendUint64([]byte("hdr"), rnd)
		if err = s.AddRound(rnd, changes, hdr, nil); err != nil {
			s.Close()
			return err
		}
	}
	if err = s.Sync(); err != nil {
		s.Close()
		return err
	}
	return s.Close()
}

func TestReadOnlyStore(t *testing.T) {
	partitiontest.PartitionTest(t)
	dir := t.TempDir()
	require.NoError(t, writeSealed(dir, 50, 64, Options{CheckpointInterval: 8}))

	_, err := Open(t.TempDir(), Options{ReadOnly: true})
	require.Error(t, err, "an empty directory is not a sealed store")

	// As on a read-only mount: nothing in the directory can be created or
	// changed, Pebble's LOCK file included.
	if os.Getuid() != 0 {
		require.NoError(t, os.Remove(filepath.Join(dir, "LOCK")))
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		for _, e := range entries {
			require.NoError(t, os.Chmod(filepath.Join(dir, e.Name()), 0o444))
		}
		require.NoError(t, os.Chmod(dir, 0o555))
		t.Cleanup(func() { os.Chmod(dir, 0o755) })
	}

	s, err := Open(dir, Options{ReadOnly: true})
	require.NoError(t, err)
	defer s.Close()
	last, ok := s.Last()
	require.True(t, ok)
	require.EqualValues(t, 63, last)
	require.EqualValues(t, 8, s.CheckpointInterval(), "parameters come from the store, not the options")

	require.ErrorIs(t, s.AddRound(64, nil, []byte("h"), nil), ErrReadOnly)
	_, err = s.RemoveNoops(context.Background(), nil)
	require.ErrorIs(t, err, ErrReadOnly)
	require.ErrorIs(t, s.CompactCheckpoints(context.Background()), ErrReadOnly)
	require.NoError(t, s.Sync())

	for _, obj := range []uint64{0, 6, 49} {
		for _, rnd := range []uint64{0, 7, 8, 63} {
			v, ok, err := s.Get(sealedKey(obj), rnd)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, sealedValue(obj, rnd), v, "object %d at round %d", obj, rnd)
		}
	}
	hdr, ok, err := s.Header(63)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, binary.BigEndian.AppendUint64([]byte("hdr"), 63), hdr)

	// A second reader, as another process on another host would be, opens the
	// same sealed store while the first is open; neither writes to it.
	before := dirListing(t, dir)
	s2, err := Open(dir, Options{ReadOnly: true})
	require.NoError(t, err)
	v, ok, err := s2.Get(sealedKey(1), 10)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, sealedValue(1, 10), v)
	require.NoError(t, s2.Close())
	require.Equal(t, before, dirListing(t, dir))
}

func dirListing(t *testing.T, dir string) map[string]int64 {
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	out := make(map[string]int64, len(entries))
	for _, e := range entries {
		info, err := e.Info()
		require.NoError(t, err)
		out[e.Name()] = info.Size()
	}
	return out
}

// TestSealedStoreTrial measures reading a sealed store from a given directory,
// typically on network storage. It is driven by the environment:
//
//	TT_SEALED_BUILD=<dir>  write the store there (objects and rounds below)
//	TT_SEALED_READ=<dir>   open the store there read-only and time reads
//	TT_SEALED_OBJECTS, TT_SEALED_ROUNDS, TT_SEALED_READS  sizes; defaults
//	                       200000 objects, 2000 rounds, 2000 reads
//
// Build on local disk, copy the directory to the target, drop the page cache,
// then read. Without either variable the test is skipped.
func TestSealedStoreTrial(t *testing.T) {
	buildDir, readDir := os.Getenv("TT_SEALED_BUILD"), os.Getenv("TT_SEALED_READ")
	if buildDir == "" && readDir == "" {
		t.Skip("set TT_SEALED_BUILD or TT_SEALED_READ")
	}
	objects := envUint("TT_SEALED_OBJECTS", 200_000)
	rounds := envUint("TT_SEALED_ROUNDS", 2_000)
	reads := envUint("TT_SEALED_READS", 2_000)

	if buildDir != "" {
		start := time.Now()
		require.NoError(t, writeSealed(buildDir, objects, rounds, Options{CheckpointInterval: 64}))
		var size int64
		require.NoError(t, filepath.Walk(buildDir, func(_ string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				size += info.Size()
			}
			return err
		}))
		t.Logf("built %d objects x %d rounds in %v: %d MB", objects, rounds, time.Since(start).Round(time.Millisecond), size>>20)
	}
	if readDir == "" {
		return
	}

	openStart := time.Now()
	s, err := Open(readDir, Options{ReadOnly: true, CacheSize: 8 << 20})
	require.NoError(t, err)
	defer s.Close()
	t.Logf("opened read-only in %v", time.Since(openStart).Round(time.Millisecond))
	last, ok := s.Last()
	require.True(t, ok)
	require.EqualValues(t, rounds-1, last)

	rng := rand.New(rand.NewSource(42))
	latencies := make([]time.Duration, 0, reads)
	readStart := time.Now()
	for i := uint64(0); i < reads; i++ {
		obj, rnd := uint64(rng.Int63n(int64(objects))), uint64(rng.Int63n(int64(rounds)))
		t0 := time.Now()
		v, ok, err := s.Get(sealedKey(obj), rnd)
		latencies = append(latencies, time.Since(t0))
		require.NoError(t, err)
		require.True(t, ok, "object %d at round %d", obj, rnd)
		require.Equal(t, sealedValue(obj, rnd), v, "object %d at round %d", obj, rnd)
	}
	readElapsed := time.Since(readStart)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	pct := func(p float64) time.Duration { return latencies[int(float64(len(latencies)-1)*p)] }
	t.Logf("%d point reads in %v: p50 %v, p90 %v, p99 %v, max %v", reads, readElapsed.Round(time.Millisecond),
		pct(0.5).Round(time.Microsecond), pct(0.9).Round(time.Microsecond), pct(0.99).Round(time.Microsecond), latencies[len(latencies)-1].Round(time.Microsecond))

	scanStart := time.Now()
	var scanned int
	require.NoError(t, s.Scan([]byte{'a'}, nil, rounds/2, func(obj, val []byte) bool {
		scanned++
		return scanned < 10_000
	}))
	t.Logf("scanned %d objects at round %d in %v", scanned, rounds/2, time.Since(scanStart).Round(time.Millisecond))

	versionsStart := time.Now()
	var versions int
	require.NoError(t, s.Versions(sealedKey(3), 0, rounds-1, true, func(rnd uint64, val []byte, ok bool) bool {
		versions++
		return true
	}))
	t.Logf("listed %d versions of one object in %v", versions, time.Since(versionsStart).Round(time.Millisecond))
}

func envUint(name string, def uint64) uint64 {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		panic(fmt.Errorf("%s: %w", name, err))
	}
	return n
}

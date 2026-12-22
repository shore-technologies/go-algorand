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

package blockarchive

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/test/partitiontest"
)

const testSegRounds = 8

func openTest(t *testing.T, dir string) *Archive {
	a, err := Open(NewFSStore(dir), Options{Network: "testnet", Create: true, SegmentRounds: testSegRounds})
	require.NoError(t, err)
	return a
}

// testRecords returns one record per round of the segment starting at first.
// Records differ by round and by tag, and vary in length.
func testRecords(first basics.Round, tag string) [][]byte {
	recs := make([][]byte, testSegRounds)
	for i := range recs {
		recs[i] = []byte(fmt.Sprintf("%s-%0*d", tag, i+1, uint64(first)+uint64(i)))
	}
	return recs
}

func TestOpen(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	dir := t.TempDir()
	_, err := Open(NewFSStore(dir), Options{Network: "testnet"})
	require.ErrorIs(t, err, fs.ErrNotExist)

	a := openTest(t, dir)
	require.Equal(t, "testnet", a.Network())
	require.EqualValues(t, testSegRounds, a.SegmentRounds())

	// Reopening keeps the settings chosen at creation, and rejects
	// conflicting ones.
	a, err = Open(NewFSStore(dir), Options{Create: true})
	require.NoError(t, err)
	require.Equal(t, "testnet", a.Network())
	require.EqualValues(t, testSegRounds, a.SegmentRounds())

	_, err = Open(NewFSStore(dir), Options{Network: "mainnet"})
	require.ErrorContains(t, err, `network "testnet"`)
	_, err = Open(NewFSStore(dir), Options{SegmentRounds: testSegRounds + 1})
	require.ErrorContains(t, err, "rounds per segment")

	a, err = Open(NewFSStore(t.TempDir()), Options{Create: true})
	require.NoError(t, err)
	require.EqualValues(t, DefaultSegmentRounds, a.SegmentRounds())
}

func TestBlocks(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	a := openTest(t, t.TempDir())
	_, err := a.Block(3)
	require.ErrorIs(t, err, ErrNotFound)

	blocks := testRecords(8, "blk")
	require.ErrorContains(t, a.PutBlocks(9, blocks), "not the start of a segment")
	require.ErrorContains(t, a.PutBlocks(8, blocks[1:]), "got 7 blocks")
	missing := testRecords(8, "blk")
	missing[5] = nil
	require.ErrorContains(t, a.PutBlocks(8, missing), "missing block for round 13")

	require.NoError(t, a.PutBlocks(8, blocks))
	for i, want := range blocks {
		got, err := a.Block(basics.Round(8 + i))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err = a.Block(7)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = a.Block(16)
	require.ErrorIs(t, err, ErrNotFound)

	got, err := a.SegmentBlocks(8)
	require.NoError(t, err)
	require.Equal(t, blocks, got)
	_, err = a.SegmentBlocks(0)
	require.ErrorIs(t, err, ErrNotFound)

	// A second contributor with the same blocks is accepted, one with
	// different blocks is not, and neither changes what is stored.
	require.NoError(t, a.PutBlocks(8, blocks))
	require.ErrorIs(t, a.PutBlocks(8, testRecords(8, "other")), ErrConflict)
	got, err = a.SegmentBlocks(8)
	require.NoError(t, err)
	require.Equal(t, blocks, got)
}

func TestCerts(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	a := openTest(t, t.TempDir())
	_, err := a.Certs(0)
	require.ErrorIs(t, err, ErrNotFound)

	// The first contributor has a certificate for every round.
	first := testRecords(0, "certA")
	n, err := a.PutCerts(0, first)
	require.NoError(t, err)
	require.Equal(t, testSegRounds, n)
	n, err = a.PutCerts(0, first)
	require.NoError(t, err)
	require.Zero(t, n)

	// The second contributor agrees on most rounds, has a different
	// certificate for rounds 2 and 5, and nothing for round 7.
	second := testRecords(0, "certA")
	second[2] = []byte("certB-2")
	second[5] = []byte("certB-5")
	second[7] = nil
	n, err = a.PutCerts(0, second)
	require.NoError(t, err)
	require.Equal(t, 2, n)

	for rnd := range basics.Round(testSegRounds) {
		certs, err := a.Certs(rnd)
		require.NoError(t, err)
		want := [][]byte{first[rnd]}
		if rnd == 2 || rnd == 5 {
			want = append(want, second[rnd])
		}
		require.ElementsMatch(t, want, certs, "round %d", rnd)
	}

	all, err := a.SegmentCerts(0)
	require.NoError(t, err)
	require.Len(t, all, testSegRounds)
	require.Len(t, all[1], 1)
	require.Len(t, all[2], 2)

	// Only the two new certificates were written by the second contributor.
	names, err := a.store.List(a.certPrefix(0))
	require.NoError(t, err)
	require.Len(t, names, 2)
	var sizes []int64
	for _, name := range names {
		size, err := a.store.Size(name)
		require.NoError(t, err)
		sizes = append(sizes, size)
	}
	small := int64(headerSize + indexEntrySize*testSegRounds + trailerSize + len("certB-2") + len("certB-5"))
	require.Contains(t, sizes, small)

	_, err = a.PutCerts(0, first[1:])
	require.ErrorContains(t, err, "got 7 certificates")
	_, err = a.PutCerts(3, first)
	require.ErrorContains(t, err, "not the start of a segment")
}

func TestNextRound(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	dir := t.TempDir()
	a := openTest(t, dir)
	next, err := a.NextRound()
	require.NoError(t, err)
	require.Zero(t, next)

	// A segment beyond a gap does not advance NextRound.
	require.NoError(t, a.PutBlocks(16, testRecords(16, "blk")))
	next, err = a.NextRound()
	require.NoError(t, err)
	require.Zero(t, next)

	require.NoError(t, a.PutBlocks(0, testRecords(0, "blk")))
	next, err = a.NextRound()
	require.NoError(t, err)
	require.EqualValues(t, 8, next)

	// Segments written through another handle, as another node would, are
	// noticed by a handle that has already answered NextRound.
	b := openTest(t, dir)
	require.NoError(t, b.PutBlocks(8, testRecords(8, "blk")))
	next, err = a.NextRound()
	require.NoError(t, err)
	require.EqualValues(t, 24, next)

	// A fresh handle computes the same answer from the directory listing.
	next, err = openTest(t, dir).NextRound()
	require.NoError(t, err)
	require.EqualValues(t, 24, next)
}

// TestSegmentDirs checks that segments are spread over directories and found
// again, using rounds far enough apart to land in different ones.
func TestSegmentDirs(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	dir := t.TempDir()
	a := openTest(t, dir)
	far := basics.Round(testSegRounds * segmentsPerDir * 3)
	require.NoError(t, a.PutBlocks(0, testRecords(0, "blk")))
	require.NoError(t, a.PutBlocks(far, testRecords(far, "blk")))
	_, err := a.PutCerts(far, testRecords(far, "cert"))
	require.NoError(t, err)

	require.FileExists(t, filepath.Join(dir, "blocks", "000000", "000000000000.blk"))
	require.FileExists(t, filepath.Join(dir, "blocks", "000003", "000000024000.blk"))
	blk, err := a.Block(far + 1)
	require.NoError(t, err)
	require.Equal(t, testRecords(far, "blk")[1], blk)
	certs, err := a.Certs(far + 1)
	require.NoError(t, err)
	require.Equal(t, [][]byte{testRecords(far, "cert")[1]}, certs)
}

func TestCorruption(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	dir := t.TempDir()
	a := openTest(t, dir)
	blocks := testRecords(0, "blk")
	require.NoError(t, a.PutBlocks(0, blocks))

	// Flip one byte in the payload of round 3.
	file := filepath.Join(dir, filepath.FromSlash(a.blockName(0)))
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	offset := headerSize + indexEntrySize*testSegRounds
	for _, blk := range blocks[:3] {
		offset += len(blk)
	}
	data[offset] ^= 0xff
	require.NoError(t, os.WriteFile(file, data, 0644))

	_, err = a.Block(3)
	require.ErrorContains(t, err, "round 3 checksum mismatch")
	// Other rounds of the segment are still readable individually, but the
	// segment as a whole is rejected.
	blk, err := a.Block(4)
	require.NoError(t, err)
	require.Equal(t, blocks[4], blk)
	_, err = a.SegmentBlocks(0)
	require.ErrorContains(t, err, "digest mismatch")

	require.NoError(t, os.WriteFile(file, data[:len(data)/2], 0644))
	_, err = a.SegmentBlocks(0)
	require.ErrorContains(t, err, "truncated")
	_, err = a.Block(7)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestFSStore(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	dir := t.TempDir()
	s := NewFSStore(dir)

	names, err := s.List("a/")
	require.NoError(t, err)
	require.Empty(t, names)
	_, err = s.Size("a/b/one")
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.ErrorIs(t, s.ReadAt("a/b/one", make([]byte, 1), 0), fs.ErrNotExist)

	require.NoError(t, s.Create("a/b/one", []byte("first")))
	require.ErrorIs(t, s.Create("a/b/one", []byte("second")), ErrExists)
	size, err := s.Size("a/b/one")
	require.NoError(t, err)
	require.EqualValues(t, 5, size)

	p := make([]byte, 3)
	require.NoError(t, s.ReadAt("a/b/one", p, 2))
	require.Equal(t, "rst", string(p))
	require.ErrorIs(t, s.ReadAt("a/b/one", p, 3), io.ErrUnexpectedEOF)

	require.NoError(t, s.Create("a/b/two", nil))
	require.NoError(t, s.Create("a/c/one", nil))
	require.NoError(t, s.Create("a/bb", nil))
	// A leftover temporary file from an interrupted Create is not an object.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a", "b", tmpPrefix+"123"), nil, 0600))

	names, err = s.List("a/b/")
	require.NoError(t, err)
	require.Equal(t, []string{"a/b/one", "a/b/two"}, names)
	names, err = s.List("a/b/t")
	require.NoError(t, err)
	require.Equal(t, []string{"a/b/two"}, names)
	names, err = s.List("a/")
	require.NoError(t, err)
	require.Equal(t, []string{"a/b/one", "a/b/two", "a/bb", "a/c/one"}, names)

	// Create leaves no temporary files behind, including when it loses to
	// an existing object.
	entries, err := os.ReadDir(filepath.Join(dir, "a", "c"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.ErrorIs(t, s.Create("a/c/one", []byte("x")), ErrExists)
	entries, err = os.ReadDir(filepath.Join(dir, "a", "c"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

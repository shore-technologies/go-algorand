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

// Package blockarchive stores committed blocks and their certificates as
// immutable segment files in a Store that many nodes can share.
//
// Blocks and certificates are kept apart. A committed block has a single
// canonical encoding, so every contributor produces the same block segment.
// Certificates differ between nodes, so the archive keeps every distinct
// certificate it is given for a round.
package blockarchive

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path"
	"strconv"
	"strings"

	"github.com/algorand/go-deadlock"

	"github.com/algorand/go-algorand/data/basics"
)

const (
	manifestName  = "archive.json"
	formatVersion = 1

	// DefaultSegmentRounds is the number of rounds per segment of a newly
	// created archive.
	DefaultSegmentRounds = 1000

	// segmentsPerDir bounds the number of block segments in one directory.
	segmentsPerDir = 1000

	blocksDir = "blocks"
	certsDir  = "certs"
	blockExt  = ".blk"
	certExt   = ".crt"
)

// ErrNotFound is returned when the archive has no record for a round.
var ErrNotFound = errors.New("blockarchive: round not in archive")

// ErrConflict is returned by PutBlocks when the archive already holds
// different blocks for the same rounds.
var ErrConflict = errors.New("blockarchive: archive holds different blocks for these rounds")

type manifest struct {
	Version       int    `json:"version"`
	Network       string `json:"network"`
	SegmentRounds uint64 `json:"segment-rounds"`
}

// Options configures Open.
type Options struct {
	// Network is the genesis ID the archive must belong to. If empty, any
	// network is accepted when opening an existing archive.
	Network string
	// Create initializes the archive if the Store does not hold one.
	Create bool
	// SegmentRounds is the number of rounds per segment. Zero means
	// DefaultSegmentRounds when creating, and any value when opening.
	SegmentRounds uint64
}

// Archive reads and writes segments in a Store. It is safe for concurrent use.
type Archive struct {
	store     Store
	network   string
	segRounds uint64

	mu deadlock.Mutex
	// next is a lower bound of NextRound: block segments exist for all
	// rounds below it.
	next basics.Round
	// listed is set once next has been initialized from Store.List.
	listed bool
}

// Open opens the archive in store, creating it if opts.Create is set and the
// store is empty.
func Open(store Store, opts Options) (*Archive, error) {
	data, err := readObject(store, manifestName)
	if errors.Is(err, fs.ErrNotExist) && opts.Create {
		m := manifest{Version: formatVersion, Network: opts.Network, SegmentRounds: opts.SegmentRounds}
		if m.SegmentRounds == 0 {
			m.SegmentRounds = DefaultSegmentRounds
		}
		data, err = json.Marshal(m)
		if err != nil {
			return nil, err
		}
		err = store.Create(manifestName, data)
		if errors.Is(err, ErrExists) {
			// Another writer created the archive first; use its manifest.
			data, err = readObject(store, manifestName)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("blockarchive: reading %s: %w", manifestName, err)
	}
	var m manifest
	if err = json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("blockarchive: parsing %s: %w", manifestName, err)
	}
	if m.Version != formatVersion {
		return nil, fmt.Errorf("blockarchive: unsupported archive version %d", m.Version)
	}
	if m.SegmentRounds == 0 {
		return nil, fmt.Errorf("blockarchive: %s has no segment size", manifestName)
	}
	if opts.Network != "" && m.Network != opts.Network {
		return nil, fmt.Errorf("blockarchive: archive is for network %q, not %q", m.Network, opts.Network)
	}
	if opts.SegmentRounds != 0 && m.SegmentRounds != opts.SegmentRounds {
		return nil, fmt.Errorf("blockarchive: archive has %d rounds per segment, not %d", m.SegmentRounds, opts.SegmentRounds)
	}
	return &Archive{store: store, network: m.Network, segRounds: m.SegmentRounds}, nil
}

// Network returns the genesis ID the archive was created for.
func (a *Archive) Network() string {
	return a.network
}

// SegmentRounds returns the number of rounds per segment.
func (a *Archive) SegmentRounds() uint64 {
	return a.segRounds
}

// SegmentFirst returns the first round of the segment containing rnd.
func (a *Archive) SegmentFirst(rnd basics.Round) basics.Round {
	return rnd - rnd%basics.Round(a.segRounds)
}

func (a *Archive) segmentDir(first basics.Round) string {
	return fmt.Sprintf("%06d", uint64(first)/(a.segRounds*segmentsPerDir))
}

func (a *Archive) blockName(first basics.Round) string {
	return fmt.Sprintf("%s/%s/%012d%s", blocksDir, a.segmentDir(first), uint64(first), blockExt)
}

// certPrefix is the common name prefix of all certificate segments starting at first.
func (a *Archive) certPrefix(first basics.Round) string {
	return fmt.Sprintf("%s/%s/%012d.", certsDir, a.segmentDir(first), uint64(first))
}

func readObject(store Store, name string) ([]byte, error) {
	size, err := store.Size(name)
	if err != nil {
		return nil, err
	}
	data := make([]byte, size)
	if err = store.ReadAt(name, data, 0); err != nil {
		return nil, err
	}
	return data, nil
}

// readRecord reads the record for rnd from one segment without reading the
// rest of the segment.
func (a *Archive) readRecord(name string, kind segmentKind, rnd basics.Round) ([]byte, error) {
	var hb [headerSize]byte
	if err := a.store.ReadAt(name, hb[:], 0); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("blockarchive: %s: %w", name, err)
	}
	hdr, err := decodeHeader(hb[:])
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, name)
	}
	first := a.SegmentFirst(rnd)
	if hdr.kind != kind || hdr.first != first {
		return nil, fmt.Errorf("blockarchive: %s has kind %d and first round %d", name, hdr.kind, hdr.first)
	}
	i := uint64(rnd - first)
	if i >= uint64(hdr.count) {
		return nil, ErrNotFound
	}
	var eb [indexEntrySize]byte
	if err = a.store.ReadAt(name, eb[:], int64(headerSize+indexEntrySize*i)); err != nil {
		return nil, fmt.Errorf("blockarchive: %s: %w", name, err)
	}
	e := decodeIndexEntry(eb[:])
	if e.length == 0 {
		return nil, ErrNotFound
	}
	rec := make([]byte, e.length)
	if err = a.store.ReadAt(name, rec, int64(e.offset)); err != nil {
		return nil, fmt.Errorf("blockarchive: %s: %w", name, err)
	}
	if crc32.Checksum(rec, crcTable) != e.crc {
		return nil, fmt.Errorf("blockarchive: %s: round %d checksum mismatch", name, rnd)
	}
	return rec, nil
}

// readSegment reads and fully checks one segment.
func (a *Archive) readSegment(name string, kind segmentKind, first basics.Round) ([][]byte, error) {
	data, err := readObject(a.store, name)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("blockarchive: %s: %w", name, err)
	}
	hdr, records, err := decodeSegment(data)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, name)
	}
	if hdr.kind != kind || hdr.first != first || uint64(hdr.count) != a.segRounds {
		return nil, fmt.Errorf("blockarchive: %s has kind %d, first round %d and %d records", name, hdr.kind, hdr.first, hdr.count)
	}
	return records, nil
}

// Block returns the encoded block of round rnd.
func (a *Archive) Block(rnd basics.Round) ([]byte, error) {
	return a.readRecord(a.blockName(a.SegmentFirst(rnd)), kindBlocks, rnd)
}

// Certs returns every distinct encoded certificate the archive holds for
// round rnd, in a stable order.
func (a *Archive) Certs(rnd basics.Round) ([][]byte, error) {
	names, err := a.store.List(a.certPrefix(a.SegmentFirst(rnd)))
	if err != nil {
		return nil, err
	}
	var certs [][]byte
	for _, name := range names {
		cert, err := a.readRecord(name, kindCerts, rnd)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		certs = appendDistinct(certs, cert)
	}
	if len(certs) == 0 {
		return nil, ErrNotFound
	}
	return certs, nil
}

func appendDistinct(set [][]byte, rec []byte) [][]byte {
	for _, have := range set {
		if bytes.Equal(have, rec) {
			return set
		}
	}
	return append(set, rec)
}

// SegmentBlocks returns the encoded blocks of the whole segment starting at
// first, after checking the segment digest and every record checksum.
func (a *Archive) SegmentBlocks(first basics.Round) ([][]byte, error) {
	if err := a.checkAligned(first); err != nil {
		return nil, err
	}
	return a.readSegment(a.blockName(first), kindBlocks, first)
}

// SegmentCerts returns, for each round of the segment starting at first, the
// distinct encoded certificates the archive holds, after checking the digest
// and record checksums of every certificate segment involved.
func (a *Archive) SegmentCerts(first basics.Round) ([][][]byte, error) {
	if err := a.checkAligned(first); err != nil {
		return nil, err
	}
	names, err := a.store.List(a.certPrefix(first))
	if err != nil {
		return nil, err
	}
	certs := make([][][]byte, a.segRounds)
	for _, name := range names {
		records, err := a.readSegment(name, kindCerts, first)
		if err != nil {
			return nil, err
		}
		for i, rec := range records {
			if rec != nil {
				certs[i] = appendDistinct(certs[i], rec)
			}
		}
	}
	return certs, nil
}

func (a *Archive) checkAligned(first basics.Round) error {
	if uint64(first)%a.segRounds != 0 {
		return fmt.Errorf("blockarchive: round %d is not the start of a segment", first)
	}
	return nil
}

// PutBlocks stores the encoded blocks of rounds first..first+SegmentRounds-1.
// It succeeds without writing if the archive already holds the same blocks,
// and returns ErrConflict if it holds different ones.
func (a *Archive) PutBlocks(first basics.Round, blocks [][]byte) error {
	if err := a.checkAligned(first); err != nil {
		return err
	}
	if uint64(len(blocks)) != a.segRounds {
		return fmt.Errorf("blockarchive: got %d blocks for a segment of %d rounds", len(blocks), a.segRounds)
	}
	for i, blk := range blocks {
		if len(blk) == 0 {
			return fmt.Errorf("blockarchive: missing block for round %d", uint64(first)+uint64(i))
		}
	}
	data, err := encodeSegment(kindBlocks, first, blocks)
	if err != nil {
		return err
	}
	name := a.blockName(first)
	err = a.store.Create(name, data)
	if !errors.Is(err, ErrExists) {
		return err
	}
	// encodeSegment is deterministic, so equal trailers mean equal blocks.
	size, err := a.store.Size(name)
	if err != nil {
		return err
	}
	var have [trailerSize]byte
	if size < trailerSize {
		return fmt.Errorf("blockarchive: %s truncated", name)
	}
	if err = a.store.ReadAt(name, have[:], size-trailerSize); err != nil {
		return err
	}
	if !bytes.Equal(have[:], data[len(data)-trailerSize:]) {
		return fmt.Errorf("%w: %s", ErrConflict, name)
	}
	return nil
}

// PutCerts adds encoded certificates for rounds first..first+SegmentRounds-1.
// certs[i] belongs to round first+i and may be empty to contribute nothing
// for that round. Certificates the archive already holds are skipped. It
// returns the number of certificates added.
func (a *Archive) PutCerts(first basics.Round, certs [][]byte) (int, error) {
	if uint64(len(certs)) != a.segRounds {
		return 0, fmt.Errorf("blockarchive: got %d certificates for a segment of %d rounds", len(certs), a.segRounds)
	}
	have, err := a.SegmentCerts(first)
	if err != nil {
		return 0, err
	}
	added := 0
	fresh := make([][]byte, len(certs))
	for i, cert := range certs {
		if len(cert) == 0 || len(appendDistinct(have[i], cert)) == len(have[i]) {
			continue
		}
		fresh[i] = cert
		added++
	}
	if added == 0 {
		return 0, nil
	}
	data, err := encodeSegment(kindCerts, first, fresh)
	if err != nil {
		return 0, err
	}
	// Naming the segment by its digest lets any number of contributors add
	// segments for the same rounds without coordinating.
	digest := hex.EncodeToString(data[len(data)-trailerSize:])[:32]
	err = a.store.Create(a.certPrefix(first)+digest+certExt, data)
	if errors.Is(err, ErrExists) {
		// A concurrent writer added the same certificates.
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return added, nil
}

// NextRound returns the first round the archive has no block for, counting
// contiguously from round 0. All blocks below it are available.
func (a *Archive) NextRound() (basics.Round, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.listed {
		names, err := a.store.List(blocksDir + "/")
		if err != nil {
			return 0, err
		}
		have := make(map[uint64]bool, len(names))
		for _, name := range names {
			base, ok := strings.CutSuffix(path.Base(name), blockExt)
			if !ok {
				continue
			}
			first, err := strconv.ParseUint(base, 10, 64)
			if err != nil {
				continue
			}
			have[first] = true
		}
		for have[uint64(a.next)] {
			a.next += basics.Round(a.segRounds)
		}
		a.listed = true
	}
	// Pick up segments other writers added since the last call.
	for {
		_, err := a.store.Size(a.blockName(a.next))
		if errors.Is(err, fs.ErrNotExist) {
			return a.next, nil
		}
		if err != nil {
			return 0, err
		}
		a.next += basics.Round(a.segRounds)
	}
}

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
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"os"
)

// keyFilter is a Bloom filter over the object keys a sealed range has a
// record of. A read of an object at a round in a newer range skips the
// sealed ranges whose filter says the object was never written there. About
// ten bits per key: one lookup in a hundred visits a range for nothing.
//
// File format: "TTKF" magic, uint32 hashes, uint64 bits, uint64 keys, then
// the bit array.
type keyFilter struct {
	bits []uint64
	m    uint64 // number of bits
	k    uint32 // hashes per key
	keys uint64 // keys added
}

const (
	filterMagic       = "TTKF"
	filterBitsPerKey  = 10
	filterHeaderBytes = 4 + 4 + 8 + 8
)

// newKeyFilter sizes a filter for n keys.
func newKeyFilter(n uint64) *keyFilter {
	if n == 0 {
		n = 1
	}
	m := n * filterBitsPerKey
	m = (m + 63) &^ 63
	k := uint32(math.Round(float64(filterBitsPerKey) * math.Ln2))
	if k < 1 {
		k = 1
	}
	return &keyFilter{bits: make([]uint64, m/64), m: m, k: k}
}

// filterHashes returns the two 64-bit hashes that double hashing combines.
func filterHashes(key []byte) (uint64, uint64) {
	h := fnv.New64a()
	h.Write(key)
	h1 := h.Sum64()
	h.Reset()
	h.Write([]byte{0xff})
	h.Write(key)
	h2 := h.Sum64() | 1 // odd, so every probe moves
	return h1, h2
}

func (f *keyFilter) add(key []byte) {
	h1, h2 := filterHashes(key)
	for i := uint32(0); i < f.k; i++ {
		bit := (h1 + uint64(i)*h2) % f.m
		f.bits[bit/64] |= 1 << (bit % 64)
	}
	f.keys++
}

// mayContain reports whether key may have been added; false is certain.
func (f *keyFilter) mayContain(key []byte) bool {
	if f == nil {
		return true
	}
	h1, h2 := filterHashes(key)
	for i := uint32(0); i < f.k; i++ {
		bit := (h1 + uint64(i)*h2) % f.m
		if f.bits[bit/64]&(1<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}

func (f *keyFilter) marshal() []byte {
	out := make([]byte, filterHeaderBytes, filterHeaderBytes+len(f.bits)*8)
	copy(out, filterMagic)
	binary.LittleEndian.PutUint32(out[4:], f.k)
	binary.LittleEndian.PutUint64(out[8:], f.m)
	binary.LittleEndian.PutUint64(out[16:], f.keys)
	for _, w := range f.bits {
		out = binary.LittleEndian.AppendUint64(out, w)
	}
	return out
}

func unmarshalKeyFilter(b []byte) (*keyFilter, error) {
	if len(b) < filterHeaderBytes || string(b[:4]) != filterMagic {
		return nil, errors.New("timetravel: not a key filter")
	}
	f := &keyFilter{
		k:    binary.LittleEndian.Uint32(b[4:]),
		m:    binary.LittleEndian.Uint64(b[8:]),
		keys: binary.LittleEndian.Uint64(b[16:]),
	}
	body := b[filterHeaderBytes:]
	if f.k == 0 || f.m == 0 || f.m%64 != 0 || uint64(len(body)) != f.m/8 {
		return nil, fmt.Errorf("timetravel: key filter of %d bits with %d hashes does not match its %d bytes", f.m, f.k, len(body))
	}
	f.bits = make([]uint64, f.m/64)
	for i := range f.bits {
		f.bits[i] = binary.LittleEndian.Uint64(body[i*8:])
	}
	return f, nil
}

// writeFile writes the filter under a temporary name, then renames it into
// place, so a reader never sees a partial file.
func (f *keyFilter) writeFile(path string) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, f.marshal(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func readKeyFilter(path string) (*keyFilter, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return unmarshalKeyFilter(b)
}

// buildKeyFilter fills a filter with every object the store has a record of.
// It walks the store once to collect the keys' hashes, then sizes the filter
// from their count.
func buildKeyFilter(s *Store) (*keyFilter, error) {
	type pair struct{ h1, h2 uint64 }
	var hashes []pair
	err := s.Objects(nil, func(obj []byte) bool {
		h1, h2 := filterHashes(obj)
		hashes = append(hashes, pair{h1, h2})
		return true
	})
	if err != nil {
		return nil, err
	}
	f := newKeyFilter(uint64(len(hashes)))
	for _, h := range hashes {
		for i := uint32(0); i < f.k; i++ {
			bit := (h.h1 + uint64(i)*h.h2) % f.m
			f.bits[bit/64] |= 1 << (bit % 64)
		}
		f.keys++
	}
	return f, nil
}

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
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/algorand/go-algorand/data/basics"
)

// A segment holds the records of a contiguous range of rounds:
//
//	header   magic [8], kind u8, reserved [3], first round u64, count u32
//	index    count entries of: offset u64, length u32, crc32c u32
//	payload  the records, in round order
//	trailer  SHA-256 of everything before it
//
// Integers are big-endian and offsets are from the start of the segment. An
// index entry with length 0 means the segment has no record for that round.
// The encoding is deterministic, so two segments with the same records have
// the same trailer.
const (
	segmentMagic   = "ALGOSEG1"
	headerSize     = 24
	indexEntrySize = 16
	trailerSize    = sha256.Size
)

type segmentKind uint8

const (
	kindBlocks segmentKind = 1
	kindCerts  segmentKind = 2
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type segmentHeader struct {
	kind  segmentKind
	first basics.Round
	count uint32
}

type indexEntry struct {
	offset uint64
	length uint32
	crc    uint32
}

func encodeSegment(kind segmentKind, first basics.Round, records [][]byte) ([]byte, error) {
	if uint64(len(records)) > math.MaxUint32 {
		return nil, fmt.Errorf("blockarchive: %d records do not fit in a segment", len(records))
	}
	size := headerSize + indexEntrySize*len(records) + trailerSize
	for _, rec := range records {
		if uint64(len(rec)) > math.MaxUint32 {
			return nil, fmt.Errorf("blockarchive: record of %d bytes does not fit in a segment", len(rec))
		}
		size += len(rec)
	}
	buf := make([]byte, 0, size)
	buf = append(buf, segmentMagic...)
	buf = append(buf, byte(kind), 0, 0, 0)
	buf = binary.BigEndian.AppendUint64(buf, uint64(first))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(records)))
	offset := uint64(headerSize + indexEntrySize*len(records))
	for _, rec := range records {
		buf = binary.BigEndian.AppendUint64(buf, offset)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(rec)))
		buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(rec, crcTable))
		offset += uint64(len(rec))
	}
	for _, rec := range records {
		buf = append(buf, rec...)
	}
	sum := sha256.Sum256(buf)
	return append(buf, sum[:]...), nil
}

func decodeHeader(b []byte) (segmentHeader, error) {
	if len(b) < headerSize || string(b[:8]) != segmentMagic {
		return segmentHeader{}, fmt.Errorf("blockarchive: not a segment")
	}
	return segmentHeader{
		kind:  segmentKind(b[8]),
		first: basics.Round(binary.BigEndian.Uint64(b[12:20])),
		count: binary.BigEndian.Uint32(b[20:24]),
	}, nil
}

func decodeIndexEntry(b []byte) indexEntry {
	return indexEntry{
		offset: binary.BigEndian.Uint64(b[0:8]),
		length: binary.BigEndian.Uint32(b[8:12]),
		crc:    binary.BigEndian.Uint32(b[12:16]),
	}
}

// decodeSegment checks the trailer and every record checksum of a whole
// segment and returns its records. Rounds without a record yield nil.
func decodeSegment(data []byte) (segmentHeader, [][]byte, error) {
	hdr, err := decodeHeader(data)
	if err != nil {
		return hdr, nil, err
	}
	indexEnd := uint64(headerSize) + indexEntrySize*uint64(hdr.count)
	if uint64(len(data)) < indexEnd+trailerSize {
		return hdr, nil, fmt.Errorf("blockarchive: segment truncated")
	}
	body := data[:len(data)-trailerSize]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], data[len(body):]) {
		return hdr, nil, fmt.Errorf("blockarchive: segment digest mismatch")
	}
	records := make([][]byte, hdr.count)
	for i := range records {
		e := decodeIndexEntry(data[headerSize+indexEntrySize*i:])
		if e.length == 0 {
			continue
		}
		end := e.offset + uint64(e.length)
		if e.offset < indexEnd || end > uint64(len(body)) {
			return hdr, nil, fmt.Errorf("blockarchive: record %d out of bounds", i)
		}
		rec := data[e.offset:end]
		if crc32.Checksum(rec, crcTable) != e.crc {
			return hdr, nil, fmt.Errorf("blockarchive: record %d checksum mismatch", i)
		}
		records[i] = rec
	}
	return hdr, records, nil
}

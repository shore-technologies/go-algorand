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
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble/v2"
)

// History is what the ledger reads and writes: a Store, or Ranges of them.
type History interface {
	AddRound(rnd uint64, changes []Change, hdr []byte, expired *uint64) error
	AddIndexedRound(rnd uint64, changes, index []Change, hdr []byte, expired *uint64) error
	IndexGet(key []byte) ([]byte, bool, error)
	IndexScan(prefix, after []byte, desc bool, fn func(key, val []byte) bool) error
	Sync() error
	Close() error
	Last() (uint64, bool)
	CheckpointInterval() uint64
	Get(obj []byte, rnd uint64) ([]byte, bool, error)
	Header(rnd uint64) ([]byte, bool, error)
	Digest(rnd uint64) ([]byte, bool, error)
	ExpiredStake(rnd uint64) (uint64, bool, error)
	Scan(prefix, after []byte, rnd uint64, fn func(obj, val []byte) bool) error
	Objects(prefix []byte, fn func(obj []byte) bool) error
	Versions(obj []byte, lo, hi uint64, desc bool, fn func(rnd uint64, val []byte, ok bool) bool) error
}

var (
	_ History = (*Store)(nil)
	_ History = (*Ranges)(nil)
)

// Ranges is the history split into consecutive round ranges of a fixed
// size, each its own Store. The range holding the newest rounds is written;
// a range is sealed once its last round is written, and from then on only
// read, so it can be copied to slower storage and served from there. A
// catalog in the ranges directory records every sealed range: its rounds,
// its location and the checksum of its files. Each sealed range also has a
// small key filter next to the catalog, so a read skips the ranges that
// never wrote the object.
//
// A range holds a record of an object only for the rounds in which it
// changed. Reading an object at a round starts in the range holding that
// round and continues to older ranges until one has a record; an object
// that none has did not exist. Version lists and prefix scans merge the
// ranges.
//
// Layout of the ranges directory:
//
//	catalog.json                the catalog
//	r<first round, 20 digits>/  a range still on local storage
//	filters/r<first>.filter     the key filter of a sealed range
type Ranges struct {
	dir   string
	size  uint64 // rounds per range
	opts  Options
	hooks RangeHooks
	cache *pebble.Cache // one block cache for every range

	mu       sync.RWMutex // guards everything below
	sealed   []*sealedRange
	cur      *Store // nil until the first round is written
	curFirst uint64
	catalog  catalog
	closed   bool

	writeMu sync.Mutex // serializes AddRound and Move
}

// RangeHooks lets the owner observe range events.
type RangeHooks struct {
	// Sealed is called after a range is sealed and catalogued.
	Sealed func(RangeInfo)
}

type sealedRange struct {
	entry  catalogEntry
	store  *Store
	filter *keyFilter // nil while it is being built: every object may be present
}

// RangeInfo describes one sealed range.
type RangeInfo struct {
	First    uint64 `json:"first"`
	Last     uint64 `json:"last"`
	Location string `json:"location"` // directory, absolute
	Checksum string `json:"checksum"`
	Keys     uint64 `json:"keys"` // distinct objects with a record in the range
}

type catalog struct {
	Version            int            `json:"version"`
	RangeRounds        uint64         `json:"range_rounds"`
	CheckpointInterval uint64         `json:"checkpoint_interval"`
	Incremental        bool           `json:"incremental,omitempty"`
	CurrentFirst       *uint64        `json:"current_first,omitempty"`
	Sealed             []catalogEntry `json:"sealed"`
}

type catalogEntry struct {
	First    uint64 `json:"first"`
	Last     uint64 `json:"last"`
	Location string `json:"location"` // relative to the ranges directory unless absolute
	Checksum string `json:"checksum"`
	Keys     uint64 `json:"keys"`
}

const (
	catalogVersion = 1
	catalogFile    = "catalog.json"
	filtersDir     = "filters"
)

// ErrRangeMissing is returned when a catalogued range cannot be opened.
var ErrRangeMissing = errors.New("timetravel: a catalogued range is missing")

func rangeDirName(first uint64) string { return fmt.Sprintf("r%020d", first) }

// OpenRanges opens the ranges in dir, creating the directory and catalog if
// they do not exist. rangeRounds is the number of rounds per range; it must
// be a multiple of o.CheckpointInterval. An existing catalog's size wins
// over rangeRounds, which may then be 0. Every sealed range is opened
// read-only from its catalogued location; a missing or empty one is an
// error, so a service does not start with part of its history.
func OpenRanges(dir string, rangeRounds uint64, o Options) (*Ranges, error) {
	if o.CheckpointInterval == 0 {
		o.CheckpointInterval = 1
	}
	if err := os.MkdirAll(filepath.Join(dir, filtersDir), 0o755); err != nil {
		return nil, err
	}
	r := &Ranges{dir: dir}
	if o.Cache == nil {
		if o.CacheSize == 0 {
			o.CacheSize = 256 << 20
		}
		r.cache = pebble.NewCache(o.CacheSize)
		o.Cache = r.cache
	}
	r.opts = o
	cat, err := readCatalog(filepath.Join(dir, catalogFile))
	switch {
	case errors.Is(err, os.ErrNotExist):
		if rangeRounds == 0 {
			r.closeAll()
			return nil, errors.New("timetravel: a new ranges directory needs the number of rounds per range")
		}
		if rangeRounds%o.CheckpointInterval != 0 {
			r.closeAll()
			return nil, fmt.Errorf("timetravel: %d rounds per range is not a multiple of the checkpoint interval %d", rangeRounds, o.CheckpointInterval)
		}
		r.catalog = catalog{Version: catalogVersion, RangeRounds: rangeRounds, CheckpointInterval: o.CheckpointInterval, Incremental: o.Incremental, Sealed: []catalogEntry{}}
		if err = writeCatalog(filepath.Join(dir, catalogFile), r.catalog); err != nil {
			r.closeAll()
			return nil, err
		}
	case err != nil:
		r.closeAll()
		return nil, err
	default:
		if cat.Version != catalogVersion {
			r.closeAll()
			return nil, fmt.Errorf("timetravel: catalog %s is version %d, this build reads version %d", dir, cat.Version, catalogVersion)
		}
		if rangeRounds != 0 && rangeRounds != cat.RangeRounds {
			r.closeAll()
			return nil, fmt.Errorf("timetravel: catalog %s has %d rounds per range, not %d", dir, cat.RangeRounds, rangeRounds)
		}
		r.catalog = cat
		r.opts.CheckpointInterval, r.opts.Incremental = cat.CheckpointInterval, cat.Incremental
	}
	r.size = r.catalog.RangeRounds

	for i, e := range r.catalog.Sealed {
		if e.First%r.size != 0 || e.Last != e.First+r.size-1 || (i > 0 && e.First != r.catalog.Sealed[i-1].Last+1) {
			r.closeAll()
			return nil, fmt.Errorf("timetravel: catalog %s: sealed range %d..%d is out of place", dir, e.First, e.Last)
		}
		sr, err := r.openSealed(e)
		if err != nil {
			r.closeAll()
			return nil, err
		}
		r.sealed = append(r.sealed, sr)
	}
	if r.catalog.CurrentFirst != nil {
		first := *r.catalog.CurrentFirst
		if n := len(r.sealed); n > 0 && first != r.sealed[n-1].entry.Last+1 {
			r.closeAll()
			return nil, fmt.Errorf("timetravel: catalog %s: the current range starts at %d, after sealed range ending at %d", dir, first, r.sealed[n-1].entry.Last)
		}
		if err := r.openCurrent(first, nil); err != nil {
			r.closeAll()
			return nil, err
		}
	} else if len(r.sealed) > 0 {
		r.closeAll()
		return nil, fmt.Errorf("timetravel: catalog %s has sealed ranges but no current range", dir)
	}
	return r, nil
}

func (r *Ranges) resolve(location string) string {
	if filepath.IsAbs(location) {
		return location
	}
	return filepath.Join(r.dir, location)
}

func (r *Ranges) openSealed(e catalogEntry) (*sealedRange, error) {
	path := r.resolve(e.Location)
	if entries, err := os.ReadDir(path); err != nil || len(entries) == 0 {
		return nil, fmt.Errorf("%w: rounds %d..%d at %s", ErrRangeMissing, e.First, e.Last, path)
	}
	o := r.opts
	o.ReadOnly = true
	s, err := Open(path, o)
	if err != nil {
		return nil, fmt.Errorf("timetravel: opening sealed range %d..%d at %s: %w", e.First, e.Last, path, err)
	}
	if last, ok := s.Last(); !ok || last != e.Last {
		s.Close()
		return nil, fmt.Errorf("timetravel: sealed range at %s ends at round %d, the catalog says %d", path, last, e.Last)
	}
	first := e.First
	s.before = func(obj []byte) ([]byte, bool, error) { return r.getBelow(obj, first) }
	sr := &sealedRange{entry: e, store: s}
	if e.Checksum != "" {
		// a range sealed before its filter was written has none yet
		f, err := readKeyFilter(r.filterPath(e.First))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			s.Close()
			return nil, err
		}
		sr.filter = f
	}
	return sr, nil
}

func (r *Ranges) filterPath(first uint64) string {
	return filepath.Join(r.dir, filtersDir, rangeDirName(first)+".filter")
}

// openCurrent opens or creates the writable range starting at first. dedup
// carries the previous range's cache of last-written states, so an unchanged
// value is not stored again just because a new range began.
func (r *Ranges) openCurrent(first uint64, dedup *lastWritten) error {
	s, err := Open(filepath.Join(r.dir, rangeDirName(first)), r.opts)
	if err != nil {
		return fmt.Errorf("timetravel: opening current range at %d: %w", first, err)
	}
	if last, ok := s.Last(); ok && (last < first || last > first+r.size-1) {
		s.Close()
		return fmt.Errorf("timetravel: current range at %d holds round %d", first, last)
	}
	if dedup != nil {
		s.dedup = dedup
	}
	s.before = func(obj []byte) ([]byte, bool, error) { return r.getBelow(obj, first) }
	r.cur, r.curFirst = s, first
	return nil
}

func (r *Ranges) closeAll() {
	for _, sr := range r.sealed {
		sr.store.Close()
	}
	if r.cur != nil {
		r.cur.Close()
	}
	if r.cache != nil {
		r.cache.Unref()
		r.cache = nil
	}
}

// Close closes every range.
func (r *Ranges) Close() error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var first error
	for _, sr := range r.sealed {
		if err := sr.store.Close(); err != nil && first == nil {
			first = err
		}
	}
	if r.cur != nil {
		if err := r.cur.Close(); err != nil && first == nil {
			first = err
		}
	}
	if r.cache != nil {
		r.cache.Unref()
		r.cache = nil
	}
	return first
}

// RangeRounds returns the number of rounds per range.
func (r *Ranges) RangeRounds() uint64 { return r.size }

// CheckpointInterval returns N.
func (r *Ranges) CheckpointInterval() uint64 { return r.opts.CheckpointInterval }

// Last returns the last stored round, or ok=false if nothing is stored.
func (r *Ranges) Last() (uint64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.last()
}

func (r *Ranges) last() (uint64, bool) {
	if r.cur != nil {
		if last, ok := r.cur.Last(); ok {
			return last, true
		}
	}
	if n := len(r.sealed); n > 0 {
		return r.sealed[n-1].entry.Last, true
	}
	return 0, false
}

// Sync makes all added rounds durable.
func (r *Ranges) Sync() error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	if r.cur == nil {
		return nil
	}
	return r.cur.Sync()
}

// Sealed lists the sealed ranges, oldest first.
func (r *Ranges) Sealed() []RangeInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RangeInfo, len(r.sealed))
	for i, sr := range r.sealed {
		out[i] = r.info(sr.entry)
	}
	return out
}

func (r *Ranges) info(e catalogEntry) RangeInfo {
	return RangeInfo{First: e.First, Last: e.Last, Location: r.resolve(e.Location), Checksum: e.Checksum, Keys: e.Keys}
}

// AddRound is Store.AddRound. Writing the first round past the current
// range seals it: the range is closed, reopened read-only, its key filter
// and checksum are written, and the catalog records it. Reads continue
// meanwhile.
func (r *Ranges) AddRound(rnd uint64, changes []Change, hdr []byte, expired *uint64) error {
	return r.AddIndexedRound(rnd, changes, nil, hdr, expired)
}

// AddIndexedRound is Store.AddIndexedRound over the ranges.
func (r *Ranges) AddIndexedRound(rnd uint64, changes, index []Change, hdr []byte, expired *uint64) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return ErrClosed
	}
	last, ok := r.last()
	cur := r.cur
	r.mu.RUnlock()
	if ok && rnd <= last {
		return nil
	}
	if ok && rnd != last+1 {
		return fmt.Errorf("timetravel: round %d does not follow stored round %d", rnd, last)
	}
	if cur == nil {
		// the first round ever: its range starts at the aligned round below
		first := rnd - rnd%r.size
		r.mu.Lock()
		err := r.openCurrent(first, nil)
		if err == nil {
			r.catalog.CurrentFirst = &first
			err = writeCatalog(filepath.Join(r.dir, catalogFile), r.catalog)
		}
		cur = r.cur
		r.mu.Unlock()
		if err != nil {
			return err
		}
	} else if rnd > r.curFirst+r.size-1 {
		if err := r.seal(); err != nil {
			return err
		}
		cur = r.cur
	}
	return cur.AddIndexedRound(rnd, changes, index, hdr, expired)
}

// IndexGet returns the newest value of a lookup index key across the ranges.
func (r *Ranges) IndexGet(key []byte) ([]byte, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false, ErrClosed
	}
	if r.cur != nil {
		if v, ok, err := r.cur.IndexGet(key); err != nil || ok {
			return v, ok, err
		}
	}
	for i := len(r.sealed) - 1; i >= 0; i-- {
		if v, ok, err := r.sealed[i].store.IndexGet(key); err != nil || ok {
			return v, ok, err
		}
	}
	return nil, false, nil
}

// IndexScan is Store.IndexScan over every range, merged in key order. A key
// that several ranges hold is reported once, with the newest range's value:
// the current marker of a list entry.
func (r *Ranges) IndexScan(prefix, after []byte, desc bool, fn func(key, val []byte) bool) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	var stores []*Store
	for _, sr := range r.sealed {
		stores = append(stores, sr.store)
	}
	if r.cur != nil {
		stores = append(stores, r.cur)
	}
	its := make([]*indexIter, 0, len(stores))
	defer func() {
		for _, it := range its {
			it.close()
		}
	}()
	for _, s := range stores {
		it, err := s.indexIter(prefix, after, desc)
		if err != nil {
			return err
		}
		its = append(its, it)
	}
	for {
		// the next key in order; among equal keys, the newest store's value
		var key, val []byte
		for _, it := range its {
			if it.err != nil {
				return it.err
			}
			if it.key == nil {
				continue
			}
			c := bytes.Compare(it.key, key)
			if key == nil || c == 0 || (c < 0) != desc {
				key, val = it.key, it.val
			}
		}
		if key == nil {
			return nil
		}
		if !fn(key, val) {
			return nil
		}
		for _, it := range its {
			if it.key != nil && bytes.Equal(it.key, key) {
				it.next()
			}
		}
	}
}

// seal closes the current range for writing and opens the next. The caller
// holds writeMu, so the current range's first and last rounds are fixed.
func (r *Ranges) seal() error {
	first := r.curFirst
	lastRound := first + r.size - 1
	entry := catalogEntry{First: first, Last: lastRound, Location: rangeDirName(first)}
	path := r.resolve(entry.Location)

	// Swap the writable store for a read-only one and open the next range.
	// Reads wait only for this part.
	r.mu.Lock()
	old := r.cur
	dedup := old.dedup
	if err := old.Sync(); err != nil {
		r.mu.Unlock()
		return err
	}
	// Everything into a few sstables at the bottom level: a sealed range is
	// never compacted again, and a read on slow storage should open as few
	// files as possible. The flush empties the memtable, so the logs are
	// redundant afterwards and are removed: Pebble keeps them, preallocated,
	// for reuse, which a read-only store never does.
	if err := old.db.Flush(); err != nil {
		r.mu.Unlock()
		return err
	}
	if err := old.db.Compact(context.Background(), []byte{0}, []byte{0xff}, true); err != nil {
		r.mu.Unlock()
		return err
	}
	if err := old.Close(); err != nil {
		r.mu.Unlock()
		return err
	}
	if err := removeLogs(path); err != nil {
		r.mu.Unlock()
		return err
	}
	o := r.opts
	o.ReadOnly = true
	ro, err := Open(path, o)
	if err != nil {
		r.mu.Unlock()
		return fmt.Errorf("timetravel: reopening sealed range %d..%d: %w", first, lastRound, err)
	}
	if last, ok := ro.Last(); !ok || last != lastRound {
		ro.Close()
		r.mu.Unlock()
		return fmt.Errorf("timetravel: range %d..%d ends at round %d before sealing", first, lastRound, last)
	}
	ro.before = func(obj []byte) ([]byte, bool, error) { return r.getBelow(obj, first) }
	sr := &sealedRange{entry: entry, store: ro}
	r.sealed = append(r.sealed, sr)
	if err = r.openCurrent(lastRound+1, dedup); err != nil {
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()

	// The slow part, with reads going on: the filter and the checksum.
	filter, err := buildKeyFilter(ro)
	if err != nil {
		return err
	}
	if err = filter.writeFile(r.filterPath(first)); err != nil {
		return err
	}
	sum, err := DirChecksum(path)
	if err != nil {
		return err
	}

	r.mu.Lock()
	sr.filter = filter
	sr.entry.Checksum, sr.entry.Keys = sum, filter.keys
	next := lastRound + 1
	r.catalog.Sealed = append(r.catalog.Sealed, sr.entry)
	r.catalog.CurrentFirst = &next
	err = writeCatalog(filepath.Join(r.dir, catalogFile), r.catalog)
	info := r.info(sr.entry)
	r.mu.Unlock()
	if err != nil {
		return err
	}
	if r.hooks.Sealed != nil {
		r.hooks.Sealed(info)
	}
	return nil
}

// rangeFor returns the store holding round rnd and the last round it
// covers; nil if no range covers rnd. The caller holds mu.
func (r *Ranges) rangeFor(rnd uint64) (*Store, uint64) {
	if r.cur != nil && rnd >= r.curFirst {
		return r.cur, r.curFirst + r.size - 1
	}
	i := sort.Search(len(r.sealed), func(i int) bool { return r.sealed[i].entry.Last >= rnd })
	if i < len(r.sealed) && r.sealed[i].entry.First <= rnd {
		return r.sealed[i].store, r.sealed[i].entry.Last
	}
	return nil, 0
}

// Get returns the value of obj at round rnd; ok is false if it did not exist.
func (r *Ranges) Get(obj []byte, rnd uint64) ([]byte, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false, ErrClosed
	}
	return r.get(obj, rnd)
}

// get reads obj at rnd from the range holding rnd, then older ones. The
// caller holds mu.
func (r *Ranges) get(obj []byte, rnd uint64) ([]byte, bool, error) {
	if r.cur != nil && rnd >= r.curFirst {
		v, ok, found, err := r.cur.Lookup(obj, rnd)
		if err != nil || found {
			return v, ok, err
		}
	}
	for i := len(r.sealed) - 1; i >= 0; i-- {
		sr := r.sealed[i]
		if sr.entry.First > rnd || !sr.filter.mayContain(obj) {
			continue
		}
		v, ok, found, err := sr.store.Lookup(obj, min(rnd, sr.entry.Last))
		if err != nil || found {
			return v, ok, err
		}
	}
	return nil, false, nil
}

// getBelow is the before hook of the range starting at first: the state of
// obj just before it. The caller holds mu.
func (r *Ranges) getBelow(obj []byte, first uint64) ([]byte, bool, error) {
	if first == 0 {
		return nil, false, nil
	}
	return r.get(obj, first-1)
}

// Header returns the encoded block header of round rnd.
func (r *Ranges) Header(rnd uint64) ([]byte, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false, ErrClosed
	}
	s, _ := r.rangeFor(rnd)
	if s == nil {
		return nil, false, nil
	}
	return s.Header(rnd)
}

// Digest returns the ChangesDigest of round rnd.
func (r *Ranges) Digest(rnd uint64) ([]byte, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false, ErrClosed
	}
	s, _ := r.rangeFor(rnd)
	if s == nil {
		return nil, false, nil
	}
	return s.Digest(rnd)
}

// ExpiredStake returns the expired online stake stored with round rnd.
func (r *Ranges) ExpiredStake(rnd uint64) (uint64, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return 0, false, ErrClosed
	}
	s, _ := r.rangeFor(rnd)
	if s == nil {
		return 0, false, nil
	}
	return s.ExpiredStake(rnd)
}

// storesThrough returns the stores that may hold records at or before rnd,
// oldest first, with the last round each covers. The caller holds mu.
func (r *Ranges) storesThrough(rnd uint64) ([]*Store, []uint64) {
	var stores []*Store
	var lasts []uint64
	for _, sr := range r.sealed {
		if sr.entry.First > rnd {
			break
		}
		stores = append(stores, sr.store)
		lasts = append(lasts, sr.entry.Last)
	}
	if r.cur != nil && rnd >= r.curFirst {
		stores = append(stores, r.cur)
		lasts = append(lasts, r.curFirst+r.size-1)
	}
	return stores, lasts
}

// Scan is Store.Scan over every range: the objects of all ranges up to rnd
// are merged in key order, and each is read at rnd from the newest range
// that has a record of it.
func (r *Ranges) Scan(prefix, after []byte, rnd uint64, fn func(obj, val []byte) bool) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	stores, lasts := r.storesThrough(rnd)
	m, err := newMergedObjects(stores, prefix, after)
	if err != nil {
		return err
	}
	defer m.close()
	for m.obj != nil {
		var val []byte
		var found bool
		// newest source first
		for i := len(m.sources) - 1; i >= 0 && !found; i-- {
			src := m.sources[i]
			var ok bool
			val, ok, found, err = stores[src].Lookup(m.obj, min(rnd, lasts[src]))
			if err != nil {
				return err
			}
			if found && !ok {
				found = false // deleted: it does not exist at rnd
				break
			}
		}
		if found && !fn(m.obj, val) {
			return nil
		}
		m.next()
	}
	return m.err
}

// Objects is Store.Objects over every range.
func (r *Ranges) Objects(prefix []byte, fn func(obj []byte) bool) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	var stores []*Store
	for _, sr := range r.sealed {
		stores = append(stores, sr.store)
	}
	if r.cur != nil {
		stores = append(stores, r.cur)
	}
	m, err := newMergedObjects(stores, prefix, nil)
	if err != nil {
		return err
	}
	defer m.close()
	for m.obj != nil {
		if !fn(m.obj) {
			return nil
		}
		m.next()
	}
	return m.err
}

// Versions is Store.Versions over the ranges that intersect [lo, hi]. Each
// range compares its first record with the object's state in the ranges
// before it, so a value that continues across a range boundary is one
// version, and a deletion at a range's start is one.
func (r *Ranges) Versions(obj []byte, lo, hi uint64, desc bool, fn func(rnd uint64, val []byte, ok bool) bool) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return ErrClosed
	}
	if lo > hi {
		return nil
	}
	type part struct {
		s      *Store
		lo, hi uint64
	}
	var parts []part
	for _, sr := range r.sealed {
		if sr.entry.Last < lo || sr.entry.First > hi || !sr.filter.mayContain(obj) {
			continue
		}
		parts = append(parts, part{sr.store, max(lo, sr.entry.First), min(hi, sr.entry.Last)})
	}
	if r.cur != nil && hi >= r.curFirst {
		parts = append(parts, part{r.cur, max(lo, r.curFirst), hi})
	}
	stopped := false
	wrapped := func(rnd uint64, val []byte, ok bool) bool {
		if !fn(rnd, val, ok) {
			stopped = true
		}
		return !stopped
	}
	if desc {
		for i := len(parts) - 1; i >= 0 && !stopped; i-- {
			if err := parts[i].s.Versions(obj, parts[i].lo, parts[i].hi, true, wrapped); err != nil {
				return err
			}
		}
		return nil
	}
	for i := 0; i < len(parts) && !stopped; i++ {
		if err := parts[i].s.Versions(obj, parts[i].lo, parts[i].hi, false, wrapped); err != nil {
			return err
		}
	}
	return nil
}

// mergedObjects walks the distinct objects of several stores in key order.
type mergedObjects struct {
	its     []*distinctIter
	obj     []byte
	sources []int // the stores whose iterators are at obj, oldest first
	err     error
}

func newMergedObjects(stores []*Store, prefix, after []byte) (*mergedObjects, error) {
	m := &mergedObjects{its: make([]*distinctIter, len(stores))}
	for i, s := range stores {
		it, err := s.distinctObjects(prefix, after)
		if err != nil {
			m.close()
			return nil, err
		}
		m.its[i] = it
	}
	m.load()
	return m, nil
}

func (m *mergedObjects) load() {
	m.obj, m.sources = nil, m.sources[:0]
	for i, it := range m.its {
		if it == nil {
			continue
		}
		if it.err != nil {
			m.err = it.err
			m.obj = nil
			return
		}
		if it.obj == nil {
			continue
		}
		switch c := bytes.Compare(it.obj, m.obj); {
		case m.obj == nil || c < 0:
			m.obj, m.sources = it.obj, append(m.sources[:0], i)
		case c == 0:
			m.sources = append(m.sources, i)
		}
	}
}

func (m *mergedObjects) next() {
	for _, i := range m.sources {
		m.its[i].next()
	}
	m.load()
}

func (m *mergedObjects) close() {
	for _, it := range m.its {
		if it != nil {
			it.close()
		}
	}
}

// Move copies the sealed range starting at first to directory dest, checks
// the copy's checksum against the catalog, opens it, and only then serves
// the range from dest and records the new location. The old directory is
// left in place unless removeOld is set. dest must not exist, or must be
// empty; a copy left by an interrupted move is removed first.
func (r *Ranges) Move(first uint64, dest string, removeOld bool) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return ErrClosed
	}
	var sr *sealedRange
	for _, s := range r.sealed {
		if s.entry.First == first {
			sr = s
		}
	}
	if sr == nil {
		r.mu.RUnlock()
		return fmt.Errorf("timetravel: no sealed range starts at round %d", first)
	}
	entry := sr.entry
	r.mu.RUnlock()
	if entry.Checksum == "" {
		return fmt.Errorf("timetravel: range %d..%d has no checksum yet", entry.First, entry.Last)
	}
	src := r.resolve(entry.Location)
	if !filepath.IsAbs(dest) {
		dest = filepath.Join(r.dir, dest)
	}
	if same, err := sameDir(src, dest); err != nil {
		return err
	} else if same {
		return fmt.Errorf("timetravel: range %d..%d is already at %s", entry.First, entry.Last, dest)
	}

	// A copy of a sealed range is a plain file copy: nothing writes to it.
	if err := clearDir(dest); err != nil {
		return err
	}
	if err := copyDir(src, dest); err != nil {
		return fmt.Errorf("timetravel: copying range %d..%d to %s: %w", entry.First, entry.Last, dest, err)
	}
	sum, err := DirChecksum(dest)
	if err != nil {
		return err
	}
	if sum != entry.Checksum {
		os.RemoveAll(dest)
		return fmt.Errorf("timetravel: the copy of range %d..%d at %s has checksum %s, the catalog says %s", entry.First, entry.Last, dest, sum, entry.Checksum)
	}
	newEntry := entry
	newEntry.Location = dest
	if rel, err := filepath.Rel(r.dir, dest); err == nil && !strings.HasPrefix(rel, "..") {
		newEntry.Location = rel
	}
	moved, err := r.openSealed(newEntry)
	if err != nil {
		return err
	}

	r.mu.Lock()
	old := sr.store
	sr.store, sr.entry = moved.store, newEntry
	if moved.filter != nil {
		sr.filter = moved.filter
	}
	for i := range r.catalog.Sealed {
		if r.catalog.Sealed[i].First == first {
			r.catalog.Sealed[i] = newEntry
		}
	}
	err = writeCatalog(filepath.Join(r.dir, catalogFile), r.catalog)
	r.mu.Unlock()
	old.Close()
	if err != nil {
		return err
	}
	if removeOld {
		return os.RemoveAll(src)
	}
	return nil
}

// Verify recomputes the checksum of the sealed range starting at first at
// its current location and compares it with the catalog.
func (r *Ranges) Verify(first uint64) error {
	r.mu.RLock()
	var entry *catalogEntry
	for _, sr := range r.sealed {
		if sr.entry.First == first {
			e := sr.entry
			entry = &e
		}
	}
	r.mu.RUnlock()
	if entry == nil {
		return fmt.Errorf("timetravel: no sealed range starts at round %d", first)
	}
	sum, err := DirChecksum(r.resolve(entry.Location))
	if err != nil {
		return err
	}
	if sum != entry.Checksum {
		return fmt.Errorf("timetravel: range %d..%d at %s has checksum %s, the catalog says %s", entry.First, entry.Last, r.resolve(entry.Location), sum, entry.Checksum)
	}
	return nil
}

// DirChecksum hashes the regular files of a range directory: each file's
// name, size and contents, in name order. Pebble's lock file and temporary
// files are left out. A sealed range is never written, so the sum is stable
// wherever the directory is copied.
func DirChecksum(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	for _, e := range entries {
		if !e.Type().IsRegular() || skipInChecksum(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return "", err
		}
		h.Write([]byte(e.Name()))
		h.Write([]byte{0})
		h.Write(binary.LittleEndian.AppendUint64(nil, uint64(info.Size())))
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			return "", err
		}
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil {
			return "", err
		}
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

func skipInChecksum(name string) bool {
	return name == "LOCK" || strings.HasSuffix(name, ".tmp")
}

// removeLogs deletes a closed store's write-ahead logs. Every record is in
// an sstable after a flush, and Pebble replays only logs newer than the
// manifest's, of which a flushed store has none with content.
func removeLogs(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".log") {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func copyDir(src, dest string) error {
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.Type().IsRegular() || skipInChecksum(e.Name()) {
			continue
		}
		if err := copyFile(filepath.Join(src, e.Name()), filepath.Join(dest, e.Name())); err != nil {
			return err
		}
	}
	d, err := os.Open(dest)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func copyFile(src, dest string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err = io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err = out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// clearDir removes the contents of dir if it exists. It refuses a directory
// that holds a catalog, so a move cannot be pointed at a ranges directory.
func clearDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() == catalogFile || e.IsDir() {
			return fmt.Errorf("timetravel: %s is not an empty directory or a range copy", dir)
		}
	}
	for _, e := range entries {
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func sameDir(a, b string) (bool, error) {
	ai, err := os.Stat(a)
	if err != nil {
		return false, err
	}
	bi, err := os.Stat(b)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(ai, bi), nil
}

func readCatalog(path string) (catalog, error) {
	var c catalog
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if err = json.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("timetravel: reading %s: %w", path, err)
	}
	if c.RangeRounds == 0 || c.CheckpointInterval == 0 {
		return c, fmt.Errorf("timetravel: %s has no range size or checkpoint interval", path)
	}
	return c, nil
}

// writeCatalog writes the catalog under a temporary name, syncs it, and
// renames it into place.
func writeCatalog(path string, c catalog) error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

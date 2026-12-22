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
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// ErrExists is returned by Store.Create when the object already exists.
var ErrExists = errors.New("blockarchive: object already exists")

// Store is the storage backend of an Archive. Objects are immutable: they are
// created whole and never modified, so a Store needs no locking and may be
// shared by any number of readers and writers on different hosts.
//
// Object names are slash-separated relative paths.
type Store interface {
	// Create stores data under name. It must be atomic, so that a reader
	// never observes a partial object, and must return ErrExists without
	// changing the stored object if name is already present.
	Create(name string, data []byte) error
	// ReadAt fills p with the bytes of the object starting at off. It
	// returns an error wrapping fs.ErrNotExist if the object is missing and
	// io.ErrUnexpectedEOF if the object is too short.
	ReadAt(name string, p []byte, off int64) error
	// Size returns the length of the object, or an error wrapping
	// fs.ErrNotExist if it is missing.
	Size(name string) (int64, error)
	// List returns the names of all objects whose name starts with prefix,
	// in lexical order.
	List(prefix string) ([]string, error)
}

// tmpPrefix marks the files fsStore.Create writes before linking them into
// place. A crash can leave such files behind; List skips them.
const tmpPrefix = ".tmp-"

type fsStore struct {
	root string
}

// NewFSStore returns a Store that keeps each object as a file under root. It
// is safe on network filesystems such as NFS: objects become visible through
// link(2), which is atomic there and fails if the target exists.
func NewFSStore(root string) Store {
	return &fsStore{root: root}
}

func (s *fsStore) path(name string) string {
	return filepath.Join(s.root, filepath.FromSlash(name))
}

func (s *fsStore) Create(name string, data []byte) (err error) {
	final := s.path(name)
	dir := filepath.Dir(final)
	if err = os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, tmpPrefix+"*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		// CreateTemp uses mode 0600, which would hide the object from
		// other users sharing the archive.
		err = f.Chmod(0644)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err = os.Link(tmp, final); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return ErrExists
		}
		return err
	}
	// Persist the new directory entry.
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

func (s *fsStore) ReadAt(name string, p []byte, off int64) error {
	f, err := os.Open(s.path(name))
	if err != nil {
		return err
	}
	defer f.Close()
	n, err := f.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (s *fsStore) Size(name string) (int64, error) {
	fi, err := os.Stat(s.path(name))
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

func (s *fsStore) List(prefix string) ([]string, error) {
	// Every match lives under the directory part of the prefix.
	start := filepath.Join(s.root, filepath.FromSlash(path.Dir(prefix+"x")))
	var names []string
	err := filepath.WalkDir(start, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), tmpPrefix) {
			return nil
		}
		rel, err := filepath.Rel(s.root, p)
		if err != nil {
			return err
		}
		name := filepath.ToSlash(rel)
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	return names, nil
}

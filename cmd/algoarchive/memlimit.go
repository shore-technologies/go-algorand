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

package main

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
)

// cgroupMemoryLimit returns the lowest memory limit of the control group
// named by the contents of /proc/self/cgroup and of its ancestors under
// root, or 0 if there is none. Only the unified hierarchy is read.
func cgroupMemoryLimit(root, procCgroup string) int64 {
	var limit int64
	for _, line := range strings.Split(procCgroup, "\n") {
		group, ok := strings.CutPrefix(line, "0::")
		if !ok {
			continue
		}
		for dir := filepath.Join(root, group); strings.HasPrefix(dir, root); dir = filepath.Dir(dir) {
			data, err := os.ReadFile(filepath.Join(dir, "memory.max"))
			if err == nil {
				n, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
				if err == nil && n > 0 && (limit == 0 || n < limit) {
					limit = n
				}
			}
			if dir == root {
				break
			}
		}
	}
	return limit
}

// limitMemoryToCgroup makes the garbage collector keep the heap below three
// quarters of the control group's memory limit. Decoding blocks leaves much
// garbage, and without a limit the collector lets the heap grow to several
// times what is in use, past the limit of a container or a systemd unit.
// GOMEMLIMIT, if set, is left as it is.
func limitMemoryToCgroup() {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return
	}
	if limit := cgroupMemoryLimit("/sys/fs/cgroup", string(data)); limit > 0 {
		debug.SetMemoryLimit(limit / 4 * 3)
	}
}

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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/test/partitiontest"
)

func TestCgroupMemoryLimit(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	root := t.TempDir()
	unit := filepath.Join(root, "user.slice", "fetch.service")
	require.NoError(t, os.MkdirAll(unit, 0755))
	write := func(dir, value string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.max"), []byte(value+"\n"), 0644))
	}

	// No limit anywhere.
	write(unit, "max")
	require.Zero(t, cgroupMemoryLimit(root, "0::/user.slice/fetch.service\n"))

	// The group's own limit.
	write(unit, "4294967296")
	require.EqualValues(t, 4<<30, cgroupMemoryLimit(root, "0::/user.slice/fetch.service\n"))

	// A lower limit on an ancestor wins.
	write(filepath.Join(root, "user.slice"), "1073741824")
	require.EqualValues(t, 1<<30, cgroupMemoryLimit(root, "0::/user.slice/fetch.service\n"))

	// A container sees its own group as the root.
	write(root, "2147483648")
	require.EqualValues(t, 2<<30, cgroupMemoryLimit(root, "0::/\n"))

	// Hierarchies other than the unified one are not read.
	require.Zero(t, cgroupMemoryLimit(root, "5:memory:/user.slice/fetch.service\n"))
}

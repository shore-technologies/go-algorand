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

// ttrange lists, verifies and moves the sealed ranges of a time travel
// history split by TimeTravelRangeRounds. The algod or algotimetravel using
// the history must be stopped: the current range is locked while it runs.
//
//	ttrange -d <data dir> list
//	ttrange -d <data dir> verify [first round...]
//	ttrange -d <data dir> move <first round> <destination dir> [-remove-old]
//
// move copies the range, checks the copy's checksum against the catalog,
// opens it, and only then records the new location. The old copy stays
// unless -remove-old is given.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/algorand/go-algorand/config"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/timetravel"
	"github.com/algorand/go-algorand/logging"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "ttrange:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("ttrange", flag.ContinueOnError)
	dataDir := fs.String("d", "", "algod data directory of the history")
	removeOld := fs.Bool("remove-old", false, "move: delete the old copy once the new one is catalogued")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dataDir == "" || fs.NArg() == 0 {
		return errors.New("usage: ttrange -d <data dir> list | verify [first...] | move <first> <dest> [-remove-old]")
	}
	// flags may follow the subcommand too
	rest := fs.Args()
	if err := fs.Parse(rest[1:]); err != nil {
		return err
	}
	cmd, cmdArgs := rest[0], fs.Args()

	ranges, err := openRanges(*dataDir)
	if err != nil {
		return err
	}
	defer ranges.Close()

	switch cmd {
	case "list":
		return list(ranges)
	case "verify":
		return verify(ranges, cmdArgs)
	case "move":
		if len(cmdArgs) != 2 {
			return errors.New("usage: ttrange -d <data dir> move <first round> <destination dir> [-remove-old]")
		}
		first, err := strconv.ParseUint(cmdArgs[0], 10, 64)
		if err != nil {
			return fmt.Errorf("first round: %w", err)
		}
		dest, err := filepath.Abs(cmdArgs[1])
		if err != nil {
			return err
		}
		if err = ranges.Move(first, dest, *removeOld); err != nil {
			return err
		}
		fmt.Printf("range %d now served from %s\n", first, dest)
		return nil
	default:
		return fmt.Errorf("unknown command %q", cmd)
	}
}

func openRanges(dataDir string) (*timetravel.Ranges, error) {
	genesis, err := bookkeeping.LoadGenesisFromFile(filepath.Join(dataDir, config.GenesisJSONFile))
	if err != nil {
		return nil, err
	}
	cfg, err := config.LoadConfigFromDisk(dataDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if cfg.TimeTravelRangeRounds == 0 {
		return nil, errors.New("TimeTravelRangeRounds is 0 in config.json: this history is a single store, not ranges")
	}
	dirs, err := cfg.EnsureAndResolveGenesisDirs(dataDir, genesis.ID(), logging.Base())
	if err != nil {
		return nil, err
	}
	// where the ledger opens it (ledger/timetravel.go)
	path := filepath.Join(dirs.TimeTravelGenesisDir, config.LedgerFilenamePrefix) + ".timetravel.ranges"
	if _, err = os.Stat(filepath.Join(path, "catalog.json")); err != nil {
		return nil, fmt.Errorf("no time travel ranges: %w", err)
	}
	r, err := timetravel.OpenRanges(path, 0, timetravel.Options{CheckpointInterval: cfg.TimeTravelCheckpointInterval})
	if err != nil {
		return nil, fmt.Errorf("%w (is the node running on %s?)", err, dataDir)
	}
	return r, nil
}

func list(ranges *timetravel.Ranges) error {
	last, ok := ranges.Last()
	if !ok {
		fmt.Println("no rounds stored")
		return nil
	}
	fmt.Printf("%d rounds per range; stored through round %d\n", ranges.RangeRounds(), last)
	for _, info := range ranges.Sealed() {
		fmt.Printf("%12d..%-12d %12d keys  %s  %s\n", info.First, info.Last, info.Keys, info.Checksum, info.Location)
	}
	return nil
}

func verify(ranges *timetravel.Ranges, args []string) error {
	var firsts []uint64
	if len(args) == 0 {
		for _, info := range ranges.Sealed() {
			firsts = append(firsts, info.First)
		}
	}
	for _, a := range args {
		first, err := strconv.ParseUint(a, 10, 64)
		if err != nil {
			return fmt.Errorf("first round %q: %w", a, err)
		}
		firsts = append(firsts, first)
	}
	var failed int
	for _, first := range firsts {
		if err := ranges.Verify(first); err != nil {
			failed++
			fmt.Printf("range %d: %v\n", first, err)
			continue
		}
		fmt.Printf("range %d: ok\n", first)
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d ranges failed", failed, len(firsts))
	}
	return nil
}

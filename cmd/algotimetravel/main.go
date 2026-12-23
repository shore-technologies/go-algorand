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

// algotimetravel serves read-only algod and time-travel APIs from a ledger
// that it follows by validating blocks from a trusted algod endpoint.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gofrs/flock"

	"github.com/algorand/go-algorand/config"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/daemon/algod/api/server/lib"
	"github.com/algorand/go-algorand/data"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger"
	"github.com/algorand/go-algorand/logging"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/util/execpool"
	"github.com/algorand/go-algorand/util/tokens"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "algotimetravel: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("algotimetravel", flag.ContinueOnError)
	dataDir := flags.String("d", "", "Algod data directory with EnableTimeTravel history")
	archiveDir := flags.String("archive", "", "read-only block archive directory for this network")
	upstreamURL := flags.String("upstream", "", "trusted algod base URL")
	upstreamTokenFile := flags.String("upstream-token-file", "", "file containing the trusted algod API token")
	apiTokenFile := flags.String("api-token-file", "", "file containing this service's API token")
	listen := flags.String("listen", "", "HTTP listen address")
	pollInterval := flags.Duration("poll-interval", time.Second, "interval between trusted algod status checks")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *dataDir == "" || *archiveDir == "" || *upstreamURL == "" || *upstreamTokenFile == "" || *apiTokenFile == "" || *listen == "" {
		return errors.New("-d, -archive, -upstream, -upstream-token-file, -api-token-file, and -listen are required")
	}
	if *pollInterval <= 0 {
		return errors.New("poll interval must be positive")
	}

	absoluteDataDir, err := filepath.Abs(*dataDir)
	if err != nil {
		return fmt.Errorf("resolving data directory: %w", err)
	}
	genesisText, err := os.ReadFile(filepath.Join(absoluteDataDir, config.GenesisJSONFile))
	if err != nil {
		return fmt.Errorf("loading genesis: %w", err)
	}
	var genesis bookkeeping.Genesis
	if err = protocol.DecodeJSON(genesisText, &genesis); err != nil {
		return fmt.Errorf("loading genesis: %w", err)
	}
	// Served as-is by GET /genesis.
	lib.GenesisJSONText = string(genesisText)
	cfg, err := config.LoadConfigFromDisk(absoluteDataDir)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}
	if !cfg.EnableTimeTravel {
		return errors.New("data directory config.json must set EnableTimeTravel")
	}
	if cfg.Archival {
		return errors.New("data directory config.json must not set Archival")
	}
	cfg.BlockArchiveDir = *archiveDir
	config.DataDirectory = absoluteDataDir

	lock := flock.New(filepath.Join(absoluteDataDir, "algod.lock"))
	locked, err := lock.TryLock()
	if err != nil {
		return fmt.Errorf("locking data directory: %w", err)
	}
	if !locked {
		return errors.New("failed to lock algod.lock; another process may be using this data directory")
	}
	defer lock.Unlock()

	upstreamToken, err := readToken(*upstreamTokenFile)
	if err != nil {
		return fmt.Errorf("reading upstream token: %w", err)
	}
	apiToken, err := readToken(*apiTokenFile)
	if err != nil {
		return fmt.Errorf("reading API token: %w", err)
	}
	if err = tokens.ValidateAPIToken(apiToken); err != nil {
		return fmt.Errorf("invalid API token file: %w", err)
	}
	node, err := newTrustedNode(*upstreamURL, upstreamToken)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	genesisID, genesisHash, err := node.genesis(ctx)
	if err != nil {
		return fmt.Errorf("checking trusted algod: %w", err)
	}
	if genesisID != genesis.ID() || genesisHash != genesis.Hash() {
		return fmt.Errorf("trusted algod belongs to a different network (genesis %s)", genesisID)
	}
	// New rounds come from the archive while it has them, then from the
	// node: the node prunes what the archive holds, so a service whose
	// import ended before the archive's latest segment reads that segment
	// from the archive.
	archive, err := openArchiveSource(*archiveDir, genesis.ID(), crypto.Digest(genesis.Hash()))
	if err != nil {
		return err
	}
	source := &chainedSource{sources: []blockSource{archive, node}}

	log := logging.Base()
	balances, err := genesis.Balances()
	if err != nil {
		return fmt.Errorf("loading genesis balances: %w", err)
	}
	dirs, err := cfg.EnsureAndResolveGenesisDirs(absoluteDataDir, genesis.ID(), log)
	if err != nil {
		return fmt.Errorf("resolving ledger directories: %w", err)
	}
	dataLedger, err := data.LoadLedger(log, ledger.DirsAndPrefix{
		DBFilePrefix:        config.LedgerFilenamePrefix,
		ResolvedGenesisDirs: dirs,
	}, false, genesis.Proto, balances, genesis.ID(), genesis.Hash(), cfg)
	if err != nil {
		return fmt.Errorf("opening time travel ledger: %w", err)
	}
	defer dataLedger.Close()
	workerPool := execpool.MakePool("algotimetravel")
	defer workerPool.Shutdown()
	verificationPool := execpool.MakeBacklog(workerPool, 128, execpool.LowPriority, "algotimetravel")

	var ready atomic.Bool
	nodeAPI := &apiNode{
		ledger:      dataLedger,
		config:      cfg,
		genesisID:   genesis.ID(),
		genesisHash: crypto.Digest(genesis.Hash()),
		ready:       ready.Load,
	}
	shutdown := make(chan struct{})
	api := newAPI(apiToken, nodeAPI, shutdown, ready.Load)
	follower := &blockFollower{ledger: dataLedger.Ledger, source: source, verification: verificationPool, log: log}
	go func() {
		if followErr := follower.run(ctx, *pollInterval, ready.Store); followErr != nil {
			log.Errorf("trusted block follower stopped: %v", followErr)
			cancel()
		}
	}()
	go func() {
		<-ctx.Done()
		close(shutdown)
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		if shutdownErr := api.Shutdown(shutdownCtx); shutdownErr != nil {
			log.Warnf("HTTP shutdown: %v", shutdownErr)
		}
	}()
	api.Server.Addr = *listen
	api.Server.ReadHeaderTimeout = 10 * time.Second
	api.Server.IdleTimeout = 90 * time.Second
	api.Server.MaxHeaderBytes = 4096
	if err = api.StartServer(api.Server); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func readToken(path string) (string, error) {
	if path == "" {
		return "", errors.New("token file path is required")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.New("token file is empty")
	}
	return token, nil
}

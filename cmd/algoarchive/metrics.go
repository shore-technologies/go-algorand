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
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
)

const archiveMetricsInterval = 15 * time.Second

type archiveMetricsSnapshot struct {
	nodeRound basics.Round
	nextRound basics.Round
	lagRounds uint64
	checkedAt int64
	checkOK   bool
}

type archiveMetrics struct {
	network  string
	mu       sync.RWMutex
	snapshot archiveMetricsSnapshot
}

func newArchiveMetrics(network string) *archiveMetrics {
	return &archiveMetrics{
		network: network,
		snapshot: archiveMetricsSnapshot{
			checkedAt: time.Now().Unix(),
		},
	}
}

func (m *archiveMetrics) refresh(ctx context.Context, archive *blockarchive.Archive, node *trustedNode) {
	m.mu.Lock()
	m.snapshot.checkedAt = time.Now().Unix()
	m.snapshot.checkOK = false
	m.mu.Unlock()

	nodeRound, err := node.latestRound(ctx)
	if err != nil {
		log.Printf("archive lag check for %s: %v", m.network, err)
		return
	}
	nextRound, err := archive.NextRound()
	if err != nil {
		log.Printf("archive lag check for %s: reading archive tip: %v", m.network, err)
		return
	}
	var lag uint64
	if nodeRound >= nextRound {
		lag = uint64(nodeRound-nextRound) + 1
	}
	m.mu.Lock()
	m.snapshot.nodeRound = nodeRound
	m.snapshot.nextRound = nextRound
	m.snapshot.lagRounds = lag
	m.snapshot.checkOK = true
	m.mu.Unlock()
}

func (m *archiveMetrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	m.mu.RLock()
	snapshot := m.snapshot
	m.mu.RUnlock()
	network := strconv.Quote(m.network)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(w, `# HELP terrarium_chain_archive_node_round Latest round reported by the trusted algod.
# TYPE terrarium_chain_archive_node_round gauge
terrarium_chain_archive_node_round{network=%s} %d
# HELP terrarium_chain_archive_writer_next_round First round not held by the block archive.
# TYPE terrarium_chain_archive_writer_next_round gauge
terrarium_chain_archive_writer_next_round{network=%s} %d
# HELP terrarium_chain_archive_writer_lag_rounds Rounds at the algod tip not yet present in complete archive segments.
# TYPE terrarium_chain_archive_writer_lag_rounds gauge
terrarium_chain_archive_writer_lag_rounds{network=%s} %d
# HELP terrarium_chain_archive_writer_check_success Whether both the trusted algod and archive tip were read successfully.
# TYPE terrarium_chain_archive_writer_check_success gauge
terrarium_chain_archive_writer_check_success{network=%s} %d
# HELP terrarium_chain_archive_writer_check_timestamp_seconds Unix timestamp of the last archive lag check attempt.
# TYPE terrarium_chain_archive_writer_check_timestamp_seconds gauge
terrarium_chain_archive_writer_check_timestamp_seconds{network=%s} %d
`, network, snapshot.nodeRound, network, snapshot.nextRound, network, snapshot.lagRounds, network, boolGauge(snapshot.checkOK), network, snapshot.checkedAt)
}

func boolGauge(value bool) int {
	if value {
		return 1
	}
	return 0
}

func serveArchiveMetrics(ctx context.Context, listen string, archive *blockarchive.Archive, node *trustedNode, network string) error {
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	metrics := newArchiveMetrics(network)
	server := &http.Server{Addr: listen, Handler: metrics, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		ticker := time.NewTicker(archiveMetricsInterval)
		defer ticker.Stop()
		for {
			metrics.refresh(ctx, archive, node)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

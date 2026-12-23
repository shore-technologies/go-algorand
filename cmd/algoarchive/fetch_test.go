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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
	"github.com/algorand/go-algorand/test/partitiontest"
)

// servePeer starts a block service for chain and returns its address and a
// counter of the blocks it served. If busyEvery is not zero, every
// busyEvery-th request is refused with a request to retry after a second.
func servePeer(t *testing.T, chain []testEntry, busyEvery int64) (string, *atomic.Int64) {
	var requests, served atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc(rpcs.BlockServiceBlockPath, func(w http.ResponseWriter, r *http.Request) {
		rnd, err := strconv.ParseUint(r.PathValue("round"), 36, 64)
		if err != nil || r.PathValue("genesisID") != "testnet" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if busyEvery != 0 && requests.Add(1)%busyEvery == 0 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if rnd >= uint64(len(chain)) {
			w.Header().Set(rpcs.BlockResponseLatestRoundHeader, fmt.Sprint(len(chain)-1))
			w.WriteHeader(http.StatusNotFound)
			return
		}
		served.Add(1)
		_, _ = w.Write(protocol.Encode(&rpcs.EncodedBlockCert{Block: chain[rnd].block, Certificate: chain[rnd].cert}))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), &served
}

func serveTrustedNode(t *testing.T, chain []testEntry, token string) string {
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/blocks/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Algo-API-Token") != token || r.URL.Query().Get("format") != "msgpack" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		round, err := strconv.ParseUint(strings.TrimPrefix(r.URL.Path, "/v2/blocks/"), 10, 64)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if round >= uint64(len(chain)) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(protocol.Encode(&rpcs.EncodedBlockCert{Block: chain[round].block, Certificate: chain[round].cert}))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// anchoredArchive returns an archive holding the first 20 rounds of chain,
// imported from a block database, and the archive's directory.
func anchoredArchive(t *testing.T, chain []testEntry) (*blockarchive.Archive, string) {
	dir := t.TempDir()
	store := blockarchive.NewFSStore(dir)
	stats, err := importDB(store, makeBlockDB(t, chain[:25]), "", testSegRounds, 0, nil)
	require.NoError(t, err)
	require.EqualValues(t, 20, stats.next)
	a, err := blockarchive.Open(store, blockarchive.Options{})
	require.NoError(t, err)
	return a, dir
}

func requireChain(t *testing.T, a *blockarchive.Archive, chain []testEntry, n int) {
	vstats, err := verifyArchive(a)
	require.NoError(t, err)
	require.Equal(t, n, vstats.blocks)
	for _, rnd := range []int{0, n / 2, n - 1} {
		data, err := a.Block(basics.Round(rnd))
		require.NoError(t, err)
		require.Equal(t, protocol.Encode(&chain[rnd].block), data, "round %d", rnd)
	}
}

func TestFetch(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 100, 0)
	a, dir := anchoredArchive(t, chain)

	// One peer has everything, one refuses every third request, and one
	// only has the first 30 rounds.
	full, fullServed := servePeer(t, chain, 0)
	busy, busyServed := servePeer(t, chain, 3)
	short, _ := servePeer(t, chain[:30], 0)

	latest, err := latestRound(context.Background(), "testnet", []string{"127.0.0.1:1", short, full})
	require.NoError(t, err)
	require.EqualValues(t, 29, latest)

	// Rounds 90-94 do not fill a segment and are not fetched.
	stats, err := fetch(context.Background(), a, dir, []string{short, busy, full}, 0, 95, 4, 2, 0, 1, nil)
	require.NoError(t, err)
	require.Equal(t, 7, stats.promoted)
	require.EqualValues(t, 90, stats.next)
	require.EqualValues(t, 70, stats.blocks)
	require.Positive(t, stats.errors)
	requireChain(t, a, chain, 90)
	require.Positive(t, fullServed.Load())
	require.Positive(t, busyServed.Load())

	// Nothing is left in staging, and a second run has nothing to do.
	entries, err := os.ReadDir(filepath.Join(dir, stagingDir))
	require.NoError(t, err)
	require.Empty(t, entries)
	stats, err = fetch(context.Background(), a, dir, []string{full}, 0, 95, 4, 2, 0, 1, nil)
	require.NoError(t, err)
	require.Equal(t, fetchStats{next: 90}, stats)

	_, err = fetch(context.Background(), a, dir, nil, 0, 95, 4, 2, 0, 1, nil)
	require.ErrorContains(t, err, "no peers")

	// The same host under two names counts once.
	port := full[strings.LastIndex(full, ":"):]
	require.Equal(t, []string{full, busy}, distinctPeers(context.Background(), []string{full, "localhost" + port, busy}))
}

// TestFetchRejectsFork checks that segments of another chain, which are
// consistent in themselves, do not reach the archive.
func TestFetchRejectsFork(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 100, 0)
	a, dir := anchoredArchive(t, chain)

	// The forked peer is listed first, so it is asked first.
	forked, forkedServed := servePeer(t, makeChain(t, 100, 1), 0)
	honest, _ := servePeer(t, chain, 0)

	stats, err := fetch(context.Background(), a, dir, []string{forked, honest}, 0, 100, 4, 2, 0, 1, nil)
	require.NoError(t, err)
	require.Positive(t, forkedServed.Load())
	require.Positive(t, stats.rejected)
	require.Equal(t, 8, stats.promoted)
	require.Equal(t, 8+stats.rejected, stats.fetched)
	require.EqualValues(t, 100, stats.next)
	requireChain(t, a, chain, 100)
}

func TestFetchRejectsSegmentThatDiffersFromTrustedNode(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 100, 0)
	fork := append([]testEntry(nil), chain[:21]...)
	forkBlock := bookkeeping.MakeBlock(fork[20].block.BlockHeader)
	forkBlock.TimeStamp++
	commit, err := forkBlock.PaysetCommit()
	require.NoError(t, err)
	forkBlock.TxnCommitments = commit
	forkCert := agreement.Certificate{Round: forkBlock.Round()}
	forkCert.Proposal.BlockDigest = forkBlock.Digest()
	fork = append(fork, testEntry{block: forkBlock, cert: forkCert})
	fork = extendChain(t, fork, len(chain))

	a, dir := anchoredArchive(t, chain)
	peer, _ := servePeer(t, fork, 0)
	trustedURL := serveTrustedNode(t, chain, "node-secret")
	trusted, err := newTrustedNode(trustedURL, "node-secret")
	require.NoError(t, err)

	stats, err := fetchWithTrustedNode(context.Background(), a, dir, []string{peer}, 0, 30, 1, 1, 0, 1, 0, 1, trusted, nil)
	require.ErrorIs(t, err, errTrustedHashMismatch)
	require.Positive(t, stats.rejected)
	require.Zero(t, stats.promoted)
	require.EqualValues(t, 20, stats.next)
	next, err := a.NextRound()
	require.NoError(t, err)
	require.EqualValues(t, 20, next)
	entries, err := os.ReadDir(filepath.Join(dir, stagingDir))
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestTrustedNodeBehindWaitsUntilCanceled(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	node, err := newTrustedNode(server.URL, "")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err = node.checkBlockHash(ctx, 10, bookkeeping.BlockHash{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestFetchShards runs the two halves of a split download one after the
// other, as two machines sharing the archive would.
func TestFetchShards(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 100, 0)
	a, dir := anchoredArchive(t, chain)
	peer, _ := servePeer(t, chain, 0)

	// Shard 0 fetches the segments starting at 20, 40, 60 and 80. Only the
	// first follows the archive; the others wait in staging.
	stats, err := fetch(context.Background(), a, dir, []string{peer}, 0, 100, 4, 4, 0, 2, nil)
	require.NoError(t, err)
	require.Equal(t, fetchStats{fetched: 4, promoted: 1, next: 30, blocks: 40}, stats)
	entries, err := os.ReadDir(filepath.Join(dir, stagingDir))
	require.NoError(t, err)
	require.Len(t, entries, 3)

	// A run told to start at round 70 fetches nothing below it.
	stats, err = fetch(context.Background(), a, dir, []string{peer}, 75, 100, 4, 4, 1, 2, nil)
	require.NoError(t, err)
	require.Equal(t, fetchStats{fetched: 2, next: 30, blocks: 20}, stats)

	// Shard 1 fetches the rest, which lets everything staged follow.
	stats, err = fetch(context.Background(), a, dir, []string{peer}, 0, 100, 4, 4, 1, 2, nil)
	require.NoError(t, err)
	require.Equal(t, fetchStats{fetched: 2, promoted: 7, next: 100, blocks: 20}, stats)
	requireChain(t, a, chain, 100)
}

func TestFetchCancellationStagesOutOfOrderSegment(t *testing.T) {
	partitiontest.PartitionTest(t)
	chain := makeChain(t, 100, 0)
	a, dir := anchoredArchive(t, chain)
	var started20, served30 atomic.Int64
	var once sync.Once
	segment30Served := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc(rpcs.BlockServiceBlockPath, func(w http.ResponseWriter, r *http.Request) {
		rnd, err := strconv.ParseUint(r.PathValue("round"), 36, 64)
		if err != nil || r.PathValue("genesisID") != "testnet" || rnd >= uint64(len(chain)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if rnd >= 20 && rnd < 30 {
			started20.Add(1)
			<-r.Context().Done()
			return
		}
		if rnd >= 30 && rnd < 40 && served30.Add(1) == 10 {
			once.Do(func() { close(segment30Served) })
		}
		_, _ = w.Write(protocol.Encode(&rpcs.EncodedBlockCert{Block: chain[rnd].block, Certificate: chain[rnd].cert}))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := fetchWithOptions(ctx, a, dir, []string{addr}, 0, 40, 2, 32, 0, 2048, 0, 1, nil)
		result <- err
	}()
	select {
	case <-segment30Served:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("rounds 30-39 were not served")
	}
	require.Eventually(t, func() bool { return started20.Load() == 10 }, time.Second, 5*time.Millisecond)
	// Let the client collect the completed segment while the earlier segment
	// remains blocked on the request context.
	time.Sleep(100 * time.Millisecond)
	cancel()
	require.NoError(t, <-result)
	entries, err := os.ReadDir(filepath.Join(dir, stagingDir))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, []string{"000000000030.seg"}, []string{entries[0].Name()})

	peer, _ := servePeer(t, chain, 0)
	stats, err := fetchWithOptions(context.Background(), a, dir, []string{peer}, 0, 40, 2, 4, 0, 2048, 0, 1, nil)
	require.NoError(t, err)
	require.Equal(t, 2, stats.promoted)
	require.EqualValues(t, 40, stats.next)
	requireChain(t, a, chain, 40)
	entries, err = os.ReadDir(filepath.Join(dir, stagingDir))
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestFetchRetriesInvalidBlockFromAnotherPeer(t *testing.T) {
	partitiontest.PartitionTest(t)
	chain := makeChain(t, 40, 0)
	a, dir := anchoredArchive(t, chain)
	var badRequests atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc(rpcs.BlockServiceBlockPath, func(w http.ResponseWriter, r *http.Request) {
		rnd, err := strconv.ParseUint(r.PathValue("round"), 36, 64)
		if err != nil || r.PathValue("genesisID") != "testnet" || rnd >= uint64(len(chain)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if rnd >= 20 && rnd < 30 {
			badRequests.Add(1)
			wrong := (rnd + 1) % uint64(len(chain))
			_, _ = w.Write(protocol.Encode(&rpcs.EncodedBlockCert{Block: chain[wrong].block, Certificate: chain[rnd].cert}))
			return
		}
		_, _ = w.Write(protocol.Encode(&rpcs.EncodedBlockCert{Block: chain[rnd].block, Certificate: chain[rnd].cert}))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	bad := strings.TrimPrefix(srv.URL, "http://")
	honest, _ := servePeer(t, chain, 0)
	stats, err := fetchWithOptions(context.Background(), a, dir, []string{bad, honest}, 0, 30, 1, 1, 0, 2048, 0, 1, nil)
	require.NoError(t, err)
	require.Positive(t, badRequests.Load())
	require.Positive(t, stats.errors)
	require.Equal(t, 1, stats.promoted)
	require.EqualValues(t, 30, stats.next)
	requireChain(t, a, chain, 30)
}

func TestPeerSetRequestRate(t *testing.T) {
	ps := newPeerSet([]string{"peer"}, 1, 20)
	var started [3]time.Time
	for i := range started {
		p, err := ps.acquire(context.Background(), "")
		require.NoError(t, err)
		started[i] = time.Now()
		ps.release(p, nil)
	}
	require.GreaterOrEqual(t, started[1].Sub(started[0]), 40*time.Millisecond)
	require.GreaterOrEqual(t, started[2].Sub(started[1]), 40*time.Millisecond)
}

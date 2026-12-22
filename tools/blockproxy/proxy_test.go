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

package blockproxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
	"github.com/algorand/go-algorand/test/partitiontest"
)

const testNetwork = "testnet-v1.0"

func encodedBlock(round uint64) []byte {
	var bc rpcs.EncodedBlockCert
	bc.Block.BlockHeader.Round = basics.Round(round)
	bc.Block.BlockHeader.GenesisID = testNetwork
	bc.Block.BlockHeader.TimeStamp = int64(1000 + round)
	bc.Certificate.Round = basics.Round(round)
	return protocol.Encode(&bc)
}

// testUpstream is a block service holding the rounds below length.
type testUpstream struct {
	length atomic.Uint64
	// busyEvery, if not zero, makes every busyEvery-th request be refused
	// with a request to retry after a second.
	busyEvery int64
	// notArchival makes the upstream report every block as missing.
	notArchival bool
	// offset is added to the round of the block served, so a non-zero
	// value serves the wrong block.
	offset uint64
	// limit is the number of requests the upstream expects at once.
	limit int64

	requests, served, active, overLimit atomic.Int64
}

func (u *testUpstream) start(t *testing.T) string {
	mux := http.NewServeMux()
	mux.HandleFunc(rpcs.BlockServiceBlockPath, func(w http.ResponseWriter, r *http.Request) {
		if n := u.active.Add(1); u.limit > 0 && n > u.limit {
			u.overLimit.Add(1)
		}
		defer u.active.Add(-1)
		round, err := strconv.ParseUint(r.PathValue("round"), 36, 64)
		if err != nil || r.PathValue("genesisID") != testNetwork {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if u.busyEvery != 0 && u.requests.Add(1)%u.busyEvery == 0 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if length := u.length.Load(); u.notArchival || round >= length {
			w.Header().Set(rpcs.BlockResponseLatestRoundHeader, strconv.FormatUint(length-1, 10))
			w.WriteHeader(http.StatusNotFound)
			return
		}
		// Hold the request for a moment so that requests overlap.
		time.Sleep(time.Millisecond)
		u.served.Add(1)
		w.Header().Set("Content-Type", rpcs.BlockResponseContentType)
		_, _ = w.Write(encodedBlock(round + u.offset))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

// startProxy serves a proxy over the upstreams and returns it with a client
// for it.
func startProxy(t *testing.T, perUpstream int, ups ...*testUpstream) (*Server, *Client) {
	var addrs []string
	for _, u := range ups {
		addrs = append(addrs, u.start(t))
	}
	srv := NewServer(NewFetcher(testNetwork, NewPool(addrs, perUpstream), perUpstream))
	srv.RoundTime = 20 * time.Millisecond
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	return srv, &Client{BaseURL: hs.URL}
}

func upstreamWith(length uint64) *testUpstream {
	u := &testUpstream{}
	u.length.Store(length)
	return u
}

// readAll reads a stream to its end, checking every block against the one
// the upstreams hold, and returns the number of blocks.
func readAll(t *testing.T, s *Stream, first uint64) uint64 {
	defer s.Close()
	want := first
	for {
		round, data, err := s.Next()
		if err == io.EOF {
			require.Equal(t, want, s.NextRound())
			return want - first
		}
		require.NoError(t, err)
		require.Equal(t, want, round)
		require.Equal(t, encodedBlock(round), data)
		want++
	}
}

func TestPeekBlock(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	// The constants copied from package rpcs must match it.
	require.Equal(t, rpcs.BlockResponseContentType, BlockContentType)
	require.Equal(t, rpcs.BlockResponseLatestRoundHeader, LatestRoundHeader)

	// Round 0 is encoded without a round field.
	for _, round := range []uint64{0, 1, 255, 70000, 1 << 40} {
		got, gen, err := peekBlock(encodedBlock(round))
		require.NoError(t, err)
		require.Equal(t, round, got)
		require.Equal(t, testNetwork, gen)
	}
	data := encodedBlock(7)
	for _, bad := range [][]byte{nil, {0xc0}, []byte("not a block"), data[:len(data)/2], protocol.EncodeReflect(map[string]int{"cert": 1})} {
		_, _, err := peekBlock(bad)
		require.ErrorIs(t, err, errNotBlock)
	}
}

// A single-block request is answered like a block service would, from
// whichever upstream has the block.
func TestServeBlock(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	good := upstreamWith(100)
	pruned := upstreamWith(100)
	pruned.notArchival = true
	wrong := upstreamWith(100)
	wrong.offset = 1
	_, client := startProxy(t, 2, pruned, wrong, good)

	for round := range uint64(20) {
		resp, err := http.Get(fmt.Sprintf("%s/v1/%s/block/%s", client.BaseURL, testNetwork, strconv.FormatUint(round, 36)))
		require.NoError(t, err)
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, rpcs.BlockResponseContentType, resp.Header.Get("Content-Type"))
		var bc rpcs.EncodedBlockCert
		require.NoError(t, protocol.Decode(data, &bc))
		require.Equal(t, basics.Round(round), bc.Block.Round())
	}
	require.EqualValues(t, 20, good.served.Load())

	// A round the upstreams have not reached is reported with their
	// latest round, and a request for another network is refused.
	resp, err := http.Get(fmt.Sprintf("%s/v1/%s/block/%s", client.BaseURL, testNetwork, strconv.FormatUint(500, 36)))
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "99", resp.Header.Get(rpcs.BlockResponseLatestRoundHeader))

	resp, err = http.Get(client.BaseURL + "/v1/othernet/block/1")
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// A stream delivers consecutive rounds in order from upstreams that refuse
// part of the requests, without exceeding the limit per upstream.
func TestStream(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	const perUpstream = 3
	var ups []*testUpstream
	for i := range 4 {
		u := upstreamWith(400)
		u.limit = perUpstream
		if i%2 == 0 {
			u.busyEvery = 25
		}
		ups = append(ups, u)
	}
	srv, client := startProxy(t, perUpstream, ups...)

	s, err := client.Stream(context.Background(), testNetwork, 10, 300, false)
	require.NoError(t, err)
	require.EqualValues(t, 300, readAll(t, s, 10))

	for _, u := range ups {
		require.Zero(t, u.overLimit.Load())
		require.NotZero(t, u.served.Load())
	}
	require.EqualValues(t, 300, srv.Fetcher.Metrics.blocksServed.Load())
	require.NotZero(t, srv.Fetcher.Metrics.upstreamBusy.Load())

	resp, err := http.Get(client.BaseURL + "/metrics")
	require.NoError(t, err)
	text, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	require.Contains(t, string(text), "blockproxy_blocks_served_total 300\n")
	require.Contains(t, string(text), "blockproxy_upstreams 4\n")
}

// A stream ends early at the upstreams' latest round or at the proxy's
// limit, and tells the client where to continue.
func TestStreamEndsEarly(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	srv, client := startProxy(t, 4, upstreamWith(50), upstreamWith(50))
	srv.MaxCount = 30

	s, err := client.Stream(context.Background(), testNetwork, 0, 1000, false)
	require.NoError(t, err)
	require.EqualValues(t, 30, readAll(t, s, 0))

	s, err = client.Stream(context.Background(), testNetwork, 30, 1000, false)
	require.NoError(t, err)
	require.EqualValues(t, 20, readAll(t, s, 30))

	_, err = client.Stream(context.Background(), testNetwork, 50, 10, false)
	var noBlock ErrNoBlock
	require.ErrorAs(t, err, &noBlock)
	require.EqualValues(t, 49, noBlock.Latest)
}

// A following stream waits for the rounds the upstreams have not reached.
func TestStreamFollow(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	ups := []*testUpstream{upstreamWith(5), upstreamWith(5)}
	_, client := startProxy(t, 4, ups...)

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				for _, u := range ups {
					u.length.Add(1)
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := client.Stream(ctx, testNetwork, 0, 60, true)
	require.NoError(t, err)
	require.EqualValues(t, 60, readAll(t, s, 0))
}

// A stream the proxy cannot continue ends with an error frame naming the
// round, and one that is cut off is reported as such.
func TestStreamFailures(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	// The upstream serves the wrong block from round 5 on.
	mux := http.NewServeMux()
	mux.HandleFunc(rpcs.BlockServiceBlockPath, func(w http.ResponseWriter, r *http.Request) {
		round, _ := strconv.ParseUint(r.PathValue("round"), 36, 64)
		if round >= 5 {
			round += 100
		}
		_, _ = w.Write(encodedBlock(round))
	})
	up := httptest.NewServer(mux)
	defer up.Close()
	f := NewFetcher(testNetwork, NewPool([]string{strings.TrimPrefix(up.URL, "http://")}, 4), 4)
	f.Attempts = 1
	srv := NewServer(f)
	srv.Window = 1
	hs := httptest.NewServer(srv.Handler())
	defer hs.Close()

	s, err := (&Client{BaseURL: hs.URL}).Stream(context.Background(), testNetwork, 0, 10, false)
	require.NoError(t, err)
	defer s.Close()
	for want := range uint64(5) {
		round, _, err := s.Next()
		require.NoError(t, err)
		require.Equal(t, want, round)
	}
	_, _, err = s.Next()
	var serr *StreamError
	require.ErrorAs(t, err, &serr)
	require.EqualValues(t, 5, serr.Round)
	require.EqualValues(t, 5, s.NextRound())

	// A stream without an end frame was cut off.
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = writeFrame(w, FrameBlock, 0, encodedBlock(0))
	}))
	defer cut.Close()
	s, err = (&Client{BaseURL: cut.URL}).Stream(context.Background(), testNetwork, 0, 10, false)
	require.NoError(t, err)
	defer s.Close()
	_, _, err = s.Next()
	require.NoError(t, err)
	_, _, err = s.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func rawHTTPResponse(status int, headers http.Header, body []byte) []byte {
	var response strings.Builder
	fmt.Fprintf(&response, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))
	for name, values := range headers {
		for _, value := range values {
			fmt.Fprintf(&response, "%s: %s\r\n", name, value)
		}
	}
	if headers.Get("Content-Length") == "" {
		fmt.Fprintf(&response, "Content-Length: %d\r\n", len(body))
	}
	response.WriteString("\r\n")
	response.Write(body)
	return []byte(response.String())
}

func TestResponseStream(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	serve := func(payload []byte) (*Client, <-chan string) {
		accept := make(chan string, 1)
		hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			accept <- r.Header.Get("Accept")
			w.Header().Set("Content-Type", ResponsesContentType)
			_, _ = w.Write(payload)
		}))
		t.Cleanup(hs.Close)
		return &Client{BaseURL: hs.URL}, accept
	}

	t.Run("complete responses", func(t *testing.T) {
		payload := append(rawHTTPResponse(http.StatusOK, nil, encodedBlock(0)), rawHTTPResponse(http.StatusOK, nil, encodedBlock(1))...)
		client, accept := serve(payload)
		stream, err := client.Stream(context.Background(), testNetwork, 0, 2, false)
		require.NoError(t, err)
		defer stream.Close()
		require.Equal(t, ResponsesContentType, <-accept)
		for want := range uint64(2) {
			round, block, nextErr := stream.Next()
			require.NoError(t, nextErr)
			require.Equal(t, want, round)
			require.Equal(t, encodedBlock(want), block)
		}
		_, _, err = stream.Next()
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("cut off body", func(t *testing.T) {
		block := encodedBlock(0)
		headers := http.Header{"Content-Length": {strconv.Itoa(len(block) + 10)}}
		client, _ := serve(rawHTTPResponse(http.StatusOK, headers, block))
		stream, err := client.Stream(context.Background(), testNetwork, 0, 1, false)
		require.NoError(t, err)
		defer stream.Close()
		_, _, err = stream.Next()
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("busy response", func(t *testing.T) {
		busyHeaders := http.Header{"Retry-After": {"4"}}
		payload := append(rawHTTPResponse(http.StatusOK, nil, encodedBlock(0)), rawHTTPResponse(http.StatusServiceUnavailable, busyHeaders, []byte("busy"))...)
		client, _ := serve(payload)
		stream, err := client.Stream(context.Background(), testNetwork, 0, 2, false)
		require.NoError(t, err)
		defer stream.Close()
		_, _, err = stream.Next()
		require.NoError(t, err)
		_, _, err = stream.Next()
		var busy ErrBusy
		require.ErrorAs(t, err, &busy)
		require.Equal(t, 4*time.Second, busy.RetryAfter)
	})

	t.Run("not found response", func(t *testing.T) {
		missingHeaders := http.Header{LatestRoundHeader: {"0"}}
		payload := append(rawHTTPResponse(http.StatusOK, nil, encodedBlock(0)), rawHTTPResponse(http.StatusNotFound, missingHeaders, nil)...)
		client, _ := serve(payload)
		stream, err := client.Stream(context.Background(), testNetwork, 0, 2, false)
		require.NoError(t, err)
		defer stream.Close()
		_, _, err = stream.Next()
		require.NoError(t, err)
		_, _, err = stream.Next()
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("wrong round", func(t *testing.T) {
		client, _ := serve(rawHTTPResponse(http.StatusOK, nil, encodedBlock(1)))
		stream, err := client.Stream(context.Background(), testNetwork, 0, 1, false)
		require.NoError(t, err)
		defer stream.Close()
		_, _, err = stream.Next()
		require.ErrorContains(t, err, "got round 1")
	})
}

func TestClientAgainstSocketProxy(t *testing.T) {
	proxyURL := os.Getenv("BLOCKPROXY_TEST_SOCKET_URL")
	if proxyURL == "" {
		t.Skip("set BLOCKPROXY_TEST_SOCKET_URL to test a running socket proxy")
	}
	t.Parallel()

	network := os.Getenv("BLOCKPROXY_TEST_SOCKET_NETWORK")
	if network == "" {
		network = "mainnet-v1.0"
	}
	first := uint64(48_000_000)
	if value := os.Getenv("BLOCKPROXY_TEST_SOCKET_FIRST"); value != "" {
		parsed, err := strconv.ParseUint(value, 10, 64)
		require.NoError(t, err)
		first = parsed
	}
	client := &Client{BaseURL: proxyURL, Token: os.Getenv("BLOCKPROXY_TEST_SOCKET_TOKEN")}
	stream, err := client.Stream(context.Background(), network, first, 2, false)
	require.NoError(t, err)
	defer stream.Close()
	require.True(t, stream.responses, "proxy did not negotiate the raw HTTP response stream")
	for want := first; want < first+2; want++ {
		round, _, nextErr := stream.Next()
		require.NoError(t, nextErr)
		require.Equal(t, want, round)
	}
	_, _, err = stream.Next()
	require.ErrorIs(t, err, io.EOF)
}

func TestTokenAndLimits(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	up := upstreamWith(5)
	f := NewFetcher(testNetwork, NewPool([]string{up.start(t)}, 4), 4)
	srv := NewServer(f)
	srv.Token = "secret"
	srv.MaxStreams = 1
	hs := httptest.NewServer(srv.Handler())
	defer hs.Close()

	_, err := (&Client{BaseURL: hs.URL}).Stream(context.Background(), testNetwork, 0, 5, false)
	require.ErrorContains(t, err, "401")
	// Health checks need no token.
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(hs.URL + path)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	client := &Client{BaseURL: hs.URL, Token: "secret"}
	// A following stream stays open, so a second one is refused.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	open, err := client.Stream(ctx, testNetwork, 0, 0, true)
	require.NoError(t, err)
	defer open.Close()
	_, err = client.Stream(context.Background(), testNetwork, 0, 5, false)
	var busy ErrBusy
	require.ErrorAs(t, err, &busy)
	require.Equal(t, 3*time.Second, busy.RetryAfter)
}

// An upstream that keeps failing is left alone while others serve, and the
// pool forgets upstreams that are no longer listed.
func TestPool(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	p := NewPool([]string{"a", "b", "a", ""}, 2)
	total, usable := p.Counts()
	require.Equal(t, 2, total)
	require.Equal(t, 2, usable)

	ctx := context.Background()
	u1, err := p.acquire(ctx, nil)
	require.NoError(t, err)
	u2, err := p.acquire(ctx, nil)
	require.NoError(t, err)
	require.NotEqual(t, u1.addr, u2.addr)

	p.release(u1, true, 0)
	_, usable = p.Counts()
	require.Equal(t, 1, usable)
	// Only u2 is usable, even when the caller would rather avoid it.
	u, err := p.acquire(ctx, map[*upstream]bool{u2: true})
	require.NoError(t, err)
	require.Equal(t, u2.addr, u.addr)
	// Both of u2's slots are taken and u1 is penalized.
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err = p.acquire(short, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// A waiting acquire gets a slot as soon as one is released.
	got := make(chan *upstream, 1)
	go func() {
		u, _ := p.acquire(ctx, nil)
		got <- u
	}()
	p.release(u2, false, 0)
	require.Equal(t, u2.addr, (<-got).addr)

	p.SetAddrs([]string{"c"})
	total, usable = p.Counts()
	require.Equal(t, 1, total)
	require.Equal(t, 1, usable)
}

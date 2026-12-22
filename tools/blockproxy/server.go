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
	"crypto/subtle"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Server serves the blocks of a Fetcher over HTTP:
//
//	GET /v1/{genesisID}/block/{round}                    one block, as a block service serves it
//	GET /v1/{genesisID}/blocks/{round}?count=n&follow=1  a block stream starting at round
//	GET /healthz, /readyz, /metrics
//
// Rounds in paths are in base 36, as in the block service.
type Server struct {
	Fetcher *Fetcher
	// Token, if not empty, is the bearer token clients must present.
	Token string
	// Window is the number of blocks one stream fetches ahead of the one
	// it is sending.
	Window int
	// MaxCount is the number of rounds after which a stream that does not
	// follow is ended; the client asks again for the rest.
	MaxCount uint64
	// MaxStreams is the number of streams served at once.
	MaxStreams int
	// BlockTimeout bounds the time spent fetching one block for a
	// single-block request.
	BlockTimeout time.Duration
	// WriteTimeout bounds the time a client may take to accept one frame.
	WriteTimeout time.Duration
	// RoundTime is the time the network is expected to take per round. A
	// following stream waits this long for each round the upstreams are
	// behind before asking them again.
	RoundTime time.Duration
	Log       *slog.Logger

	streams chan struct{}
}

// NewServer returns a Server for f with default settings.
func NewServer(f *Fetcher) *Server {
	return &Server{
		Fetcher:      f,
		Window:       128,
		MaxCount:     10000,
		MaxStreams:   64,
		BlockTimeout: time.Minute,
		WriteTimeout: 2 * time.Minute,
		RoundTime:    2 * time.Second,
		Log:          slog.New(slog.DiscardHandler),
	}
}

// Handler returns the HTTP handler of the server. The Server's fields must
// not be changed afterwards.
func (s *Server) Handler() http.Handler {
	s.streams = make(chan struct{}, max(s.MaxStreams, 1))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/{genesisID}/block/{round}", s.authorized(s.serveBlock))
	mux.HandleFunc("GET /v1/{genesisID}/blocks/{round}", s.authorized(s.serveStream))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if _, usable := s.Fetcher.Pool.Counts(); usable == 0 {
			http.Error(w, "no usable upstream", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		var b strings.Builder
		s.Fetcher.Metrics.write(&b, s.Fetcher.Pool)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(b.String()))
	})
	return mux
}

// authorized wraps h to check the bearer token and parse the path.
func (s *Server) authorized(h func(http.ResponseWriter, *http.Request, uint64)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.Token != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		if r.PathValue("genesisID") != s.Fetcher.GenesisID {
			http.Error(w, "this proxy serves "+s.Fetcher.GenesisID, http.StatusBadRequest)
			return
		}
		round, err := strconv.ParseUint(r.PathValue("round"), 36, 64)
		if err != nil {
			http.Error(w, "bad round", http.StatusBadRequest)
			return
		}
		h(w, r, round)
	}
}

// refuse answers a request whose first block could not be fetched.
func (s *Server) refuse(w http.ResponseWriter, r *http.Request, round uint64, err error) {
	var noBlock ErrNoBlock
	switch {
	case r.Context().Err() != nil:
		// The client went away.
	case errors.As(err, &noBlock):
		w.Header().Set("Cache-Control", missingCacheControl)
		w.Header().Set(LatestRoundHeader, strconv.FormatUint(noBlock.Latest, 10))
		w.WriteHeader(http.StatusNotFound)
	default:
		s.Log.Warn("fetching block failed", "round", round, "err", err)
		// The status and header a busy block service answers with, so
		// that clients treat the proxy like one.
		w.Header().Set("Retry-After", "3")
		http.Error(w, "upstreams unavailable", http.StatusServiceUnavailable)
	}
}

func (s *Server) serveBlock(w http.ResponseWriter, r *http.Request, round uint64) {
	ctx, cancel := context.WithTimeout(r.Context(), s.BlockTimeout)
	defer cancel()
	data, _, err := s.Fetcher.Block(ctx, round)
	if err != nil {
		s.refuse(w, r, round, err)
		return
	}
	w.Header().Set("Content-Type", BlockContentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("Cache-Control", blockCacheControl)
	if _, err = w.Write(data); err == nil {
		s.Fetcher.Metrics.blocksServed.Add(1)
		s.Fetcher.Metrics.bytesServed.Add(uint64(len(data)))
	}
}

type streamResult struct {
	round uint64
	data  []byte
	err   error
}

// fetchForStream fetches one block of a stream. With follow set it waits for
// rounds the upstreams have not reached.
func (s *Server) fetchForStream(ctx context.Context, round uint64, follow bool) streamResult {
	for {
		data, _, err := s.Fetcher.Block(ctx, round)
		var noBlock ErrNoBlock
		if !follow || !errors.As(err, &noBlock) {
			return streamResult{round: round, data: data, err: err}
		}
		// Each round ahead of the upstreams is about one RoundTime away,
		// so the fetches a stream has started for later rounds ask less
		// often than the one for the next round.
		ahead := min(max(round-min(noBlock.Latest, round), 1), 30)
		select {
		case <-ctx.Done():
			return streamResult{round: round, err: ctx.Err()}
		case <-time.After(time.Duration(ahead) * s.RoundTime):
		}
	}
}

func (s *Server) serveStream(w http.ResponseWriter, r *http.Request, first uint64) {
	m := s.Fetcher.Metrics
	q := r.URL.Query()
	follow := q.Get("follow") == "1"
	count, err := strconv.ParseUint(q.Get("count"), 10, 64)
	if err != nil && q.Get("count") != "" {
		http.Error(w, "bad count", http.StatusBadRequest)
		return
	}
	if !follow && (count == 0 || count > s.MaxCount) {
		count = s.MaxCount
	}
	if count == 0 || count > math.MaxUint64-first {
		count = math.MaxUint64 - first
	}

	select {
	case s.streams <- struct{}{}:
		defer func() { <-s.streams }()
	default:
		m.streamsRefused.Add(1)
		w.Header().Set("Retry-After", "3")
		http.Error(w, "too many streams", http.StatusTooManyRequests)
		return
	}
	m.streamsStarted.Add(1)
	m.streamsActive.Add(1)
	defer m.streamsActive.Add(-1)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	// Blocks are fetched concurrently and sent in round order. The
	// capacity of results bounds how far fetching runs ahead of sending.
	results := make(chan chan streamResult, max(s.Window-1, 0))
	go func() {
		defer close(results)
		for round := first; round-first < count; round++ {
			ch := make(chan streamResult, 1)
			select {
			case results <- ch:
			case <-ctx.Done():
				return
			}
			go func() { ch <- s.fetchForStream(ctx, round, follow) }()
		}
	}()

	rc := http.NewResponseController(w)
	started := false
	next := first
	for ch := range results {
		var res streamResult
		select {
		case res = <-ch:
		default:
			// Nothing to send yet: pass on what is buffered.
			if started {
				_ = rc.Flush()
			}
			res = <-ch
		}
		if !started {
			if res.err != nil {
				s.refuse(w, r, res.round, res.err)
				return
			}
			w.Header().Set("Content-Type", StreamContentType)
			w.Header().Set("Cache-Control", "no-store")
			// Tells nginx-style reverse proxies not to buffer the stream.
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			started = true
		}
		_ = rc.SetWriteDeadline(time.Now().Add(s.WriteTimeout))
		if res.err != nil {
			var noBlock ErrNoBlock
			switch {
			case ctx.Err() != nil:
				// The client went away.
			case errors.As(res.err, &noBlock):
				_ = writeFrame(w, FrameEnd, res.round, nil)
			default:
				s.Log.Warn("block stream stopped", "round", res.round, "err", res.err)
				_ = writeFrame(w, FrameError, res.round, []byte(res.err.Error()))
			}
			return
		}
		if err = writeFrame(w, FrameBlock, res.round, res.data); err != nil {
			return
		}
		next = res.round + 1
		m.blocksServed.Add(1)
		m.bytesServed.Add(uint64(len(res.data)))
	}
	if started {
		_ = writeFrame(w, FrameEnd, next, nil)
	}
}

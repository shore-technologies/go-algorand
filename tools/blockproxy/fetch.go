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
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/algorand/msgp/msgp"
)

// These match the block service in package rpcs, which is not imported so
// that the proxy builds without cgo.
const (
	// BlockContentType is the content type of a block response.
	BlockContentType = "application/x-algorand-block-v1"
	// LatestRoundHeader carries the upstream's latest round in the response
	// to a request for a block it does not have.
	LatestRoundHeader = "X-Latest-Round"

	blockCacheControl   = "public, max-age=31536000, immutable"
	missingCacheControl = "public, max-age=1, must-revalidate"
)

// maxBlockResponse bounds the size of a block response read from an upstream.
const maxBlockResponse = 32 << 20

// ErrNoBlock is returned for a round the upstreams have not reached yet.
type ErrNoBlock struct {
	Round uint64
	// Latest is the highest latest round an upstream reported.
	Latest uint64
}

func (e ErrNoBlock) Error() string {
	return fmt.Sprintf("round %d is not available; the latest round is %d", e.Round, e.Latest)
}

// Fetcher downloads blocks from the upstreams of a Pool.
type Fetcher struct {
	// GenesisID is the network whose blocks are fetched.
	GenesisID string
	Pool      *Pool
	Client    *http.Client
	// Attempts is the number of upstreams tried for one block before
	// giving up.
	Attempts int
	// NotYet is the number of upstreams that must report a round as being
	// ahead of them before the round is taken not to exist yet.
	NotYet  int
	Metrics *Metrics
}

// NewFetcher returns a Fetcher for genesisID with default settings.
// perUpstream must be the Pool's limit, so that connections are reused.
func NewFetcher(genesisID string, pool *Pool, perUpstream int) *Fetcher {
	return &Fetcher{
		GenesisID: genesisID,
		Pool:      pool,
		Client: &http.Client{
			Timeout: time.Minute,
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxIdleConnsPerHost: perUpstream,
				MaxConnsPerHost:     perUpstream,
				IdleConnTimeout:     90 * time.Second,
			},
			// A busy block service redirects to addresses of its own
			// choosing. Following them would send requests to hosts that
			// are not in the Pool, so a redirect counts as a refusal.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Attempts: 12,
		NotYet:   2,
		Metrics:  &Metrics{},
	}
}

// outcome is what one request to an upstream came to.
type outcome int

const (
	outcomeOK outcome = iota
	outcomeBusy
	outcomeNoBlock
	outcomeError
)

// request asks one upstream for a block. On outcomeBusy, retry is how long
// the upstream wants to be left alone; on outcomeNoBlock, latest is its
// latest round.
func (f *Fetcher) request(ctx context.Context, addr string, round uint64) (data []byte, o outcome, retry time.Duration, latest uint64, err error) {
	url := fmt.Sprintf("http://%s/v1/%s/block/%s", addr, f.GenesisID, strconv.FormatUint(round, 36))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, outcomeError, 0, 0, err
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return nil, outcomeError, 0, 0, err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
	case resp.StatusCode == http.StatusNotFound:
		latest, _ = strconv.ParseUint(resp.Header.Get(LatestRoundHeader), 10, 64)
		return nil, outcomeNoBlock, 0, latest, fmt.Errorf("%s: no block for round %d", addr, round)
	case resp.StatusCode == http.StatusServiceUnavailable, resp.StatusCode == http.StatusTooManyRequests,
		resp.StatusCode >= 300 && resp.StatusCode < 400:
		retry = 3 * time.Second
		if secs, perr := strconv.Atoi(resp.Header.Get("Retry-After")); perr == nil && secs > 0 {
			retry = min(time.Duration(secs)*time.Second, penaltyBusyMax)
		}
		return nil, outcomeBusy, retry, 0, fmt.Errorf("%s: %s", addr, resp.Status)
	default:
		return nil, outcomeError, 0, 0, fmt.Errorf("%s: %s", addr, resp.Status)
	}
	data, err = io.ReadAll(io.LimitReader(resp.Body, maxBlockResponse+1))
	if err != nil {
		return nil, outcomeError, 0, 0, fmt.Errorf("%s: %w", addr, err)
	}
	if len(data) > maxBlockResponse {
		return nil, outcomeError, 0, 0, fmt.Errorf("%s: response for round %d is too large", addr, round)
	}
	got, gen, err := peekBlock(data)
	if err != nil {
		return nil, outcomeError, 0, 0, fmt.Errorf("%s: round %d: %w", addr, round, err)
	}
	if got != round || (gen != "" && gen != f.GenesisID) {
		return nil, outcomeError, 0, 0, fmt.Errorf("%s: asked for round %d of %s, got round %d of %s", addr, round, f.GenesisID, got, gen)
	}
	return data, outcomeOK, 0, 0, nil
}

// Block returns the encoded block and certificate of round, as a block
// service serves them, and the address of the upstream it came from. It
// returns ErrNoBlock if the upstreams have not reached round.
func (f *Fetcher) Block(ctx context.Context, round uint64) ([]byte, string, error) {
	tried := make(map[*upstream]bool)
	var notYet int
	var latest uint64
	var lastErr error
	for range f.Attempts {
		u, err := f.Pool.acquire(ctx, tried)
		if err != nil {
			if lastErr != nil {
				return nil, "", fmt.Errorf("%w; last upstream error: %w", err, lastErr)
			}
			return nil, "", err
		}
		tried[u] = true
		data, o, retry, peerLatest, err := f.request(ctx, u.addr, round)
		switch o {
		case outcomeOK:
			f.Pool.release(u, false, 0)
			f.Metrics.upstreamOK.Add(1)
			return data, u.addr, nil
		case outcomeBusy:
			f.Pool.release(u, false, retry)
			f.Metrics.upstreamBusy.Add(1)
		case outcomeNoBlock:
			f.Metrics.upstreamNoBlock.Add(1)
			if peerLatest >= round {
				f.Pool.release(u, false, penaltyNotArchival)
				break
			}
			f.Pool.release(u, false, 0)
			latest = max(latest, peerLatest)
			notYet++
			total, _ := f.Pool.Counts()
			if notYet >= min(f.NotYet, total) {
				return nil, "", ErrNoBlock{Round: round, Latest: latest}
			}
		default:
			// A canceled request says nothing about the upstream.
			f.Pool.release(u, ctx.Err() == nil, 0)
			f.Metrics.upstreamError.Add(1)
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
	}
	if notYet > 0 {
		return nil, "", ErrNoBlock{Round: round, Latest: latest}
	}
	return nil, "", fmt.Errorf("round %d: giving up after %d upstreams: %w", round, f.Attempts, lastErr)
}

var errNotBlock = errors.New("response is not an encoded block")

// peekBlock returns the round and genesis ID of an encoded block and
// certificate without decoding the rest. A block omits fields that are zero.
func peekBlock(data []byte) (round uint64, genesisID string, err error) {
	n, isnil, rest, err := msgp.ReadMapHeaderBytes(data)
	if err != nil || isnil {
		return 0, "", errNotBlock
	}
	for range n {
		var key []byte
		if key, rest, err = msgp.ReadMapKeyZC(rest); err != nil {
			return 0, "", errNotBlock
		}
		if string(key) != "block" {
			if rest, err = msgp.Skip(rest); err != nil {
				return 0, "", errNotBlock
			}
			continue
		}
		fields, isnil, blk, err := msgp.ReadMapHeaderBytes(rest)
		if err != nil || isnil {
			return 0, "", errNotBlock
		}
		for range fields {
			if key, blk, err = msgp.ReadMapKeyZC(blk); err != nil {
				return 0, "", errNotBlock
			}
			switch string(key) {
			case "rnd":
				round, blk, err = msgp.ReadUint64Bytes(blk)
			case "gen":
				var gen []byte
				gen, blk, err = msgp.ReadStringZC(blk)
				genesisID = string(gen)
			default:
				blk, err = msgp.Skip(blk)
			}
			if err != nil {
				return 0, "", errNotBlock
			}
		}
		return round, genesisID, nil
	}
	return 0, "", errNotBlock
}

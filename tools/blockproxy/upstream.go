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

// Package blockproxy relays blocks from many upstream block services to
// downstream clients.
//
// A block service limits each client address, so a single machine can only
// download history slowly. A proxy holds a few connections to each of many
// upstreams and serves the blocks it gets from them over one connection,
// either one block per request, in the upstream's own format, or as a stream
// of consecutive rounds. Running proxies on several addresses multiplies the
// download rate again.
//
// The proxy does not authenticate blocks. It checks that a response is the
// block of the requested round and network; clients must check the hash
// chain themselves.
package blockproxy

import (
	"context"
	"sync"
	"time"
)

const (
	// penaltyBase and penaltyMax bound the time an upstream is left alone
	// after consecutive failed requests.
	penaltyBase = time.Second
	penaltyMax  = 2 * time.Minute
	// penaltyBusyMax bounds the Retry-After an upstream can ask for.
	penaltyBusyMax = time.Minute
	// penaltyNotArchival is applied to an upstream that is past a round
	// but does not have its block.
	penaltyNotArchival = time.Hour
)

type upstream struct {
	addr string
	// active counts the requests in flight to the upstream.
	active int
	// fails counts consecutive failed requests.
	fails int
	// until is the time before which the upstream is not used.
	until time.Time
}

// Pool hands out upstreams to requests, limiting the number of requests in
// flight to each. It is safe for concurrent use.
type Pool struct {
	perUpstream int

	mu  sync.Mutex
	ups []*upstream
	// rotate is the index acquire starts looking at, so that equally busy
	// upstreams are used in turn.
	rotate int
	// wake is closed and replaced whenever an upstream may have become
	// usable.
	wake chan struct{}
}

// NewPool returns a Pool allowing perUpstream requests in flight to each of
// addrs.
func NewPool(addrs []string, perUpstream int) *Pool {
	p := &Pool{perUpstream: max(perUpstream, 1), wake: make(chan struct{})}
	p.SetAddrs(addrs)
	return p
}

// SetAddrs replaces the set of upstreams. Upstreams that stay keep their
// state.
func (p *Pool) SetAddrs(addrs []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	have := make(map[string]*upstream, len(p.ups))
	for _, u := range p.ups {
		have[u.addr] = u
	}
	ups := make([]*upstream, 0, len(addrs))
	seen := make(map[string]bool, len(addrs))
	for _, addr := range addrs {
		if addr == "" || seen[addr] {
			continue
		}
		seen[addr] = true
		u := have[addr]
		if u == nil {
			u = &upstream{addr: addr}
		}
		ups = append(ups, u)
	}
	p.ups = ups
	p.signal()
}

// signal wakes the goroutines waiting in acquire. p.mu must be held.
func (p *Pool) signal() {
	close(p.wake)
	p.wake = make(chan struct{})
}

// Counts returns the number of upstreams and how many of them are not
// currently penalized.
func (p *Pool) Counts() (total, usable int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for _, u := range p.ups {
		if !u.until.After(now) {
			usable++
		}
	}
	return len(p.ups), usable
}

// acquire waits for an upstream with a free request slot and returns the
// least busy one, preferring upstreams not in avoid.
func (p *Pool) acquire(ctx context.Context, avoid map[*upstream]bool) (*upstream, error) {
	for {
		p.mu.Lock()
		now := time.Now()
		var best *upstream
		wait := penaltyMax
		for i := range p.ups {
			u := p.ups[(p.rotate+i)%len(p.ups)]
			if u.until.After(now) {
				wait = min(wait, u.until.Sub(now))
				continue
			}
			if u.active >= p.perUpstream {
				continue
			}
			if best == nil || (avoid[best] && !avoid[u]) || (avoid[best] == avoid[u] && u.active < best.active) {
				best = u
			}
		}
		if best != nil {
			best.active++
			p.rotate++
			p.mu.Unlock()
			return best, nil
		}
		wake := p.wake
		p.mu.Unlock()

		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-wake:
			t.Stop()
		case <-t.C:
		}
	}
}

// release returns an upstream after a request and leaves it unused for
// penalty. A zero penalty with failed set backs off exponentially with the
// number of consecutive failures.
func (p *Pool) release(u *upstream, failed bool, penalty time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	u.active--
	if failed {
		u.fails++
		if penalty == 0 {
			penalty = min(penaltyBase<<min(u.fails-1, 10), penaltyMax)
		}
	} else {
		u.fails = 0
	}
	if penalty > 0 {
		if until := time.Now().Add(penalty); until.After(u.until) {
			u.until = until
		}
	}
	p.signal()
}

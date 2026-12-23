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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
)

const (
	stagingDir = "staging"
	stagingExt = ".seg"

	// maxBlockResponse bounds the size of a block response read from a peer.
	maxBlockResponse = 64 << 20

	// Penalties keep a peer from being used for a while.
	penaltyError    = 5 * time.Second
	penaltyMax      = 5 * time.Minute
	penaltyNoBlock  = time.Hour
	penaltyBadChain = time.Hour
)

// errNoBlock means the peer does not have the requested block.
var errNoBlock = errors.New("peer does not have the block")

// errBusy means the peer asked to be left alone for a while.
type errBusy struct{ retryAfter time.Duration }

func (e errBusy) Error() string { return fmt.Sprintf("peer is busy, retry after %v", e.retryAfter) }

// stagedSegment is a fetched segment waiting to be linked to the archive. Its
// blocks are linked to each other, and FirstBranch and LastHash say what it
// must follow and what must follow it.
type stagedSegment struct {
	FirstBranch bookkeeping.BlockHash
	LastHash    bookkeeping.BlockHash
	Blocks      [][]byte
	Certs       [][]byte
	// Peers lists the peers the blocks came from.
	Peers []string
}

type peer struct {
	addr string
	// active counts the requests currently made to the peer.
	active int
	// fails counts consecutive failures.
	fails int
	// until is the time before which the peer is not used.
	until time.Time
	// nextRequest is when the next request may be sent to this peer.
	nextRequest time.Time
}

type peerSet struct {
	mu      sync.Mutex
	peers   []*peer
	perPeer int
	rate    int
}

func newPeerSet(addrs []string, perPeer, rate int) *peerSet {
	ps := &peerSet{perPeer: perPeer, rate: rate}
	seen := make(map[string]bool)
	for _, addr := range addrs {
		if !seen[addr] {
			seen[addr] = true
			ps.peers = append(ps.peers, &peer{addr: addr})
		}
	}
	return ps
}

// errPeerUnavailable is returned by acquire when the only acceptable peer is
// unknown or will not be used for a while.
var errPeerUnavailable = errors.New("peer unavailable")

// acquire waits for the least busy usable peer. If only is not empty, no
// other peer is acceptable.
func (ps *peerSet) acquire(ctx context.Context, only string) (*peer, error) {
	for {
		ps.mu.Lock()
		var best *peer
		found := false
		now := time.Now()
		for _, p := range ps.peers {
			if only != "" && p.addr != only {
				continue
			}
			// A short delay, as after a busy response, is waited out.
			found = found || p.until.Before(now.Add(10*time.Second))
			if p.active < ps.perPeer && !now.Before(p.until) && !now.Before(p.nextRequest) && (best == nil || p.active < best.active) {
				best = p
			}
		}
		if best != nil {
			best.active++
			if ps.rate > 0 {
				best.nextRequest = now.Add(time.Second / time.Duration(ps.rate))
			}
		}
		ps.mu.Unlock()
		if best != nil {
			return best, nil
		}
		if only != "" && !found {
			return nil, errPeerUnavailable
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// release returns a peer after use. A nil err clears its failure count; any
// other err keeps it unused for a time that depends on the error.
func (ps *peerSet) release(p *peer, err error) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	p.active--
	var busy errBusy
	switch {
	case err == nil:
		p.fails = 0
	case errors.Is(err, errNoBlock):
		p.until = time.Now().Add(penaltyNoBlock)
	case errors.As(err, &busy):
		p.until = time.Now().Add(busy.retryAfter)
	default:
		p.fails++
		p.until = time.Now().Add(min(penaltyError<<min(p.fails-1, 10), penaltyMax))
	}
}

// penalize keeps the named peers unused for d.
func (ps *peerSet) penalize(addrs []string, d time.Duration) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	for _, p := range ps.peers {
		for _, addr := range addrs {
			if p.addr == addr {
				p.until = time.Now().Add(d)
			}
		}
	}
}

// usable returns the number of peers not currently penalized.
func (ps *peerSet) usable() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	n := 0
	for _, p := range ps.peers {
		if time.Now().After(p.until) {
			n++
		}
	}
	return n
}

// segmentQueue holds the first rounds of the segments to fetch.
type segmentQueue struct {
	mu     sync.Mutex
	firsts []basics.Round
}

// push adds first unless it is already queued.
func (q *segmentQueue) push(first basics.Round) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, have := range q.firsts {
		if have == first {
			return false
		}
	}
	q.firsts = append(q.firsts, first)
	return true
}

func (q *segmentQueue) pushFront(first basics.Round) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, have := range q.firsts {
		if have == first {
			return false
		}
	}
	q.firsts = append(q.firsts, 0)
	copy(q.firsts[1:], q.firsts[:len(q.firsts)-1])
	q.firsts[0] = first
	return true
}

func (q *segmentQueue) pop(maxFirst basics.Round) (basics.Round, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, first := range q.firsts {
		if first <= maxFirst {
			q.firsts = append(q.firsts[:i], q.firsts[i+1:]...)
			return first, true
		}
	}
	return 0, false
}

func (q *segmentQueue) dropBelow(round basics.Round) {
	q.mu.Lock()
	defer q.mu.Unlock()
	keep := q.firsts[:0]
	for _, first := range q.firsts {
		if first >= round {
			keep = append(keep, first)
		}
	}
	q.firsts = keep
}

func (q *segmentQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.firsts)
}

type fetchStats struct {
	// fetched counts segments downloaded, promoted those added to the
	// archive, and rejected those dropped because they did not follow the
	// archive.
	fetched, promoted, rejected int
	// next is the archive's NextRound when fetch returned.
	next basics.Round
	// blocks counts blocks downloaded, errors failed block requests, and
	// badSegments downloaded segments whose blocks were not linked.
	blocks, errors, badSegments int64
}

type fetchedBlock struct {
	block  []byte
	cert   []byte
	branch bookkeeping.BlockHash
	hash   bookkeeping.BlockHash
}

type fetcher struct {
	a       *blockarchive.Archive
	dir     string
	peers   *peerSet
	trusted trustedBlockVerifier
	client  *http.Client
	workers int
	// perSegment is the number of blocks of one segment requested at once.
	perSegment int

	blocks, errors, badSegments atomic.Int64

	jobs segmentQueue
	// mu guards stats.
	mu    sync.Mutex
	stats fetchStats
	// tip is the hash of the block before round tipNext.
	tip     bookkeeping.BlockHash
	tipNext basics.Round
}

func (f *fetcher) stagingPath(first basics.Round) string {
	return filepath.Join(f.dir, stagingDir, fmt.Sprintf("%012d%s", uint64(first), stagingExt))
}

// fetchBlock requests one block and its certificate from a peer.
func (f *fetcher) fetchBlock(ctx context.Context, addr string, rnd basics.Round) (fetchedBlock, error) {
	var result fetchedBlock
	url := fmt.Sprintf("http://%s/v1/%s/block/%s", addr, f.a.Network(), strconv.FormatUint(uint64(rnd), 36))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return result, err
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return result, errNoBlock
	case http.StatusServiceUnavailable, http.StatusTooManyRequests:
		retry := 3 * time.Second
		if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && secs > 0 {
			retry = time.Duration(secs) * time.Second
		}
		return result, errBusy{retryAfter: retry}
	default:
		return result, fmt.Errorf("%s: %s", addr, resp.Status)
	}
	var buf bytes.Buffer
	if resp.ContentLength > 0 && resp.ContentLength <= maxBlockResponse {
		buf.Grow(int(resp.ContentLength))
	}
	_, err = io.Copy(&buf, io.LimitReader(resp.Body, maxBlockResponse))
	if err != nil {
		return result, err
	}
	var bc rpcs.EncodedBlockCert
	if err = protocol.Decode(buf.Bytes(), &bc); err != nil {
		return result, fmt.Errorf("%s: decoding round %d: %w", addr, rnd, err)
	}
	chain := chain{network: f.a.Network()}
	if err = chain.check(rnd, &bc.Block); err == nil {
		err = checkCert(&bc.Block, &bc.Certificate)
	}
	if err != nil {
		return result, fmt.Errorf("%s: %w", addr, err)
	}
	result.block = protocol.Encode(&bc.Block)
	result.cert = protocol.Encode(&bc.Certificate)
	result.branch = bc.Block.Branch
	result.hash = chain.prev
	return result, nil
}

// fetchSegment downloads the segment starting at first and checks that its
// blocks are linked to each other.
//
// Blocks are first requested concurrently, each from whichever peer is free.
// If the result is not linked, peers disagree about the chain, and the blocks
// alone do not tell which peer is wrong. The segment is then downloaded from
// one of those peers at a time. A peer contradicting itself is set aside; a
// consistent segment is returned and left for promote to judge.
func (f *fetcher) fetchSegment(ctx context.Context, first basics.Round) (stagedSegment, error) {
	// candidates are the peers to try one at a time.
	var candidates []string
	for {
		only := ""
		if len(candidates) > 0 {
			only, candidates = candidates[0], candidates[1:]
		}
		s, complete, err := f.fetchSegmentFrom(ctx, first, only)
		if ctx.Err() != nil {
			return s, ctx.Err()
		}
		switch {
		case !complete:
			// The peer became unavailable; try the next one.
		case err == nil:
			return s, nil
		case only != "":
			f.badSegments.Add(1)
			f.peers.penalize([]string{only}, penaltyBadChain)
		default:
			f.badSegments.Add(1)
			candidates = s.Peers
		}
	}
}

// fetchSegmentFrom downloads the segment starting at first, from the peer
// only if that is not empty, and from any peers otherwise. Failed requests
// are repeated. complete is false if only became unavailable before all
// blocks were downloaded. err reports blocks that are not linked.
func (f *fetcher) fetchSegmentFrom(ctx context.Context, first basics.Round, only string) (s stagedSegment, complete bool, err error) {
	seg := int(f.a.SegmentRounds())
	got := make([]fetchedBlock, seg)
	from := make([]string, seg)
	limit := make(chan struct{}, f.perSegment)
	var wg sync.WaitGroup
	for i := range seg {
		wg.Add(1)
		go func() {
			defer wg.Done()
			limit <- struct{}{}
			defer func() { <-limit }()
			for {
				p, err := f.peers.acquire(ctx, only)
				if err != nil {
					return
				}
				got[i], err = f.fetchBlock(ctx, p.addr, first+basics.Round(i))
				f.peers.release(p, err)
				if err == nil {
					from[i] = p.addr
					f.blocks.Add(1)
					return
				}
				f.errors.Add(1)
			}
		}()
	}
	wg.Wait()
	seen := make(map[string]bool)
	for _, addr := range from {
		if addr == "" {
			return s, false, nil
		}
		if !seen[addr] {
			seen[addr] = true
			s.Peers = append(s.Peers, addr)
		}
	}

	s.FirstBranch = got[0].branch
	for i := range got {
		if i > 0 && got[i].branch != got[i-1].hash {
			return s, true, fmt.Errorf("round %d: block does not follow the block of round %d", first+basics.Round(i), first+basics.Round(i)-1)
		}
		s.Blocks = append(s.Blocks, got[i].block)
		s.Certs = append(s.Certs, got[i].cert)
	}
	s.LastHash = got[len(got)-1].hash
	return s, true, nil
}

func (f *fetcher) writeStaged(first basics.Round, s stagedSegment) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		return err
	}
	sum := sha256.Sum256(buf.Bytes())
	buf.Write(sum[:])
	name := f.stagingPath(first)
	if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(name), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(buf.Bytes())
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), name)
}

// readStaged returns an error wrapping fs.ErrNotExist if the segment starting
// at first is not staged.
func (f *fetcher) readStaged(first basics.Round) (stagedSegment, error) {
	var s stagedSegment
	data, err := os.ReadFile(f.stagingPath(first))
	if err != nil {
		return s, err
	}
	if len(data) < sha256.Size {
		return s, fmt.Errorf("staged segment %d is truncated", first)
	}
	body := data[:len(data)-sha256.Size]
	if sum := sha256.Sum256(body); !bytes.Equal(sum[:], data[len(body):]) {
		return s, fmt.Errorf("staged segment %d is corrupt", first)
	}
	err = gob.NewDecoder(bytes.NewReader(body)).Decode(&s)
	return s, err
}

type segmentResult struct {
	first basics.Round
	seg   stagedSegment
	err   error
}

type certWrite struct {
	first basics.Round
	certs [][]byte
	done  chan error
}

type blockWrite struct {
	first    basics.Round
	seg      stagedSegment
	certDone <-chan error
	size     int64
}

type blockWriteResult struct {
	first basics.Round
	next  basics.Round
	size  int64
	err   error
}

func segmentSize(s stagedSegment) int64 {
	var size int64
	for _, data := range s.Blocks {
		size += int64(len(data))
	}
	for _, data := range s.Certs {
		size += int64(len(data))
	}
	return size
}

func (f *fetcher) tipAt(next basics.Round) (bookkeeping.BlockHash, error) {
	if f.tipNext == next {
		return f.tip, nil
	}
	if next == 0 {
		f.tip, f.tipNext = bookkeeping.BlockHash{}, 0
		return f.tip, nil
	}
	data, err := f.a.Block(next - 1)
	if err != nil {
		return bookkeeping.BlockHash{}, err
	}
	blk, err := decodeBlock(next-1, data)
	if err != nil {
		return bookkeeping.BlockHash{}, err
	}
	f.tip, f.tipNext = blk.Hash(), next
	return f.tip, nil
}

// fetch downloads the segments covering rounds from from up to but excluding
// to that the archive does not hold, and adds them to the archive as far as
// they follow it. With shards > 1 it
// only downloads the segments whose index modulo shards equals shard, leaving
// the others to processes run with the other shard numbers.
func fetch(ctx context.Context, a *blockarchive.Archive, dir string, addrs []string, from, to basics.Round, workers, perPeer, shard, shards int, report func(fetchStats)) (fetchStats, error) {
	return fetchWithOptions(ctx, a, dir, addrs, from, to, workers, perPeer, 50, 2048, shard, shards, report)
}

func fetchWithOptions(ctx context.Context, a *blockarchive.Archive, dir string, addrs []string, from, to basics.Round, workers, perPeer, peerRate, bufferMB, shard, shards int, report func(fetchStats)) (fetchStats, error) {
	return fetchWithTrustedNode(ctx, a, dir, addrs, from, to, workers, perPeer, peerRate, bufferMB, shard, shards, nil, report)
}

func fetchWithTrustedNode(ctx context.Context, a *blockarchive.Archive, dir string, addrs []string, from, to basics.Round, workers, perPeer, peerRate, bufferMB, shard, shards int, trusted trustedBlockVerifier, report func(fetchStats)) (fetchStats, error) {
	if workers < 1 || perPeer < 1 || peerRate < 0 || bufferMB < 0 || shards < 1 || shard < 0 || shard >= shards {
		return fetchStats{}, errors.New("workers, per-peer, and shards must be positive; peer-rate and buffer must not be negative; shard must be in range")
	}
	if to < from {
		return fetchStats{}, errors.New("--to must not be below --from")
	}
	initialNext, err := a.NextRound()
	if err != nil {
		return fetchStats{}, err
	}
	f := &fetcher{
		a:          a,
		dir:        dir,
		peers:      newPeerSet(addrs, perPeer, peerRate),
		trusted:    trusted,
		workers:    workers,
		perSegment: 32,
		client: &http.Client{
			Timeout: 2 * time.Minute,
			Transport: &http.Transport{
				MaxIdleConnsPerHost: perPeer,
				MaxConnsPerHost:     perPeer,
				IdleConnTimeout:     time.Minute,
			},
		},
	}
	if len(f.peers.peers) == 0 {
		return fetchStats{}, errors.New("no peers to fetch from")
	}
	if err := os.MkdirAll(filepath.Join(dir, stagingDir), 0755); err != nil {
		return fetchStats{}, err
	}
	seg := basics.Round(a.SegmentRounds())
	start := max(initialNext, from-from%seg)
	direct := shards == 1 && from <= initialNext && start == initialNext
	for first := start; first+seg <= to; first += seg {
		if int(uint64(first/seg)%uint64(shards)) != shard {
			continue
		}
		if _, err := os.Stat(f.stagingPath(first)); err == nil {
			continue
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fetchStats{}, err
		}
		f.jobs.push(first)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var failure error
	f.stats.next = initialNext
	archiveNext, acceptNext := initialNext, initialNext
	bufferLimit := int64(bufferMB) << 20
	bufferedBytes := int64(0)
	held := make(map[basics.Round]stagedSegment)
	inFlight := make(map[basics.Round]bool)
	jobCh := make(chan basics.Round, workers)
	results := make(chan segmentResult, workers)
	certJobs := make(chan certWrite, 4)
	blockJobs := make(chan blockWrite, 1)
	blockResults := make(chan blockWriteResult, 1)
	var workerWG sync.WaitGroup
	for range workers {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for first := range jobCh {
				s, err := f.fetchSegment(ctx, first)
				if err == nil && !direct {
					err = f.writeStaged(first, s)
				}
				results <- segmentResult{first: first, seg: s, err: err}
			}
		}()
	}
	certWorkers := min(workers, 4)
	var certWG sync.WaitGroup
	for range certWorkers {
		certWG.Add(1)
		go func() {
			defer certWG.Done()
			for job := range certJobs {
				_, err := f.a.PutCerts(job.first, job.certs)
				job.done <- err
			}
		}()
	}
	var blockWG sync.WaitGroup
	blockWG.Add(1)
	go func() {
		defer blockWG.Done()
		for job := range blockJobs {
			err := <-job.certDone
			if err == nil {
				err = f.a.PutBlocks(job.first, job.seg.Blocks)
			}
			if err == nil {
				if removeErr := os.Remove(f.stagingPath(job.first)); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
					err = removeErr
				}
			}
			next, nextErr := f.a.NextRound()
			if err == nil {
				err = nextErr
			}
			blockResults <- blockWriteResult{first: job.first, next: next, size: job.size, err: err}
		}
	}()

	var certQueue []certWrite
	var blockQueue []blockWrite
	writesInFlight := 0
	active := 0
	shuttingDown := false
	jobsClosed := false
	ctxDone := ctx.Done()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var reportTicker <-chan time.Time
	if report != nil {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		reportTicker = t.C
	}

	setFailure := func(err error) {
		if err != nil && failure == nil {
			failure = err
			cancel()
			shuttingDown = true
		}
	}
	closeJobs := func() {
		if !jobsClosed {
			close(jobCh)
			jobsClosed = true
		}
	}
	for {
		if ctx.Err() != nil {
			shuttingDown = true
			closeJobs()
		}
		if failure == nil {
			if writesInFlight == 0 {
				latest, err := a.NextRound()
				if err != nil {
					setFailure(err)
				} else if latest > archiveNext {
					archiveNext = latest
					f.mu.Lock()
					f.stats.next = latest
					f.mu.Unlock()
					if latest > acceptNext {
						acceptNext = latest
						f.jobs.dropBelow(latest)
						for first := range held {
							if first < latest {
								bufferedBytes -= segmentSize(held[first])
								delete(held, first)
							}
						}
					}
				}
			}
			for {
				var s stagedSegment
				fromMemory := false
				if direct {
					s, fromMemory = held[acceptNext]
				}
				if !fromMemory {
					if inFlight[acceptNext] {
						break
					}
					var err error
					s, err = f.readStaged(acceptNext)
					if errors.Is(err, fs.ErrNotExist) {
						break
					}
					if err != nil {
						setFailure(err)
						break
					}
				}
				tip, err := f.tipAt(acceptNext)
				if err != nil {
					setFailure(err)
					break
				}
				if acceptNext > 0 && s.FirstBranch != tip {
					f.peers.penalize(s.Peers, penaltyBadChain)
					f.mu.Lock()
					f.stats.rejected++
					f.mu.Unlock()
					if fromMemory {
						bufferedBytes -= segmentSize(s)
						delete(held, acceptNext)
					} else if err := os.Remove(f.stagingPath(acceptNext)); err != nil && !errors.Is(err, fs.ErrNotExist) {
						setFailure(err)
						break
					}
					if !shuttingDown && f.jobs.pushFront(acceptNext) {
						continue
					}
					break
				}
				if f.trusted != nil {
					trustedRound := acceptNext + seg - 1
					if err := f.trusted.checkBlockHash(ctx, trustedRound, s.LastHash); err != nil {
						if errors.Is(err, errTrustedHashMismatch) {
							f.peers.penalize(s.Peers, penaltyBadChain)
							f.mu.Lock()
							f.stats.rejected++
							f.mu.Unlock()
							if fromMemory {
								bufferedBytes -= segmentSize(s)
								delete(held, acceptNext)
							} else if removeErr := os.Remove(f.stagingPath(acceptNext)); removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
								setFailure(removeErr)
								break
							}
						}
						setFailure(err)
						break
					}
				}
				if fromMemory {
					delete(held, acceptNext)
				}
				done := make(chan error, 1)
				cert := certWrite{first: acceptNext, certs: s.Certs, done: done}
				block := blockWrite{first: acceptNext, seg: s, certDone: done, size: segmentSize(s)}
				certQueue = append(certQueue, cert)
				blockQueue = append(blockQueue, block)
				writesInFlight++
				f.tip, f.tipNext = s.LastHash, acceptNext+seg
				acceptNext += seg
			}
		}

		if !shuttingDown && failure == nil {
			for active < workers {
				first, ok := f.jobs.pop(to - min(to, seg))
				if !ok {
					break
				}
				if direct && bufferedBytes >= bufferLimit && first != archiveNext {
					if !f.jobs.pushFront(first) {
						setFailure(errors.New("duplicate segment in fetch queue"))
					}
					break
				}
				jobCh <- first
				inFlight[first] = true
				active++
			}
		}

		if shuttingDown && active == 0 && writesInFlight == 0 {
			break
		}
		if !shuttingDown && active == 0 && f.jobs.len() == 0 && writesInFlight == 0 {
			break
		}

		var certOut chan certWrite
		var nextCert certWrite
		if len(certQueue) > 0 {
			certOut, nextCert = certJobs, certQueue[0]
		}
		var blockOut chan blockWrite
		var nextBlock blockWrite
		if len(blockQueue) > 0 {
			blockOut, nextBlock = blockJobs, blockQueue[0]
		}
		select {
		case certOut <- nextCert:
			certQueue = certQueue[1:]
		case blockOut <- nextBlock:
			blockQueue = blockQueue[1:]
		case result := <-results:
			active--
			delete(inFlight, result.first)
			if result.err != nil {
				if ctx.Err() == nil {
					setFailure(result.err)
				}
				continue
			}
			if result.first < acceptNext {
				if !direct {
					_ = os.Remove(f.stagingPath(result.first))
				}
				continue
			}
			f.mu.Lock()
			f.stats.fetched++
			f.mu.Unlock()
			if direct {
				held[result.first] = result.seg
				bufferedBytes += segmentSize(result.seg)
			}
		case result := <-blockResults:
			writesInFlight--
			if direct {
				bufferedBytes -= result.size
			}
			if result.err != nil {
				setFailure(result.err)
			} else {
				archiveNext = result.next
				f.mu.Lock()
				f.stats.next = result.next
				f.stats.promoted++
				f.mu.Unlock()
			}
		case <-ctxDone:
			shuttingDown = true
			ctxDone = nil
			closeJobs()
		case <-reportTicker:
			report(f.snapshot())
		case <-ticker.C:
		}
	}
	closeJobs()
	workerWG.Wait()
	if direct && failure == nil {
		for first, s := range held {
			if first >= acceptNext {
				if err := f.writeStaged(first, s); err != nil {
					setFailure(err)
					break
				}
			}
		}
	}
	close(certJobs)
	certWG.Wait()
	close(blockJobs)
	blockWG.Wait()
	return f.snapshot(), failure
}

func (f *fetcher) snapshot() fetchStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	stats := f.stats
	stats.blocks, stats.errors, stats.badSegments = f.blocks.Load(), f.errors.Load(), f.badSegments.Load()
	return stats
}

// distinctPeers drops the addresses that resolve to the same host and port as
// an earlier one. Peers limit the connections they accept from one address,
// and a host listed under two names would be given twice the connections.
func distinctPeers(ctx context.Context, addrs []string) []string {
	var distinct []string
	seen := make(map[string]bool)
	for _, addr := range addrs {
		key := addr
		if host, port, err := net.SplitHostPort(addr); err == nil {
			if ips, err := net.DefaultResolver.LookupHost(ctx, host); err == nil && len(ips) > 0 {
				sort.Strings(ips)
				key = net.JoinHostPort(ips[0], port)
			}
		}
		if !seen[key] {
			seen[key] = true
			distinct = append(distinct, addr)
		}
	}
	return distinct
}

// latestRound asks peers for their latest round until one answers.
func latestRound(ctx context.Context, network string, addrs []string) (basics.Round, error) {
	client := &http.Client{Timeout: 15 * time.Second}
	for _, addr := range addrs {
		// A round no peer has yet makes the peer report its latest one.
		url := fmt.Sprintf("http://%s/v1/%s/block/%s", addr, network, strconv.FormatUint(1<<62, 36))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return 0, err
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		resp.Body.Close()
		latest, err := strconv.ParseUint(resp.Header.Get(rpcs.BlockResponseLatestRoundHeader), 10, 64)
		if err == nil && latest > 0 {
			return basics.Round(latest), nil
		}
	}
	return 0, errors.New("no peer reported its latest round; use --to")
}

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
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// A block stream is a sequence of frames:
//
//	type u8, round u64, length u32, payload [length]
//
// Integers are big-endian. Block frames carry consecutive rounds, starting
// with the requested one. The stream always finishes with an end or an error
// frame, so a stream that stops without one was cut off.
const (
	// StreamContentType is the content type of a block stream.
	StreamContentType = "application/x-algorand-block-stream-v1"
	// ResponsesContentType is the content type of a stream of upstream HTTP responses.
	ResponsesContentType = "application/x-algorand-block-responses-v1"

	// FrameBlock carries the encoded block and certificate of its round.
	FrameBlock = 1
	// FrameEnd finishes a stream. Its round is the first one that was not
	// sent, which is lower than requested if the upstreams have not
	// reached the last requested round or the proxy limits the length of
	// a stream. It has no payload.
	FrameEnd = 2
	// FrameError finishes a stream the proxy could not continue. Its round
	// is the one that could not be fetched and its payload is a message.
	FrameError = 3

	frameHeaderSize = 13
)

func writeFrame(w io.Writer, kind byte, round uint64, payload []byte) error {
	var hdr [frameHeaderSize]byte
	hdr[0] = kind
	binary.BigEndian.PutUint64(hdr[1:9], round)
	binary.BigEndian.PutUint32(hdr[9:13], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// StreamError is returned by Stream.Next when the proxy gave up on a round.
type StreamError struct {
	Round   uint64
	Message string
}

func (e *StreamError) Error() string {
	return fmt.Sprintf("block stream stopped at round %d: %s", e.Round, e.Message)
}

// ErrBusy is returned by Client.Stream when the proxy or its upstreams are
// overloaded. The caller should wait RetryAfter before asking again.
type ErrBusy struct {
	RetryAfter time.Duration
	Message    string
}

func (e ErrBusy) Error() string {
	return fmt.Sprintf("block proxy is busy, retry after %v: %s", e.RetryAfter, e.Message)
}

// Client requests block streams from a proxy.
type Client struct {
	// BaseURL is the address of the proxy, such as http://proxy:8080.
	BaseURL string
	// Token is sent as a bearer token if not empty.
	Token string
	// HTTP is the client to use. It must not have a Timeout, which would
	// cut off long streams; nil means http.DefaultClient.
	HTTP *http.Client
}

// Stream requests the blocks of count rounds starting at first. With follow
// set, the stream waits for rounds the network has not reached yet instead
// of finishing, and a count of zero means no limit. The caller must Close
// the Stream.
func (c *Client) Stream(ctx context.Context, genesisID string, first, count uint64, follow bool) (*Stream, error) {
	q := url.Values{"count": {strconv.FormatUint(count, 10)}}
	if follow {
		q.Set("follow", "1")
	}
	u := fmt.Sprintf("%s/v1/%s/blocks/%s?%s", strings.TrimSuffix(c.BaseURL, "/"), url.PathEscape(genesisID), strconv.FormatUint(first, 36), q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	req.Header.Set("Accept", ResponsesContentType)
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			latest, _ := strconv.ParseUint(resp.Header.Get(LatestRoundHeader), 10, 64)
			return nil, ErrNoBlock{Round: first, Latest: latest}
		}
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 300 && resp.StatusCode < 400) {
			retry := 3 * time.Second
			if secs, perr := strconv.Atoi(resp.Header.Get("Retry-After")); perr == nil && secs > 0 {
				retry = time.Duration(secs) * time.Second
			}
			return nil, ErrBusy{RetryAfter: retry, Message: strings.TrimSpace(string(msg))}
		}
		return nil, fmt.Errorf("block stream from %s: %s: %s", c.BaseURL, resp.Status, strings.TrimSpace(string(msg)))
	}
	return &Stream{
		body:      resp.Body,
		r:         bufio.NewReaderSize(resp.Body, 1<<20),
		next:      first,
		genesisID: genesisID,
		responses: strings.EqualFold(strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0]), ResponsesContentType),
	}, nil
}

// Stream reads the blocks of a block stream.
type Stream struct {
	body      io.ReadCloser
	r         *bufio.Reader
	next      uint64
	done      bool
	genesisID string
	responses bool
}

// Next returns the next round and its encoded block and certificate. It
// returns io.EOF after the last block, a *StreamError if the proxy gave up,
// and io.ErrUnexpectedEOF if the stream was cut off.
func (s *Stream) Next() (uint64, []byte, error) {
	if s.done {
		return 0, nil, io.EOF
	}
	if s.responses {
		return s.nextResponse()
	}
	var hdr [frameHeaderSize]byte
	if _, err := io.ReadFull(s.r, hdr[:]); err != nil {
		return 0, nil, unexpectedEOF(err)
	}
	round := binary.BigEndian.Uint64(hdr[1:9])
	length := binary.BigEndian.Uint32(hdr[9:13])
	if length > maxBlockResponse {
		return 0, nil, fmt.Errorf("block stream: frame of %d bytes is too large", length)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(s.r, payload); err != nil {
		return 0, nil, unexpectedEOF(err)
	}
	switch hdr[0] {
	case FrameBlock:
		if round != s.next {
			return 0, nil, fmt.Errorf("block stream: got round %d, want %d", round, s.next)
		}
		s.next++
		return round, payload, nil
	case FrameEnd:
		s.done = true
		return 0, nil, io.EOF
	case FrameError:
		return 0, nil, &StreamError{Round: round, Message: string(payload)}
	default:
		return 0, nil, fmt.Errorf("block stream: unknown frame type %d", hdr[0])
	}
}

func (s *Stream) nextResponse() (uint64, []byte, error) {
	if _, err := s.r.Peek(1); err != nil {
		if errors.Is(err, io.EOF) {
			s.done = true
			return 0, nil, io.EOF
		}
		return 0, nil, err
	}
	resp, err := http.ReadResponse(s.r, &http.Request{Method: http.MethodGet})
	if err != nil {
		if errors.Is(err, io.EOF) {
			s.done = true
			return 0, nil, io.EOF
		}
		return 0, nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		s.done = true
		return 0, nil, io.EOF
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable || (resp.StatusCode >= 300 && resp.StatusCode < 400) {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		retry := 3 * time.Second
		if secs, parseErr := strconv.Atoi(resp.Header.Get("Retry-After")); parseErr == nil && secs > 0 {
			retry = time.Duration(secs) * time.Second
		}
		s.done = true
		return 0, nil, ErrBusy{RetryAfter: retry, Message: strings.TrimSpace(string(msg))}
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		s.done = true
		return 0, nil, fmt.Errorf("block response from upstream: %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBlockResponse+1))
	_ = resp.Body.Close()
	if err != nil {
		s.done = true
		return 0, nil, err
	}
	if len(data) > maxBlockResponse {
		s.done = true
		return 0, nil, fmt.Errorf("block response: body of %d bytes is too large", len(data))
	}
	round, genesisID, err := peekBlock(data)
	if err != nil {
		s.done = true
		return 0, nil, err
	}
	if round != s.next || (genesisID != "" && genesisID != s.genesisID) {
		s.done = true
		return 0, nil, fmt.Errorf("block response: got round %d of %s, want round %d of %s", round, genesisID, s.next, s.genesisID)
	}
	s.next++
	return round, data, nil
}

func unexpectedEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// NextRound returns the round after the last one Next returned, which is
// where to continue from.
func (s *Stream) NextRound() uint64 {
	return s.next
}

// Close ends the stream.
func (s *Stream) Close() error {
	return s.body.Close()
}

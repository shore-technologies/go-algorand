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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
)

var (
	errTrustedNodeBehind      = errors.New("trusted node does not have the block yet")
	errTrustedNodeUnavailable = errors.New("trusted node unavailable")
	errTrustedHashMismatch    = errors.New("block hash differs from trusted node")
)

type trustedBlockVerifier interface {
	checkBlockHash(ctx context.Context, round basics.Round, want bookkeeping.BlockHash) error
}

type trustedNode struct {
	base   *url.URL
	token  string
	client *http.Client
}

func newTrustedNode(baseURL, token string) (*trustedNode, error) {
	base, err := url.ParseRequestURI(baseURL)
	if err != nil || base.Host == "" || (base.Scheme != "http" && base.Scheme != "https") || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, fmt.Errorf("trusted node URL %q must be an http(s) URL without credentials, query, or fragment", baseURL)
	}
	base.Path = strings.TrimRight(base.Path, "/")
	return &trustedNode{
		base:  base,
		token: token,
		client: &http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func loadTrustedNode(baseURL, tokenFile string) (*trustedNode, error) {
	token := ""
	if tokenFile != "" {
		data, err := os.ReadFile(tokenFile)
		if err != nil {
			return nil, fmt.Errorf("reading trusted-node token file: %w", err)
		}
		token = strings.TrimSpace(string(data))
		if token == "" {
			return nil, errors.New("trusted-node token file is empty")
		}
	}
	return newTrustedNode(baseURL, token)
}

func (n *trustedNode) blockHash(ctx context.Context, round basics.Round) (bookkeeping.BlockHash, error) {
	u := *n.base
	u.Path = n.base.Path + fmt.Sprintf("/v2/blocks/%d", round)
	query := u.Query()
	query.Set("format", "msgpack")
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return bookkeeping.BlockHash{}, err
	}
	if n.token != "" {
		req.Header.Set("X-Algo-API-Token", n.token)
	}
	resp, err := n.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return bookkeeping.BlockHash{}, ctx.Err()
		}
		return bookkeeping.BlockHash{}, fmt.Errorf("%w: %v", errTrustedNodeUnavailable, err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return bookkeeping.BlockHash{}, fmt.Errorf("%w: round %d", errTrustedNodeBehind, round)
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError:
		return bookkeeping.BlockHash{}, fmt.Errorf("%w: %s", errTrustedNodeUnavailable, resp.Status)
	case resp.StatusCode != http.StatusOK:
		return bookkeeping.BlockHash{}, fmt.Errorf("trusted node returned %s for round %d", resp.Status, round)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBlockResponse+1))
	if err != nil {
		return bookkeeping.BlockHash{}, fmt.Errorf("%w: reading block %d: %v", errTrustedNodeUnavailable, round, err)
	}
	if len(body) > maxBlockResponse {
		return bookkeeping.BlockHash{}, fmt.Errorf("trusted node block %d exceeds %d bytes", round, maxBlockResponse)
	}
	var bc rpcs.EncodedBlockCert
	if err = protocol.Decode(body, &bc); err != nil {
		return bookkeeping.BlockHash{}, fmt.Errorf("decoding trusted node block %d: %w", round, err)
	}
	if bc.Block.Round() != round {
		return bookkeeping.BlockHash{}, fmt.Errorf("trusted node returned block %d for round %d", bc.Block.Round(), round)
	}
	return bc.Block.Hash(), nil
}

func (n *trustedNode) latestRound(ctx context.Context) (basics.Round, error) {
	u := *n.base
	u.Path = n.base.Path + "/v2/status"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	if n.token != "" {
		req.Header.Set("X-Algo-API-Token", n.token)
	}
	resp, err := n.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("%w: %v", errTrustedNodeUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError {
		return 0, fmt.Errorf("%w: %s", errTrustedNodeUnavailable, resp.Status)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("trusted node returned %s for /v2/status", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, fmt.Errorf("%w: reading /v2/status: %v", errTrustedNodeUnavailable, err)
	}
	var status struct {
		LastRound *uint64 `json:"last-round"`
	}
	if err = json.Unmarshal(body, &status); err != nil {
		return 0, fmt.Errorf("decoding trusted node /v2/status: %w", err)
	}
	if status.LastRound == nil {
		return 0, errors.New("trusted node /v2/status has no last-round")
	}
	return basics.Round(*status.LastRound), nil
}

func (n *trustedNode) checkBlockHash(ctx context.Context, round basics.Round, want bookkeeping.BlockHash) error {
	for {
		got, err := n.blockHash(ctx, round)
		if err == nil {
			if got != want {
				return fmt.Errorf("%w at round %d: archive %x, node %x", errTrustedHashMismatch, round, want, got)
			}
			return nil
		}
		if !errors.Is(err, errTrustedNodeBehind) && !errors.Is(err, errTrustedNodeUnavailable) {
			return err
		}
		fmt.Printf("waiting for trusted node block %d: %v\n", round, err)
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}

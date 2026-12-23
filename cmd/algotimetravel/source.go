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
	"strings"
	"time"

	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
)

const maxBlockResponse = 64 << 20

var (
	errSourceBehind      = errors.New("trusted node does not have the requested block yet")
	errSourceUnavailable = errors.New("trusted node unavailable")
	errInvalidBlock      = errors.New("trusted node returned a block the ledger rejected")
)

type blockSource interface {
	// genesis returns the trusted node's genesis ID and genesis hash.
	genesis(context.Context) (string, crypto.Digest, error)
	latestRound(context.Context) (basics.Round, error)
	blockCert(context.Context, basics.Round) (rpcs.EncodedBlockCert, error)
}

type trustedNode struct {
	base   *url.URL
	token  string
	client *http.Client
}

func newTrustedNode(baseURL, token string) (*trustedNode, error) {
	base, err := url.Parse(baseURL)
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

func (n *trustedNode) request(ctx context.Context, endpoint string, limit int64) ([]byte, error) {
	u := *n.base
	u.Path = n.base.Path + endpoint
	return n.requestURL(ctx, &u, limit)
}

func (n *trustedNode) requestURL(ctx context.Context, u *url.URL, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	if n.token != "" {
		req.Header.Set("X-Algo-API-Token", n.token)
	}
	resp, err := n.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: %v", errSourceUnavailable, err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, errSourceBehind
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError:
		return nil, fmt.Errorf("%w: %s", errSourceUnavailable, resp.Status)
	case resp.StatusCode != http.StatusOK:
		return nil, fmt.Errorf("trusted node returned %s for %s", resp.Status, u.Path)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("%w: reading %s: %v", errSourceUnavailable, u.Path, err)
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("trusted node response for %s exceeds %d bytes", u.Path, limit)
	}
	return body, nil
}

// genesis reads the node's genesis.json. The hash is computed from it rather
// than read from block 0, which a node that prunes archived blocks no longer
// holds.
func (n *trustedNode) genesis(ctx context.Context) (string, crypto.Digest, error) {
	body, err := n.request(ctx, "/genesis", 16<<20)
	if err != nil {
		return "", crypto.Digest{}, err
	}
	var genesis bookkeeping.Genesis
	if err = protocol.DecodeJSON(body, &genesis); err != nil {
		return "", crypto.Digest{}, fmt.Errorf("decoding trusted node genesis: %w", err)
	}
	if genesis.Network == "" || genesis.SchemaID == "" {
		return "", crypto.Digest{}, errors.New("trusted node genesis response has no network or id")
	}
	return genesis.ID(), genesis.Hash(), nil
}

func (n *trustedNode) latestRound(ctx context.Context) (basics.Round, error) {
	body, err := n.request(ctx, "/v2/status", 1<<20)
	if err != nil {
		return 0, err
	}
	var status struct {
		LastRound *uint64 `json:"last-round"`
	}
	if err = json.Unmarshal(body, &status); err != nil {
		return 0, fmt.Errorf("decoding trusted node status: %w", err)
	}
	if status.LastRound == nil {
		return 0, errors.New("trusted node status has no last-round")
	}
	return basics.Round(*status.LastRound), nil
}

func (n *trustedNode) blockCert(ctx context.Context, round basics.Round) (rpcs.EncodedBlockCert, error) {
	u := *n.base
	u.Path = n.base.Path + fmt.Sprintf("/v2/blocks/%d", round)
	query := u.Query()
	query.Set("format", "msgpack")
	u.RawQuery = query.Encode()
	body, err := n.requestURL(ctx, &u, maxBlockResponse)
	if err != nil {
		return rpcs.EncodedBlockCert{}, err
	}
	var blockCert rpcs.EncodedBlockCert
	if err = protocol.Decode(body, &blockCert); err != nil {
		return rpcs.EncodedBlockCert{}, fmt.Errorf("decoding trusted node block %d: %w", round, err)
	}
	if blockCert.Block.Round() != round {
		return rpcs.EncodedBlockCert{}, fmt.Errorf("trusted node returned block %d for requested round %d", blockCert.Block.Round(), round)
	}
	return blockCert, nil
}

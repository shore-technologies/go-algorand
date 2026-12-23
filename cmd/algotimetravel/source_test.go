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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
)

func TestTrustedNodeFetchesEncodedBlockWithTokenAndBasePath(t *testing.T) {
	block := bookkeeping.Block{BlockHeader: bookkeeping.BlockHeader{Round: 42}}
	encoded := protocol.Encode(&rpcs.EncodedBlockCert{Block: block})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/node/v2/blocks/42" || r.URL.Query().Get("format") != "msgpack" {
			t.Errorf("unexpected request URL: %s", r.URL.String())
		}
		if got := r.Header.Get("X-Algo-API-Token"); got != "test-token" {
			t.Errorf("unexpected API token: %q", got)
		}
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	node, err := newTrustedNode(server.URL+"/node/", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	got, err := node.blockCert(context.Background(), basics.Round(42))
	if err != nil {
		t.Fatal(err)
	}
	if got.Block.Round() != 42 {
		t.Fatalf("got block round %d, want 42", got.Block.Round())
	}
}

func TestTrustedNodeRejectsWrongBlockRound(t *testing.T) {
	encoded := protocol.Encode(&rpcs.EncodedBlockCert{Block: bookkeeping.Block{BlockHeader: bookkeeping.BlockHeader{Round: 2}}})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	node, err := newTrustedNode(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = node.blockCert(context.Background(), basics.Round(3)); err == nil {
		t.Fatal("expected mismatched block round to be rejected")
	}
}

func TestTrustedNodeReadsStatusAndGenesisIdentity(t *testing.T) {
	// The node serves only genesis.json and its status: a node behind a
	// block archive no longer holds block 0.
	genesis := bookkeeping.Genesis{SchemaID: "v1.0", Network: "testnet", Proto: protocol.ConsensusCurrentVersion, FeeSink: basics.Address{1}.String(), RewardsPool: basics.Address{2}.String()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/genesis":
			_, _ = w.Write(protocol.EncodeJSON(genesis))
		case "/v2/status":
			_, _ = w.Write([]byte(`{"last-round":123}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	node, err := newTrustedNode(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	id, hash, err := node.genesis(context.Background())
	if err != nil || id != "testnet-v1.0" || hash != genesis.Hash() {
		t.Fatalf("genesis = %q %v, err = %v", id, hash, err)
	}
	round, err := node.latestRound(context.Background())
	if err != nil || round != 123 {
		t.Fatalf("latest round = %d, err = %v", round, err)
	}
}

func TestTrustedNodeRejectsUnsafeURL(t *testing.T) {
	for _, value := range []string{
		"file:///tmp/node",
		"http://user:password@node",
		"http://node/path?token=secret",
		"http://node/path#fragment",
	} {
		if _, err := newTrustedNode(value, ""); err == nil {
			t.Errorf("newTrustedNode(%q) succeeded", value)
		}
	}
}

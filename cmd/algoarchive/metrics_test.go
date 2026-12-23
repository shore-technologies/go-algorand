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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/test/partitiontest"
)

func TestArchiveMetricsReportsLagFromTrustedNode(t *testing.T) {
	partitiontest.PartitionTest(t)
	t.Parallel()

	chain := makeChain(t, 10, 0)
	encodedBlocks := make([][]byte, len(chain))
	for i := range chain {
		encodedBlocks[i] = protocol.Encode(&chain[i].block)
	}
	archive, err := blockarchive.Open(blockarchive.NewFSStore(t.TempDir()), blockarchive.Options{
		Network:       "testnet-v1.0",
		Create:        true,
		SegmentRounds: 10,
	})
	require.NoError(t, err)
	err = archive.PutBlocks(0, encodedBlocks)
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/status" || r.Header.Get("X-Algo-API-Token") != "server-token" {
			http.Error(w, "unexpected status request", http.StatusUnauthorized)
			return
		}
		_, _ = fmt.Fprint(w, `{"last-round":12}`)
	}))
	t.Cleanup(server.Close)
	node, err := newTrustedNode(server.URL, "server-token")
	require.NoError(t, err)
	metrics := newArchiveMetrics("testnet-v1.0")
	metrics.refresh(context.Background(), archive, node)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	body := response.Body.String()
	require.Contains(t, body, `terrarium_chain_archive_node_round{network="testnet-v1.0"} 12`)
	require.Contains(t, body, `terrarium_chain_archive_writer_next_round{network="testnet-v1.0"} 10`)
	require.Contains(t, body, `terrarium_chain_archive_writer_lag_rounds{network="testnet-v1.0"} 3`)
	require.Contains(t, body, `terrarium_chain_archive_writer_check_success{network="testnet-v1.0"} 1`)
	require.NotContains(t, body, "server-token")
}

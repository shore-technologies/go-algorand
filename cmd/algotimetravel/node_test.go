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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/daemon/algod/api/server/lib"
	"github.com/algorand/go-algorand/data/transactions"
)

func TestAPIProtectsNodeRoutesAndLeavesReadinessPublic(t *testing.T) {
	api := newAPI("api-token", &apiNode{}, make(chan struct{}), func() bool { return true })

	recorder := httptest.NewRecorder()
	api.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v2/status", nil))
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status code = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}

	recorder = httptest.NewRecorder()
	api.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("readiness status code = %d, want %d", recorder.Code, http.StatusOK)
	}
}

// Clients read /genesis and /versions before /v2, as they do from algod.
func TestAPIServesGenesisAndVersions(t *testing.T) {
	lib.GenesisJSONText = `{"network":"test","id":"v1"}`
	t.Cleanup(func() { lib.GenesisJSONText = "" })
	nodeAPI := &apiNode{genesisID: "test-v1", genesisHash: crypto.Digest{7}}
	api := newAPI("api-token", nodeAPI, make(chan struct{}), func() bool { return true })

	recorder := httptest.NewRecorder()
	api.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/genesis", nil))
	if recorder.Code != http.StatusOK || recorder.Body.String() != lib.GenesisJSONText {
		t.Fatalf("GET /genesis = %d %q", recorder.Code, recorder.Body.String())
	}

	recorder = httptest.NewRecorder()
	api.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/versions", nil))
	var versions struct {
		GenesisID   string `json:"genesis_id"`
		GenesisHash []byte `json:"genesis_hash_b64"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &versions); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || versions.GenesisID != "test-v1" || len(versions.GenesisHash) != 32 || versions.GenesisHash[0] != 7 {
		t.Fatalf("GET /versions = %d %s", recorder.Code, recorder.Body.String())
	}
}

func TestAPIRejectsTransactionSubmission(t *testing.T) {
	api := &apiNode{}
	if err := api.BroadcastSignedTxGroup([]transactions.SignedTxn{{}}); err != errReadOnly {
		t.Fatalf("broadcast error = %v, want %v", err, errReadOnly)
	}
	if err := api.AsyncBroadcastSignedTxGroup([]transactions.SignedTxn{{}}); err != errReadOnly {
		t.Fatalf("async broadcast error = %v, want %v", err, errReadOnly)
	}
}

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
	"crypto/subtle"
	"errors"
	"net/http"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"golang.org/x/sync/semaphore"

	"github.com/algorand/go-algorand/config"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/daemon/algod/api/server/common"
	"github.com/algorand/go-algorand/daemon/algod/api/server/lib"
	"github.com/algorand/go-algorand/daemon/algod/api/server/v2"
	"github.com/algorand/go-algorand/daemon/algod/api/server/v2/generated/nonparticipating/public"
	"github.com/algorand/go-algorand/daemon/algod/api/server/v2/generated/timetravel"
	"github.com/algorand/go-algorand/data"
	"github.com/algorand/go-algorand/data/account"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/transactions"
	"github.com/algorand/go-algorand/ledger/simulation"
	"github.com/algorand/go-algorand/logging"
	"github.com/algorand/go-algorand/network"
	"github.com/algorand/go-algorand/node"
)

var errReadOnly = errors.New("time travel service is read-only")

type apiNode struct {
	ledger      *data.Ledger
	config      config.Local
	genesisID   string
	genesisHash crypto.Digest
	ready       func() bool
}

func (n *apiNode) LedgerForAPI() v2.LedgerForAPI { return n.ledger }

func (n *apiNode) Status() (node.StatusReport, error) {
	round := n.ledger.Latest()
	hdr, err := n.ledger.BlockHdr(round)
	if err != nil {
		return node.StatusReport{}, err
	}
	return node.StatusReport{
		LastRound:             round,
		LastVersion:           hdr.CurrentProtocol,
		HasSyncedSinceStartup: n.ready != nil && n.ready(),
	}, nil
}

func (n *apiNode) GenesisID() string                        { return n.genesisID }
func (n *apiNode) GenesisHash() crypto.Digest               { return n.genesisHash }
func (n *apiNode) Config() config.Local                     { return n.config }
func (n *apiNode) GetSyncRound() basics.Round               { return n.ledger.Latest() }
func (n *apiNode) UnsetSyncRound()                          {}
func (n *apiNode) GetBlockTimeStampOffset() (*int64, error) { return nil, nil }

func (n *apiNode) Simulate(request simulation.Request) (simulation.Result, error) {
	simulator := simulation.MakeSimulator(n.ledger, n.config.EnableDeveloperAPI)
	return simulator.Simulate(request)
}

func (n *apiNode) SuggestedFee() basics.MicroAlgos {
	params, err := n.ledger.ConsensusParams(n.ledger.Latest())
	if err != nil {
		return basics.MicroAlgos{}
	}
	return basics.MicroAlgos{Raw: params.MinTxnFee}
}

func (n *apiNode) BroadcastSignedTxGroup([]transactions.SignedTxn) error { return errReadOnly }
func (n *apiNode) AsyncBroadcastSignedTxGroup([]transactions.SignedTxn) error {
	return errReadOnly
}
func (n *apiNode) GetPeers() ([]network.Peer, []network.Peer, error) {
	return nil, nil, nil
}
func (n *apiNode) GetPendingTransaction(transactions.Txid) (node.TxnWithStatus, bool) {
	return node.TxnWithStatus{}, false
}
func (n *apiNode) GetPendingTxnsFromPool() ([]transactions.SignedTxn, error) {
	return nil, errReadOnly
}
func (n *apiNode) StartCatchup(string) error { return errReadOnly }
func (n *apiNode) AbortCatchup(string) error { return errReadOnly }
func (n *apiNode) InstallParticipationKey([]byte) (account.ParticipationID, error) {
	return account.ParticipationID{}, errReadOnly
}
func (n *apiNode) ListParticipationKeys() ([]account.ParticipationRecord, error) {
	return nil, errReadOnly
}
func (n *apiNode) GetParticipationKey(account.ParticipationID) (account.ParticipationRecord, error) {
	return account.ParticipationRecord{}, errReadOnly
}
func (n *apiNode) RemoveParticipationKey(account.ParticipationID) error { return errReadOnly }
func (n *apiNode) AppendParticipationKeys(account.ParticipationID, account.StateProofKeys) error {
	return errReadOnly
}
func (n *apiNode) SetSyncRound(basics.Round) error     { return errReadOnly }
func (n *apiNode) SetBlockTimeStampOffset(int64) error { return errReadOnly }

func newAPI(token string, nodeAPI *apiNode, shutdown <-chan struct{}, ready func() bool) *echo.Echo {
	e := echo.New()
	e.HideBanner = true
	e.Use(middleware.Recover(), middleware.BodyLimit("10MB"))
	auth := func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(ctx echo.Context) error {
			provided := ctx.Request().Header.Get("X-Algo-API-Token")
			if provided == "" || subtle.ConstantTimeCompare([]byte(provided), []byte(token)) != 1 {
				return echo.NewHTTPError(http.StatusUnauthorized, "invalid API token")
			}
			return next(ctx)
		}
	}
	handlers := &v2.Handlers{
		Node:          nodeAPI,
		Log:           logging.Base(),
		Shutdown:      shutdown,
		KeygenLimiter: semaphore.NewWeighted(1),
	}
	public.RegisterHandlers(e, handlers, auth)
	timetravel.RegisterHandlers(e, handlers, auth)
	// The unauthenticated routes algod serves beside /v2: /genesis,
	// /versions, /health, /ready and /swagger.json.
	reqCtx := lib.ReqContext{Node: nodeAPI, Log: handlers.Log, Shutdown: shutdown}
	for _, route := range common.Routes {
		handler := route.HandlerFunc
		r := e.Add(route.Method, route.Path, func(ctx echo.Context) error {
			handler(reqCtx, ctx)
			return nil
		})
		r.Name = route.Name
	}
	e.GET("/health/ready", func(ctx echo.Context) error {
		if !ready() {
			return echo.NewHTTPError(http.StatusServiceUnavailable, "time travel ledger is syncing")
		}
		return ctx.NoContent(http.StatusOK)
	})
	return e
}

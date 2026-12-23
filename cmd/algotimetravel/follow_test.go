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
	"errors"
	"testing"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/ledgercore"
	"github.com/algorand/go-algorand/rpcs"
	"github.com/algorand/go-algorand/util/execpool"
)

type testSource struct {
	tip    basics.Round
	blocks map[basics.Round]rpcs.EncodedBlockCert
	err    error
}

func (s *testSource) genesis(context.Context) (string, crypto.Digest, error) {
	return "test-v1", crypto.Digest{}, nil
}

func (s *testSource) latestRound(context.Context) (basics.Round, error) {
	return s.tip, s.err
}

func (s *testSource) blockCert(_ context.Context, round basics.Round) (rpcs.EncodedBlockCert, error) {
	if s.err != nil {
		return rpcs.EncodedBlockCert{}, s.err
	}
	block, ok := s.blocks[round]
	if !ok {
		return rpcs.EncodedBlockCert{}, errSourceBehind
	}
	return block, nil
}

type testLedger struct {
	latest      basics.Round
	commits     []basics.Round
	validateErr error
}

func (l *testLedger) Latest() basics.Round { return l.latest }

func (l *testLedger) Validate(_ context.Context, block bookkeeping.Block, _ execpool.BacklogPool) (*ledgercore.ValidatedBlock, error) {
	if l.validateErr != nil {
		return nil, l.validateErr
	}
	if block.Round() != l.latest+1 {
		return nil, errors.New("non-consecutive block")
	}
	validated := ledgercore.MakeValidatedBlock(block, ledgercore.StateDelta{})
	return &validated, nil
}

func (l *testLedger) AddValidatedBlock(block ledgercore.ValidatedBlock, _ agreement.Certificate) error {
	l.latest = block.Block().Round()
	return nil
}

func (l *testLedger) WaitForCommit(round basics.Round) { l.commits = append(l.commits, round) }

func TestBlockFollowerCommitsConsecutiveBlocks(t *testing.T) {
	blocks := make(map[basics.Round]rpcs.EncodedBlockCert)
	for round := basics.Round(1); round <= 3; round++ {
		blocks[round] = rpcs.EncodedBlockCert{Block: bookkeeping.Block{BlockHeader: bookkeeping.BlockHeader{Round: round}}}
	}
	ledger := &testLedger{}
	follower := &blockFollower{ledger: ledger, source: &testSource{tip: 3, blocks: blocks}}
	if err := follower.syncToTip(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ledger.latest != 3 {
		t.Fatalf("latest round = %d, want 3", ledger.latest)
	}
	if len(ledger.commits) != 3 || ledger.commits[0] != 1 || ledger.commits[2] != 3 {
		t.Fatalf("committed rounds = %v", ledger.commits)
	}
}

func TestBlockFollowerStopsOnInvalidBlockWithoutAdvancing(t *testing.T) {
	blocks := map[basics.Round]rpcs.EncodedBlockCert{
		1: {Block: bookkeeping.Block{BlockHeader: bookkeeping.BlockHeader{Round: 2}}},
	}
	ledger := &testLedger{}
	follower := &blockFollower{ledger: ledger, source: &testSource{tip: 1, blocks: blocks}}
	if err := follower.syncToTip(context.Background()); !errors.Is(err, errInvalidBlock) {
		t.Fatalf("syncToTip error = %v, want invalid-block error", err)
	}
	if ledger.latest != 0 || len(ledger.commits) != 0 {
		t.Fatalf("ledger advanced to %d with commits %v", ledger.latest, ledger.commits)
	}
}

func TestBlockFollowerLeavesStateUnchangedWhenSourceIsUnavailable(t *testing.T) {
	ledger := &testLedger{}
	follower := &blockFollower{ledger: ledger, source: &testSource{err: errSourceUnavailable}}
	if err := follower.syncToTip(context.Background()); !errors.Is(err, errSourceUnavailable) {
		t.Fatalf("syncToTip error = %v, want source-unavailable error", err)
	}
	if ledger.latest != 0 || len(ledger.commits) != 0 {
		t.Fatalf("ledger advanced to %d with commits %v", ledger.latest, ledger.commits)
	}
}

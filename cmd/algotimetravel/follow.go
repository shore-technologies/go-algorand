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
	"fmt"
	"time"

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/ledgercore"
	"github.com/algorand/go-algorand/logging"
	"github.com/algorand/go-algorand/util/execpool"
)

type blockLedger interface {
	Latest() basics.Round
	Validate(context.Context, bookkeeping.Block, execpool.BacklogPool) (*ledgercore.ValidatedBlock, error)
	AddValidatedBlock(ledgercore.ValidatedBlock, agreement.Certificate) error
	WaitForCommit(basics.Round)
}

type blockFollower struct {
	ledger       blockLedger
	source       blockSource
	verification execpool.BacklogPool
	log          logging.Logger
}

func (f *blockFollower) syncToTip(ctx context.Context) error {
	tip, err := f.source.latestRound(ctx)
	if err != nil {
		return err
	}
	for next := f.ledger.Latest(); next < tip; {
		next++
		blockCert, blockErr := f.source.blockCert(ctx, next)
		if blockErr != nil {
			return blockErr
		}
		validated, validateErr := f.ledger.Validate(ctx, blockCert.Block, f.verification)
		if validateErr != nil {
			return fmt.Errorf("%w at round %d: %v", errInvalidBlock, next, validateErr)
		}
		if addErr := f.ledger.AddValidatedBlock(*validated, blockCert.Certificate); addErr != nil {
			return fmt.Errorf("%w at round %d: adding block: %v", errInvalidBlock, next, addErr)
		}
		f.ledger.WaitForCommit(next)
	}
	return nil
}

func (f *blockFollower) run(ctx context.Context, interval time.Duration, setReady func(bool)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		err := f.syncToTip(ctx)
		if err != nil {
			setReady(false)
			if errors.Is(err, errInvalidBlock) {
				return err
			}
			f.log.Warnf("waiting for trusted node: %v", err)
		} else {
			setReady(true)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

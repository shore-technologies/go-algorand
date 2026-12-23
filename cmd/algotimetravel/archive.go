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

	"github.com/algorand/go-algorand/agreement"
	"github.com/algorand/go-algorand/crypto"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/data/bookkeeping"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	"github.com/algorand/go-algorand/protocol"
	"github.com/algorand/go-algorand/rpcs"
)

// archiveSource reads blocks and certificates from the block archive. The
// archive trails the tip by up to a segment, and the trusted node prunes
// the rounds the archive holds, so the two overlap only briefly: a round is
// read from the archive if it has it, else from the node (chainedSource).
// The archive's segments were published by algoarchive after checking them
// against our own node, so they are as trusted as the node.
type archiveSource struct {
	archive *blockarchive.Archive
}

func openArchiveSource(path, genesisID string, genesisHash crypto.Digest) (*archiveSource, error) {
	archive, err := blockarchive.Open(blockarchive.NewFSStore(path), blockarchive.Options{Network: genesisID})
	if err != nil {
		return nil, fmt.Errorf("opening block archive %s: %w", path, err)
	}
	s := &archiveSource{archive: archive}
	next, err := archive.NextRound()
	if err != nil {
		return nil, fmt.Errorf("reading block archive %s tip: %w", path, err)
	}
	if next == 0 {
		return nil, fmt.Errorf("block archive %s has no complete segments", path)
	}
	// every block names the genesis hash in its header
	first, err := s.block(0)
	if err != nil {
		return nil, fmt.Errorf("block archive %s has no genesis block: %w", path, err)
	}
	if first.GenesisHash() != genesisHash {
		return nil, fmt.Errorf("block archive %s belongs to a different network (genesis hash %v)", path, first.GenesisHash())
	}
	return s, nil
}

func (s *archiveSource) genesis(context.Context) (string, crypto.Digest, error) {
	first, err := s.block(0)
	if err != nil {
		return "", crypto.Digest{}, err
	}
	return first.GenesisID(), first.GenesisHash(), nil
}

// latestRound is the last round of the archive's last complete segment.
func (s *archiveSource) latestRound(context.Context) (basics.Round, error) {
	next, err := s.archive.NextRound()
	if err != nil {
		return 0, fmt.Errorf("%w: reading block archive tip: %v", errSourceUnavailable, err)
	}
	if next == 0 {
		return 0, errSourceBehind
	}
	return next - 1, nil
}

func (s *archiveSource) block(round basics.Round) (bookkeeping.Block, error) {
	data, err := s.archive.Block(round)
	if err != nil {
		return bookkeeping.Block{}, err
	}
	var block bookkeeping.Block
	if err = protocol.Decode(data, &block); err != nil {
		return bookkeeping.Block{}, fmt.Errorf("decoding round %d: %w", round, err)
	}
	if block.Round() != round {
		return bookkeeping.Block{}, fmt.Errorf("archive round %d contains block %d", round, block.Round())
	}
	return block, nil
}

func (s *archiveSource) blockCert(ctx context.Context, round basics.Round) (rpcs.EncodedBlockCert, error) {
	tip, err := s.latestRound(ctx)
	if err != nil {
		return rpcs.EncodedBlockCert{}, err
	}
	if round > tip {
		return rpcs.EncodedBlockCert{}, errSourceBehind
	}
	block, err := s.block(round)
	if err != nil {
		return rpcs.EncodedBlockCert{}, fmt.Errorf("%w: reading archive round %d: %v", errSourceUnavailable, round, err)
	}
	if round == 0 {
		return rpcs.EncodedBlockCert{Block: block}, nil
	}
	certificates, err := s.archive.Certs(round)
	if err != nil {
		return rpcs.EncodedBlockCert{}, fmt.Errorf("%w: reading archive certificate for round %d: %v", errSourceUnavailable, round, err)
	}
	for _, data := range certificates {
		var cert agreement.Certificate
		if protocol.Decode(data, &cert) == nil && cert.Round == round && cert.Proposal.BlockDigest == block.Digest() {
			return rpcs.EncodedBlockCert{Block: block, Certificate: cert}, nil
		}
	}
	return rpcs.EncodedBlockCert{}, fmt.Errorf("%w at round %d: block archive has no certificate matching the block", errInvalidBlock, round)
}

// chainedSource reads from the first source that has a round: the archive,
// then the trusted node. latestRound is the furthest of the two, so a round
// the node has pruned because the archive holds it is still reachable.
type chainedSource struct {
	sources []blockSource
}

func (c *chainedSource) genesis(ctx context.Context) (string, crypto.Digest, error) {
	// the node is the authority on the network; the archive was checked
	// against the genesis hash when opened
	return c.sources[len(c.sources)-1].genesis(ctx)
}

func (c *chainedSource) latestRound(ctx context.Context) (basics.Round, error) {
	var tip basics.Round
	var found bool
	var firstErr error
	for _, s := range c.sources {
		r, err := s.latestRound(ctx)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		found = true
		tip = max(tip, r)
	}
	if !found {
		return 0, firstErr
	}
	return tip, nil
}

func (c *chainedSource) blockCert(ctx context.Context, round basics.Round) (rpcs.EncodedBlockCert, error) {
	var lastErr error
	for _, s := range c.sources {
		bc, err := s.blockCert(ctx, round)
		if err == nil {
			return bc, nil
		}
		if errors.Is(err, errInvalidBlock) {
			return rpcs.EncodedBlockCert{}, err
		}
		lastErr = err
	}
	return rpcs.EncodedBlockCert{}, lastErr
}

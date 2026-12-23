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

// algoarchive maintains a shared block archive: it imports the blocks and
// certificates of existing block databases and checks archives.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/algorand/go-algorand/config"
	"github.com/algorand/go-algorand/data/basics"
	"github.com/algorand/go-algorand/ledger/store/blockarchive"
	toolsnet "github.com/algorand/go-algorand/tools/network"
	"github.com/algorand/go-algorand/util/db"
)

var (
	archiveDir     string
	consensusDir   string
	network        string
	segmentRounds  uint64
	startRound     uint64
	genesisFile    string
	readOnlySource bool

	peerAddrs        []string
	bootstrapDomains []string
	fromRound        uint64
	toRound          uint64
	workers          int
	perPeer          int
	peerRate         int
	bufferMB         int
	shardSpec        string
	trustedNodeURL   string
	trustedNodeToken string
	metricsListen    string
)

var rootCmd = &cobra.Command{
	Use:   "algoarchive",
	Short: "Block archive utility",
	Long:  "Import existing block databases into a shared block archive, and check archives.",
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		limitMemoryToCgroup()
		if consensusDir == "" {
			return nil
		}
		// A private network may run a protocol this binary does not know.
		// Its nodes read it from consensus.json in their data directory.
		if _, err := os.Stat(filepath.Join(consensusDir, config.ConfigurableConsensusProtocolsFilename)); err != nil {
			return err
		}
		return config.LoadConfigurableConsensusProtocols(consensusDir)
	},
}

var importCmd = &cobra.Command{
	Use:   "import <ledger.block.sqlite>",
	Short: "Add the blocks and certificates of a block database to the archive",
	Long: `Add the blocks and certificates of a block database to the archive.

By default, the node owning the database must be stopped. --read-only-source
opens a live SQLite database without writing to it. If --genesis-file is set,
the source must contain round zero and its genesis ID and hash must match the
file. Every block is checked against the hash of its predecessor before it is
stored. Blocks the archive already holds are compared, and missing certificates
are added. Only whole segments are imported; the newest rounds that do not fill
a segment are left out.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if _, err := os.Stat(args[0]); err != nil {
			return err
		}
		src, err := db.MakeAccessor(args[0], readOnlySource, false)
		if err != nil {
			return err
		}
		defer src.Close()
		importNetwork := network
		if genesisFile != "" {
			importNetwork, err = verifyBlockDBGenesis(src, genesisFile, network)
			if err != nil {
				return err
			}
		}
		began, last := time.Now(), time.Now()
		report := func(next basics.Round) {
			if time.Since(last) >= 30*time.Second {
				last = time.Now()
				fmt.Printf("%s: imported up to round %d\n", time.Since(began).Round(time.Second), next-1)
			}
		}
		stats, err := importDB(blockarchive.NewFSStore(archiveDir), src, importNetwork, segmentRounds, basics.Round(startRound), report)
		fmt.Printf("imported rounds %d-%d: %d new block segments, %d already archived, %d certificates added\n",
			stats.first, stats.next, stats.newSegments, stats.knownSegments, stats.certsAdded)
		if stats.skippedHead+stats.skippedTail > 0 {
			fmt.Printf("left out %d rounds before and %d rounds after, which do not fill a segment\n", stats.skippedHead, stats.skippedTail)
		}
		if stats.unanchored {
			fmt.Printf("warning: the archive does not hold round %d, so the first imported block was not checked against its predecessor\n", stats.first-1)
		}
		return err
	},
}

var verifyCmd = &cobra.Command{
	Use:   "verify",
	Short: "Check every block and certificate in the archive",
	Long: `Check every block and certificate in the archive.

Each segment is checked for corruption. Each block must name the hash of its
predecessor and match the transaction commitment in its header, and each
certificate must be for the block of its round. Vote signatures in the
certificates are not checked.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		a, err := blockarchive.Open(blockarchive.NewFSStore(archiveDir), blockarchive.Options{Network: network})
		if err != nil {
			return err
		}
		stats, err := verifyArchive(a)
		fmt.Printf("network %s: checked %d blocks and %d certificates; %d rounds have more than one certificate\n",
			a.Network(), stats.blocks, stats.certs, stats.multiCertRounds)
		return err
	},
}

var metricsCmd = &cobra.Command{
	Use:   "metrics",
	Short: "Expose archive lag metrics for Prometheus",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if network == "" {
			return errors.New("--network is required")
		}
		if trustedNodeURL == "" {
			return errors.New("--trusted-node is required")
		}
		archive, err := blockarchive.Open(blockarchive.NewFSStore(archiveDir), blockarchive.Options{Network: network})
		if err != nil {
			return err
		}
		trusted, err := loadTrustedNode(trustedNodeURL, trustedNodeToken)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return serveArchiveMetrics(ctx, metricsListen, archive, trusted, network)
	},
}

var fetchCmd = &cobra.Command{
	Use:   "fetch",
	Short: "Download the blocks the archive is missing from many peers at once",
	Long: `Download the blocks the archive is missing from many peers at once.

Segments are downloaded in parallel and in any order. In a single-shard run
starting at the archive tip, they are kept in a bounded memory buffer; other
runs use a staging directory inside the archive. A segment is added only if
its first block names the hash of the previous segment's last block. A segment
that does not is dropped, the peers that served it are set aside, and it is
downloaded again. Before any segment is added, its final block hash is checked
against the configured trusted algod. If that node is down or has not reached
the round yet, the command waits; if the hashes differ, the segment is discarded
and the command stops. The archive must hold blocks from a trusted source, such
as an imported database, for the link check to start from.

The command can be run on several machines sharing the archive, each with a
different --shard. Run it again to continue after an interruption.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if network == "" {
			return errors.New("--network is required")
		}
		if trustedNodeURL == "" {
			return errors.New("--trusted-node is required")
		}
		a, err := blockarchive.Open(blockarchive.NewFSStore(archiveDir), blockarchive.Options{Network: network, Create: true, SegmentRounds: segmentRounds})
		if err != nil {
			return err
		}
		var shard, shards = 0, 1
		if shardSpec != "" {
			if _, err = fmt.Sscanf(shardSpec, "%d/%d", &shard, &shards); err != nil || shards < 1 || shard < 0 || shard >= shards {
				return fmt.Errorf("--shard %q is not of the form i/n with 0 <= i < n", shardSpec)
			}
		}
		trusted, err := loadTrustedNode(trustedNodeURL, trustedNodeToken)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		addrs := peerAddrs
		if len(addrs) == 0 {
			name := strings.SplitN(network, "-", 2)[0]
			for _, domain := range bootstrapDomains {
				found, err := toolsnet.ReadFromSRV(ctx, "archive", "tcp", name+"."+domain, "", false)
				if err != nil {
					fmt.Printf("warning: looking up archival peers of %s.%s: %v\n", name, domain, err)
				}
				addrs = append(addrs, found...)
			}
		}
		addrs = distinctPeers(ctx, addrs)
		to := basics.Round(toRound)
		if to == 0 {
			latest, err := latestRound(ctx, network, addrs)
			if err != nil {
				return err
			}
			to = latest + 1
		}
		fmt.Printf("fetching rounds below %d from %d peers with %d workers\n", to, len(addrs), workers)

		var mu sync.Mutex
		began, last := time.Now(), time.Now()
		report := func(stats fetchStats) {
			mu.Lock()
			defer mu.Unlock()
			if time.Since(last) >= 10*time.Second {
				last = time.Now()
				secs := time.Since(began).Seconds()
				fmt.Printf("%s: archive complete below round %d; %d blocks fetched (%.0f/s), %d failed requests, %d segments staged or added, %d bad, %d rejected\n",
					time.Since(began).Round(time.Second), stats.next, stats.blocks, float64(stats.blocks)/secs, stats.errors, stats.fetched, stats.badSegments, stats.rejected)
			}
		}
		stats, err := fetchWithTrustedNode(ctx, a, archiveDir, addrs, basics.Round(fromRound), to, workers, perPeer, peerRate, bufferMB, shard, shards, trusted, report)
		fmt.Printf("archive complete below round %d; %d segments fetched, %d added, %d rejected\n",
			stats.next, stats.fetched, stats.promoted, stats.rejected)
		return err
	},
}

func init() {
	rootCmd.PersistentFlags().StringVarP(&archiveDir, "archive", "a", "", "Archive directory")
	rootCmd.PersistentFlags().StringVarP(&network, "network", "n", "", "Genesis ID the archive must belong to (default: taken from the imported blocks, or any when verifying)")
	rootCmd.PersistentFlags().StringVar(&consensusDir, "consensus-dir", "", "Directory holding the consensus.json of a network whose protocol is not built in, such as a node's data directory")
	_ = rootCmd.MarkPersistentFlagRequired("archive")
	importCmd.Flags().Uint64Var(&segmentRounds, "segment-rounds", 0, fmt.Sprintf("Rounds per segment when creating the archive (default %d)", blockarchive.DefaultSegmentRounds))
	importCmd.Flags().Uint64Var(&startRound, "start", 0, "Leave out rounds below this one, to continue an interrupted import")
	importCmd.Flags().StringVar(&genesisFile, "genesis-file", "", "Require the source database's genesis ID and hash to match this file")
	importCmd.Flags().BoolVar(&readOnlySource, "read-only-source", false, "Open the source block database read-only, including a live node's committed WAL data")
	rootCmd.AddCommand(importCmd)
	fetchCmd.Flags().Uint64Var(&segmentRounds, "segment-rounds", 0, fmt.Sprintf("Rounds per segment when creating the archive (default %d)", blockarchive.DefaultSegmentRounds))
	fetchCmd.Flags().StringArrayVarP(&peerAddrs, "peer", "p", nil, "host:port of a peer to fetch from; may be repeated (default: the network's archival peers found through DNS)")
	fetchCmd.Flags().StringArrayVar(&bootstrapDomains, "bootstrap", []string{"algorand.network", "algorand.net"}, "DNS domains to look up archival peers in")
	fetchCmd.Flags().Uint64Var(&fromRound, "from", 0, "Do not fetch rounds below this one, for example because an import still running will add them")
	fetchCmd.Flags().Uint64Var(&toRound, "to", 0, "Fetch rounds below this one (default: up to the latest round a peer reports)")
	fetchCmd.Flags().IntVar(&workers, "workers", 16, "Number of segments to download at once")
	fetchCmd.Flags().IntVar(&perPeer, "per-peer", 6, "Number of connections to one peer")
	fetchCmd.Flags().IntVar(&peerRate, "peer-rate", 50, "Maximum request starts per second to one peer; 0 disables pacing")
	fetchCmd.Flags().IntVar(&bufferMB, "buffer", 2048, "Maximum in-memory direct-fetch segment buffer in MiB")
	fetchCmd.Flags().StringVar(&shardSpec, "shard", "", "i/n: download only every n-th segment, starting with the i-th, to split the work between machines")
	fetchCmd.Flags().StringVar(&trustedNodeURL, "trusted-node", "", "base URL of the algod that verified this network (required)")
	fetchCmd.Flags().StringVar(&trustedNodeToken, "trusted-node-token-file", "", "file containing the trusted algod API token")
	metricsCmd.Flags().StringVar(&trustedNodeURL, "trusted-node", "", "base URL of the algod that verified this network (required)")
	metricsCmd.Flags().StringVar(&trustedNodeToken, "trusted-node-token-file", "", "file containing the trusted algod API token")
	metricsCmd.Flags().StringVar(&metricsListen, "listen", "127.0.0.1:9283", "address for the Prometheus metrics endpoint")
	rootCmd.AddCommand(metricsCmd)
	rootCmd.AddCommand(verifyCmd)
	rootCmd.AddCommand(fetchCmd)
}

func main() {
	rootCmd.SilenceUsage = true
	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

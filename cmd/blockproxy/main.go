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

// blockproxy relays blocks from many upstream block services, as single
// blocks or as streams of consecutive rounds. See package
// tools/blockproxy.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/algorand/go-algorand/tools/blockproxy"
)

// env returns the value of the environment variable BLOCKPROXY_<name>, or
// def if it is not set. Flags take their defaults from the environment so
// that a container can be configured without a command line.
func env(name, def string) string {
	if v, ok := os.LookupEnv("BLOCKPROXY_" + name); ok {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(env(name, "")); err == nil {
		return n
	}
	return def
}

func splitList(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' || r == '\n' })
}

// discover returns the addresses of the archival nodes listed in the SRV
// records of the network under each of domains.
func discover(ctx context.Context, genesisID string, domains []string, log *slog.Logger) []string {
	name := strings.SplitN(genesisID, "-", 2)[0]
	var addrs []string
	for _, domain := range domains {
		_, srvs, err := net.DefaultResolver.LookupSRV(ctx, "archive", "tcp", name+"."+domain)
		if err != nil {
			log.Warn("looking up archival nodes failed", "domain", name+"."+domain, "err", err)
			continue
		}
		for _, srv := range srvs {
			addrs = append(addrs, net.JoinHostPort(strings.TrimSuffix(srv.Target, "."), strconv.Itoa(int(srv.Port))))
		}
	}
	return addrs
}

func main() {
	// PORT is what serverless container platforms set.
	defListen := env("LISTEN", ":"+orDefault(os.Getenv("PORT"), "8080"))
	listen := flag.String("listen", defListen, "address to serve on")
	network := flag.String("network", env("NETWORK", ""), "genesis ID of the network to serve, such as mainnet-v1.0")
	upstreams := flag.String("upstreams", env("UPSTREAMS", ""), "comma-separated host:port list of block services to fetch from (default: the network's archival nodes found through DNS)")
	bootstrap := flag.String("bootstrap", env("BOOTSTRAP", "algorand.network,algorand.net"), "comma-separated DNS domains to look up archival nodes in")
	refresh := flag.Duration("refresh", 10*time.Minute, "how often to look up archival nodes again")
	perUpstream := flag.Int("per-upstream", envInt("PER_UPSTREAM", 4), "requests in flight to one upstream")
	window := flag.Int("window", envInt("WINDOW", 128), "blocks one stream fetches ahead")
	maxStreams := flag.Int("max-streams", envInt("MAX_STREAMS", 64), "streams served at once")
	maxCount := flag.Uint64("max-count", uint64(envInt("MAX_COUNT", 10000)), "rounds after which a stream is ended")
	token := flag.String("token", env("TOKEN", ""), "bearer token clients must present (default: none)")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if *network == "" {
		fmt.Fprintln(os.Stderr, "blockproxy: -network is required")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	static := splitList(*upstreams)
	domains := splitList(*bootstrap)
	addrs := static
	if len(static) == 0 {
		addrs = discover(ctx, *network, domains, log)
	}
	if len(addrs) == 0 {
		log.Error("no upstreams")
		os.Exit(1)
	}
	pool := blockproxy.NewPool(addrs, *perUpstream)
	if len(static) == 0 {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(*refresh):
				}
				// A failed lookup keeps the upstreams already known.
				if found := discover(ctx, *network, domains, log); len(found) > 0 {
					pool.SetAddrs(found)
				}
			}
		}()
	}

	srv := blockproxy.NewServer(blockproxy.NewFetcher(*network, pool, *perUpstream))
	srv.Token = *token
	srv.Window = *window
	srv.MaxStreams = *maxStreams
	srv.MaxCount = *maxCount
	srv.Log = log
	httpSrv := &http.Server{
		Addr:              *listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// Streams run until the client cancels them.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	log.Info("serving", "listen", *listen, "network", *network, "upstreams", len(addrs), "perUpstream", *perUpstream)
	go func() {
		<-ctx.Done()
		// Open streams end when ctx does; give their handlers time to
		// return.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("serving failed", "err", err)
		os.Exit(1)
	}
}

func orDefault(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

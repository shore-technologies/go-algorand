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

package blockproxy

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// Metrics counts what a proxy did. The zero value is ready to use.
type Metrics struct {
	upstreamOK, upstreamBusy, upstreamNoBlock, upstreamError atomic.Uint64
	blocksServed, bytesServed                                atomic.Uint64
	streamsStarted, streamsRefused                           atomic.Uint64
	streamsActive                                            atomic.Int64
}

// write renders the metrics in the Prometheus text format.
func (m *Metrics) write(b *strings.Builder, pool *Pool) {
	counter := func(name, help string, labels string, v uint64) {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n%s%s %d\n", name, help, name, name, labels, v)
	}
	gauge := func(name, help string, v int64) {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	const up = "blockproxy_upstream_requests_total"
	fmt.Fprintf(b, "# HELP %s Requests sent to upstreams, by result.\n# TYPE %s counter\n", up, up)
	fmt.Fprintf(b, "%s{result=\"ok\"} %d\n", up, m.upstreamOK.Load())
	fmt.Fprintf(b, "%s{result=\"busy\"} %d\n", up, m.upstreamBusy.Load())
	fmt.Fprintf(b, "%s{result=\"no_block\"} %d\n", up, m.upstreamNoBlock.Load())
	fmt.Fprintf(b, "%s{result=\"error\"} %d\n", up, m.upstreamError.Load())
	counter("blockproxy_blocks_served_total", "Blocks sent to clients.", "", m.blocksServed.Load())
	counter("blockproxy_bytes_served_total", "Block bytes sent to clients.", "", m.bytesServed.Load())
	counter("blockproxy_streams_started_total", "Block streams started.", "", m.streamsStarted.Load())
	counter("blockproxy_streams_refused_total", "Block streams refused because too many were open.", "", m.streamsRefused.Load())
	gauge("blockproxy_streams_active", "Block streams open.", m.streamsActive.Load())
	total, usable := pool.Counts()
	gauge("blockproxy_upstreams", "Upstreams configured.", int64(total))
	gauge("blockproxy_upstreams_usable", "Upstreams not being left alone after a failure or refusal.", int64(usable))
}

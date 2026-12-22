# blockproxy worker

The block proxy uses the web fetch API and a socket adapter for Cloudflare
Workers, Deno, Bun and Node. It serves the same endpoints as the Go server
(`cmd/blockproxy`), and `tools/blockproxy.Client` reads its streams.

| Path | Result |
|---|---|
| `GET /v1/{genesisID}/block/{round}` | One block and certificate, as a block service returns it. |
| `GET /v1/{genesisID}/blocks/{round}?count=n[&follow=1]` | A stream of consecutive rounds. |
| `GET /healthz`, `/status` | Liveness, and the number of upstreams known and usable. |

Rounds in paths are in base 36.

## How it differs from the Go server

Serverless runtimes limit what one request may do, so the work is split
differently:

- One request fetches `BLOCKPROXY_WINDOW` blocks at once (default 6, the
  number of connections a Cloudflare Worker request may hold). Throughput
  comes from the client opening many streams in parallel, not from one wide
  stream.
- A stream ends after `BLOCKPROXY_MAX_COUNT` rounds (default 500) or
  `BLOCKPROXY_BUDGET` upstream requests (default 900, under the Workers
  subrequest limit), whichever comes first. The end frame names the round to
  continue from.
- Which upstreams are being left alone is remembered per runtime instance
  only. Instances need no coordination.
- Archival nodes are found with a DNS-over-HTTPS SRV lookup, because the
  fetch API has no DNS access.

The proxy checks that each upstream response is the block of the requested
round and network. Clients must check the hash chain.

When `BLOCKPROXY_SOCKETS` is enabled, clients that send
`Accept: application/x-algorand-block-responses-v1` receive the upstream
HTTP/1.1 block responses relayed without decoding or reframing. The Go client
requests this format and checks each block's round and genesis ID. Socket
streams do not support `follow`; those requests use the framed fetch path.
The socket adapter uses `cloudflare:sockets` on Workers and `node:net` on
Node-compatible runtimes.

## Running

```
npm test                                            # Node 22 or later
BLOCKPROXY_NETWORK=mainnet-v1.0 npm start           # Node, port 8080
BLOCKPROXY_NETWORK=mainnet-v1.0 bun run src/index.js
BLOCKPROXY_NETWORK=mainnet-v1.0 deno serve -A src/index.js
npx wrangler dev                                    # local Workers runtime
npx wrangler deploy                                 # Cloudflare
npx wrangler secret put BLOCKPROXY_TOKEN            # require a bearer token
```

Other settings, as environment variables or Worker vars:
`BLOCKPROXY_UPSTREAMS` (comma-separated host:port, instead of DNS),
`BLOCKPROXY_EXTRA_UPSTREAMS` (used in addition to DNS),
`BLOCKPROXY_BOOTSTRAP`, `BLOCKPROXY_WINDOW`, `BLOCKPROXY_MAX_COUNT`,
`BLOCKPROXY_BUDGET`, `BLOCKPROXY_SOCKETS` (`1` or `true` enables raw socket
streams), `BLOCKPROXY_SOCKET_RATE` (requests per second, default 40), and
`BLOCKPROXY_SOCKET_BATCH` (requests written per batch, default 10).

`GET /status?probe=<round>` asks every upstream for that round once and
reports what each answered. The probe uses `fetch`, which requires DNS names
for upstreams on Cloudflare Workers; socket streams can connect to bare IPs.

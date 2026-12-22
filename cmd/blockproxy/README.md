# blockproxy

`blockproxy` relays blocks and certificates from many upstream block services
(relays and archival nodes) to downstream clients such as `algoarchive fetch`.

A block service limits each client address: a few connections, and `503` with
`Retry-After` when it is busy. One machine therefore downloads history slowly
however much compute it has. A proxy keeps a few requests in flight to each of
many upstreams, backs off from the ones that refuse, and serves the result
over a single connection. Each proxy instance running on its own public
address adds another allowance at every upstream.

The proxy is stateless and has no cgo dependencies, so it builds to a static
binary and runs in a minimal container.

## Endpoints

| Path | Result |
|---|---|
| `GET /v1/{genesisID}/block/{round}` | One block and certificate, byte for byte what a block service returns. The proxy can be used wherever a block service address is expected. |
| `GET /v1/{genesisID}/blocks/{round}?count=n` | A stream of `n` consecutive rounds starting at `round`. |
| `GET /v1/{genesisID}/blocks/{round}?follow=1` | The same, but the stream waits for new rounds instead of ending at the latest one. `count` is optional. |
| `GET /healthz`, `/readyz` | Liveness, and whether any upstream is usable. |
| `GET /metrics` | Prometheus metrics. |

Rounds in paths are in base 36, as in the block service.

A stream is a sequence of frames `type u8, round u64, length u32, payload`,
big-endian. Block frames (type 1) carry consecutive rounds. The stream
finishes with an end frame (type 2) whose round is the first one not sent, or
an error frame (type 3) naming the round the proxy gave up on. A stream that
ends early, because the network has not reached the last round or because of
`-max-count`, is continued by asking again from the end frame's round.
`tools/blockproxy.Client` implements the client side.

## Trust

The proxy checks that each upstream response is the block of the requested
round and network. It does not check the hash chain or certificates; clients
must, as `algoarchive fetch` does before a segment enters the archive.

## Running

```
blockproxy -network mainnet-v1.0
```

Without `-upstreams`, the network's archival nodes are found through the
`_archive._tcp` DNS records and looked up again every `-refresh`.

Every flag can also be set through the environment, which is how the
container is configured:

| Flag | Environment | Default |
|---|---|---|
| `-network` | `BLOCKPROXY_NETWORK` | required |
| `-listen` | `BLOCKPROXY_LISTEN`, or `PORT` for the port | `:8080` |
| `-upstreams` | `BLOCKPROXY_UPSTREAMS` | found through DNS |
| `-bootstrap` | `BLOCKPROXY_BOOTSTRAP` | `algorand.network,algorand.net` |
| `-per-upstream` | `BLOCKPROXY_PER_UPSTREAM` | 4 |
| `-window` | `BLOCKPROXY_WINDOW` | 128 |
| `-max-streams` | `BLOCKPROXY_MAX_STREAMS` | 64 |
| `-max-count` | `BLOCKPROXY_MAX_COUNT` | 10000 |
| `-token` | `BLOCKPROXY_TOKEN` | none |

A stream holds up to `-window` blocks in memory, so size the container for
`-window` times `-max-streams` large blocks.

## Deploying

```
docker build -f cmd/blockproxy/Dockerfile -t blockproxy .
```

`deploy.yaml` is an example Kubernetes deployment. Replicas only add download
capacity if they reach the upstreams from different addresses: replicas behind
one NAT gateway share one allowance. Spread them over nodes with their own
public addresses, or over regions.

Set `-token` when the proxy is reachable from outside, since it otherwise
spends its upstream allowance on anyone's requests.

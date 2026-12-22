// Block proxy written against the web-standard fetch API only (fetch,
// Request, Response, ReadableStream, URL, AbortController), so that it runs
// unchanged on Cloudflare Workers, Deno, Bun and Node.
//
// It serves the same endpoints and block stream format as the Go server in
// the parent directory; see stream.go there for the format.

export const BLOCK_CONTENT_TYPE = "application/x-algorand-block-v1";
export const STREAM_CONTENT_TYPE = "application/x-algorand-block-stream-v1";
export const RESPONSES_CONTENT_TYPE = "application/x-algorand-block-responses-v1";
export const LATEST_ROUND_HEADER = "X-Latest-Round";

export const FRAME_BLOCK = 1;
export const FRAME_END = 2;
export const FRAME_ERROR = 3;

const MAX_BLOCK_RESPONSE = 32 << 20;
const PENALTY_BASE_MS = 1000;
const PENALTY_MAX_MS = 2 * 60 * 1000;
const PENALTY_BUSY_MAX_MS = 60 * 1000;
const PENALTY_NOT_ARCHIVAL_MS = 60 * 60 * 1000;

const DEFAULTS = {
  // Genesis ID of the network served, such as mainnet-v1.0. Required.
  network: "",
  // host:port of the block services to fetch from. If empty, the network's
  // archival nodes are looked up in the SRV records under bootstrap.
  upstreams: [],
  // Block services used in addition to the ones found through DNS, such as
  // archival nodes that are only announced on the p2p network.
  extraUpstreams: [],
  bootstrap: ["algorand.network", "algorand.net"],
  // DNS-over-HTTPS endpoint answering in JSON, used for the SRV lookup
  // because the fetch API has no DNS access.
  dohURL: "https://cloudflare-dns.com/dns-query",
  refreshMs: 10 * 60 * 1000,
  // Blocks one request fetches at once. Cloudflare Workers allow six
  // connections per request; other runtimes can use more.
  window: 6,
  // Rounds after which a stream is ended; the client asks again for the rest.
  maxCount: 500,
  // Upstream requests one client request may make, retries included. It
  // keeps a request within the subrequest limit of serverless runtimes. A
  // stream that uses it up ends, and the client continues from there.
  budget: 900,
  // Upstreams tried for one block before giving up.
  attempts: 8,
  // Upstreams that may refuse a block as busy before the proxy reports
  // itself busy instead of trying more. Each instance only knows about the
  // refusals it saw itself, so without this every client request to a new
  // instance would send a full round of attempts to upstreams that are
  // already overloaded.
  busyLimit: 2,
  // Upstreams that must report a round as ahead of them before it is taken
  // not to exist yet.
  notYet: 2,
  requestTimeoutMs: 30 * 1000,
  // Time the network takes per round; a following stream waits this long
  // for each round the upstreams are behind before asking again.
  roundTimeMs: 2000,
  // Bearer token clients must present, if not empty.
  token: "",
  // Raw upstream response streams use sockets when enabled by the runtime.
  sockets: false,
  socketRate: 40,
  socketBatch: 10,
  fetch: (...args) => fetch(...args),
  connect: null,
};

class NoBlockError extends Error {
  constructor(round, latest) {
    super(`round ${round} is not available; the latest round is ${latest}`);
    this.round = round;
    this.latest = latest;
  }
}

// Thrown when upstreams refused a block as busy.
class BusyError extends Error {
  constructor(retryAfterSecs, cause) {
    super(`upstreams are busy: ${cause}`);
    this.retryAfterSecs = retryAfterSecs;
  }
}

// Thrown when a request has used up its budget of upstream requests.
class BudgetError extends Error {
  constructor() {
    super("upstream request budget used up");
  }
}

const sleep = (ms, signal) =>
  new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });

// ---- msgpack ----

const utf8 = new TextDecoder();

// skipValue returns the offset after the msgpack value at o.
function skipValue(b, o) {
  // pending counts the values still to skip; containers add their elements.
  for (let pending = 1; pending > 0; pending--) {
    if (o >= b.length) throw new Error("truncated");
    const t = b[o++];
    const view = new DataView(b.buffer, b.byteOffset, b.byteLength);
    if (t <= 0x7f || t >= 0xe0 || t === 0xc0 || t === 0xc2 || t === 0xc3) continue;
    if (t <= 0x8f) pending += 2 * (t & 0x0f);
    else if (t <= 0x9f) pending += t & 0x0f;
    else if (t <= 0xbf) o += t & 0x1f;
    else if (t === 0xc4 || t === 0xd9) o += 1 + view.getUint8(o);
    else if (t === 0xc5 || t === 0xda) o += 2 + view.getUint16(o);
    else if (t === 0xc6 || t === 0xdb) o += 4 + view.getUint32(o);
    else if (t === 0xc7) o += 2 + view.getUint8(o);
    else if (t === 0xc8) o += 3 + view.getUint16(o);
    else if (t === 0xc9) o += 5 + view.getUint32(o);
    else if (t === 0xca || t === 0xce || t === 0xd2) o += 4;
    else if (t === 0xcb || t === 0xcf || t === 0xd3) o += 8;
    else if (t === 0xcc || t === 0xd0) o += 1;
    else if (t === 0xcd || t === 0xd1) o += 2;
    else if (t >= 0xd4 && t <= 0xd8) o += 1 + (1 << (t - 0xd4));
    else if (t === 0xdc) {
      pending += view.getUint16(o);
      o += 2;
    } else if (t === 0xdd) {
      pending += view.getUint32(o);
      o += 4;
    } else if (t === 0xde) {
      pending += 2 * view.getUint16(o);
      o += 2;
    } else if (t === 0xdf) {
      pending += 2 * view.getUint32(o);
      o += 4;
    } else throw new Error("bad type");
    if (o > b.length) throw new Error("truncated");
  }
  return o;
}

function readMapHeader(b, o) {
  const t = b[o];
  const view = new DataView(b.buffer, b.byteOffset, b.byteLength);
  if (t >= 0x80 && t <= 0x8f) return [t & 0x0f, o + 1];
  if (t === 0xde) return [view.getUint16(o + 1), o + 3];
  if (t === 0xdf) return [view.getUint32(o + 1), o + 5];
  throw new Error("not a map");
}

function readString(b, o) {
  const t = b[o];
  const view = new DataView(b.buffer, b.byteOffset, b.byteLength);
  let len;
  if (t >= 0xa0 && t <= 0xbf) [len, o] = [t & 0x1f, o + 1];
  else if (t === 0xd9) [len, o] = [view.getUint8(o + 1), o + 2];
  else if (t === 0xda) [len, o] = [view.getUint16(o + 1), o + 3];
  else if (t === 0xdb) [len, o] = [view.getUint32(o + 1), o + 5];
  else throw new Error("not a string");
  if (o + len > b.length) throw new Error("truncated");
  return [utf8.decode(b.subarray(o, o + len)), o + len];
}

function readUint(b, o) {
  const t = b[o];
  const view = new DataView(b.buffer, b.byteOffset, b.byteLength);
  if (t <= 0x7f) return [t, o + 1];
  if (t === 0xcc) return [view.getUint8(o + 1), o + 2];
  if (t === 0xcd) return [view.getUint16(o + 1), o + 3];
  if (t === 0xce) return [view.getUint32(o + 1), o + 5];
  if (t === 0xcf) {
    const v = view.getBigUint64(o + 1);
    if (v > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error("round too large");
    return [Number(v), o + 9];
  }
  throw new Error("not an unsigned integer");
}

// peekBlock returns the round and genesis ID of an encoded block and
// certificate without decoding the rest. A block omits fields that are zero.
export function peekBlock(b) {
  try {
    let [n, o] = readMapHeader(b, 0);
    for (let i = 0; i < n; i++) {
      let key;
      [key, o] = readString(b, o);
      if (key !== "block") {
        o = skipValue(b, o);
        continue;
      }
      let fields;
      [fields, o] = readMapHeader(b, o);
      let round = 0;
      let genesisID = "";
      for (let j = 0; j < fields; j++) {
        [key, o] = readString(b, o);
        if (key === "rnd") [round, o] = readUint(b, o);
        else if (key === "gen") [genesisID, o] = readString(b, o);
        else o = skipValue(b, o);
      }
      return { round, genesisID };
    }
  } catch {
    // Reported below.
  }
  throw new Error("response is not an encoded block");
}

// ---- stream frames ----

export function encodeFrame(type, round, payload = new Uint8Array(0)) {
  const frame = new Uint8Array(13 + payload.length);
  const view = new DataView(frame.buffer);
  view.setUint8(0, type);
  view.setBigUint64(1, BigInt(round));
  view.setUint32(9, payload.length);
  frame.set(payload, 13);
  return frame;
}

// ---- proxy ----

function tokenMatches(got, want) {
  const a = new TextEncoder().encode(got);
  const b = new TextEncoder().encode(want);
  let diff = a.length ^ b.length;
  for (let i = 0; i < b.length; i++) diff |= (a[i % (a.length || 1)] ?? 0) ^ b[i];
  return diff === 0;
}

// createProxy returns an object whose fetch method answers a Request with a
// Response. Its state (which upstreams are being left alone) lives in memory
// and is only an optimization, so instances need no coordination.
export function createProxy(options = {}) {
  const cfg = { ...DEFAULTS, ...options };
  if (!cfg.network) throw new Error("blockproxy: network is required");
  if (!cfg.sockets) cfg.connect = null;

  // addr -> { fails, until }: consecutive failures, and the time before
  // which the upstream is not used.
  const states = new Map();
  let addrs = [...new Set(cfg.upstreams)];
  let discoveredAt = 0;
  let discovering = null;

  const state = (addr) => {
    let s = states.get(addr);
    if (!s) states.set(addr, (s = { fails: 0, until: 0 }));
    return s;
  };

  async function discover() {
    const name = cfg.network.split("-")[0];
    const found = [];
    for (const domain of cfg.bootstrap) {
      try {
        const url = `${cfg.dohURL}?name=_archive._tcp.${name}.${domain}&type=SRV`;
        const resp = await cfg.fetch(url, { headers: { accept: "application/dns-json" } });
        const body = await resp.json();
        for (const answer of body.Answer ?? []) {
          // SRV data is "priority weight port target".
          const parts = String(answer.data).trim().split(/\s+/);
          if (answer.type === 33 && parts.length === 4) {
            found.push(`${parts[3].replace(/\.$/, "")}:${parts[2]}`);
          }
        }
      } catch {
        // The other domain, or the upstreams already known, are used.
      }
    }
    // The bootstrap domains list the same hosts under names that differ
    // only in the top-level domain; using both would send a host twice
    // the requests it allows.
    const byHost = new Map();
    for (const addr of found) {
      const key = addr.replace(/\.[^.:]+(:\d+)$/, "$1");
      if (!byHost.has(key)) byHost.set(key, addr);
    }
    for (const addr of cfg.extraUpstreams) {
      if (!byHost.has(addr)) byHost.set(addr, addr);
    }
    return [...byHost.values()];
  }

  async function upstreams() {
    if (cfg.upstreams.length > 0) return addrs;
    if (addrs.length === 0 || Date.now() - discoveredAt > cfg.refreshMs) {
      discovering ??= discover().finally(() => (discovering = null));
      const pending = discovering;
      // Only wait for the lookup when there is nothing to use meanwhile.
      const found = addrs.length === 0 ? await pending : null;
      pending.then((list) => {
        if (list.length > 0) {
          addrs = list;
          discoveredAt = Date.now();
        }
      });
      if (found?.length) addrs = found;
    }
    return addrs;
  }

  // pick returns an upstream that is not being left alone, preferring ones
  // not in tried. If all are being left alone it waits for the first.
  async function pick(tried, signal) {
    const list = await upstreams();
    if (list.length === 0) throw new Error("no upstreams");
    const now = Date.now();
    const usable = list.filter((a) => state(a).until <= now);
    const fresh = usable.filter((a) => !tried.has(a));
    const from = fresh.length > 0 ? fresh : usable;
    if (from.length > 0) return from[Math.floor(Math.random() * from.length)];
    const soonest = list.reduce((a, b) => (state(a).until <= state(b).until ? a : b));
    await sleep(Math.min(state(soonest).until - now, 3000), signal);
    return soonest;
  }

  function penalize(addr, failed, ms) {
    const s = state(addr);
    if (failed) {
      s.fails++;
      ms ||= Math.min(PENALTY_BASE_MS << Math.min(s.fails - 1, 10), PENALTY_MAX_MS);
    } else {
      s.fails = 0;
    }
    if (ms > 0) s.until = Math.max(s.until, Date.now() + ms);
  }

  function classifyResponse(addr, round, status, headers) {
    const header = (name) => (typeof headers.get === "function" ? headers.get(name) : headers[name.toLowerCase()]);
    if (status === 404) {
      const latest = Number(header(LATEST_ROUND_HEADER) ?? 0) || 0;
      if (latest >= round) {
        penalize(addr, false, PENALTY_NOT_ARCHIVAL_MS);
        return { kind: "not-archival", error: new Error(`${addr}: no block for round ${round}`) };
      }
      penalize(addr, false, 0);
      return { kind: "not-yet", latest };
    }
    if (status === 503 || status === 429 || (status >= 300 && status < 400)) {
      const secs = parseInt(header("Retry-After") ?? "", 10);
      const retryAfterSecs = secs > 0 ? Math.min(secs, 60) : 3;
      penalize(addr, false, secs > 0 ? Math.min(secs * 1000, PENALTY_BUSY_MAX_MS) : 3000);
      return { kind: "busy", retryAfterSecs, error: new Error(`${addr}: status ${status}`) };
    }
    if (status !== 200) return { kind: "error", error: new Error(`${addr}: status ${status}`) };
    return { kind: "ok" };
  }

  // fetchBlock returns the encoded block and certificate of round as a
  // Uint8Array. ctx carries the request's abort signal and budget.
  async function fetchBlock(round, ctx) {
    const tried = new Set();
    let notYet = 0;
    let busy = 0;
    let latest = 0;
    let lastErr = null;
    for (let attempt = 0; attempt < cfg.attempts; attempt++) {
      if (ctx.budget.left <= 0) throw new BudgetError();
      const addr = await pick(tried, ctx.signal);
      tried.add(addr);
      ctx.budget.left--;
      try {
        const resp = await cfg.fetch(`http://${addr}/v1/${cfg.network}/block/${round.toString(36)}`, {
          // A busy block service redirects to addresses of its own
          // choosing, which are not followed.
          redirect: "manual",
          signal: AbortSignal.any([ctx.signal, AbortSignal.timeout(cfg.requestTimeoutMs)]),
        });
        if (resp.status === 404 || resp.status === 503 || resp.status === 429 || (resp.status >= 300 && resp.status < 400)) {
          await resp.body?.cancel();
        }
        const classified = classifyResponse(addr, round, resp.status, resp.headers);
        if (classified.kind === "not-archival") {
          lastErr = classified.error;
          continue;
        }
        if (classified.kind === "not-yet") {
          latest = Math.max(latest, classified.latest);
          if (++notYet >= Math.min(cfg.notYet, addrs.length)) throw new NoBlockError(round, latest);
          continue;
        }
        if (classified.kind === "busy") {
          lastErr = classified.error;
          if (++busy >= cfg.busyLimit) throw new BusyError(classified.retryAfterSecs, lastErr.message);
          continue;
        }
        if (classified.kind === "error") {
          await resp.body?.cancel();
          throw classified.error;
        }
        const data = new Uint8Array(await resp.arrayBuffer());
        if (data.length > MAX_BLOCK_RESPONSE) throw new Error(`${addr}: response for round ${round} is too large`);
        const got = peekBlock(data);
        if (got.round !== round || (got.genesisID !== "" && got.genesisID !== cfg.network)) {
          throw new Error(`${addr}: asked for round ${round} of ${cfg.network}, got round ${got.round} of ${got.genesisID}`);
        }
        penalize(addr, false, 0);
        return data;
      } catch (err) {
        if (err instanceof NoBlockError || err instanceof BusyError) throw err;
        if (ctx.signal.aborted) throw ctx.signal.reason;
        // The runtime's own limit on requests was reached before budget
        // was; the upstream is not at fault.
        if (/too many subrequests/i.test(String(err?.message))) throw new BudgetError();
        penalize(addr, true, 0);
        lastErr = err;
      }
    }
    if (notYet > 0) throw new NoBlockError(round, latest);
    throw new Error(`round ${round}: giving up after ${cfg.attempts} upstreams: ${lastErr?.message}`);
  }

  function socketRequests(addr, from, to, end) {
    let requests = "";
    for (let round = from; round < to; round++) {
      requests += `GET /v1/${cfg.network}/block/${round.toString(36)} HTTP/1.1\r\nHost: ${addr}\r\n${round === end - 1 ? "Connection: close\r\n" : ""}\r\n`;
    }
    return new TextEncoder().encode(requests);
  }

  function concatBytes(a, b) {
    const result = new Uint8Array(a.length + b.length);
    result.set(a);
    result.set(b, a.length);
    return result;
  }

  function findHeaderEnd(bytes) {
    for (let i = 0; i + 3 < bytes.length; i++) {
      if (bytes[i] === 13 && bytes[i + 1] === 10 && bytes[i + 2] === 13 && bytes[i + 3] === 10) return i + 4;
    }
    return -1;
  }

  function readWithSignal(reader, signal) {
    if (signal.aborted) return Promise.reject(signal.reason);
    return new Promise((resolve, reject) => {
      const onAbort = () => {
        signal.removeEventListener("abort", onAbort);
        reject(signal.reason);
      };
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) return onAbort();
      reader.read().then(
        (result) => {
          signal.removeEventListener("abort", onAbort);
          resolve(result);
        },
        (err) => {
          signal.removeEventListener("abort", onAbort);
          reject(err);
        },
      );
    });
  }

  async function readSocketHead(reader, signal) {
    let bytes = new Uint8Array(0);
    let end = -1;
    while ((end = findHeaderEnd(bytes)) < 0) {
      if (signal.aborted) throw signal.reason;
      const { value, done } = await readWithSignal(reader, signal);
      if (done) throw new Error("upstream closed before sending response headers");
      bytes = concatBytes(bytes, value);
      if (bytes.length > 64 * 1024) throw new Error("upstream response headers are too large");
    }
    const lines = new TextDecoder().decode(bytes.subarray(0, end)).slice(0, -4).split("\r\n");
    const statusLine = lines.shift() ?? "";
    const match = statusLine.match(/^HTTP\/1\.[01] (\d{3})(?: |$)/);
    if (!match) throw new Error(`invalid upstream response: ${statusLine}`);
    const headers = {};
    for (const line of lines) {
      const colon = line.indexOf(":");
      if (colon > 0) headers[line.slice(0, colon).trim().toLowerCase()] = line.slice(colon + 1).trim();
    }
    return { status: Number(match[1]), headers, initial: bytes };
  }

  async function closeSocket(socket, reader, writer) {
    try {
      await reader?.cancel();
    } catch {
      // The socket may already be closed.
    }
    try {
      writer?.releaseLock();
    } catch {
      // The writer may already have been released.
    }
    try {
      await socket?.close?.();
    } catch {
      // The socket may already be closed.
    }
  }

  async function openSocketStream(first, count, ctx) {
    const tried = new Set();
    let notYet = 0;
    let busy = 0;
    let latest = 0;
    let lastErr = null;
    for (let attempt = 0; attempt < cfg.attempts; attempt++) {
      if (ctx.signal.aborted) throw ctx.signal.reason;
      const addr = await pick(tried, ctx.signal);
      tried.add(addr);
      let socket;
      let reader;
      let writer;
      try {
        socket = await cfg.connect(addr);
        if (ctx.signal.aborted) throw ctx.signal.reason;
        reader = socket.readable.getReader();
        writer = socket.writable.getWriter();
        const to = Math.min(first + Math.max(1, cfg.socketBatch), first + count);
        await writer.write(socketRequests(addr, first, to, first + count));
        const head = await readSocketHead(reader, AbortSignal.any([ctx.signal, AbortSignal.timeout(cfg.requestTimeoutMs)]));
        const classified = classifyResponse(addr, first, head.status, head.headers);
        if (classified.kind === "ok") {
          penalize(addr, false, 0);
          return { addr, socket, reader, writer, head, next: to };
        }
        await closeSocket(socket, reader, writer);
        if (classified.kind === "not-archival") {
          lastErr = classified.error;
          continue;
        }
        if (classified.kind === "not-yet") {
          latest = Math.max(latest, classified.latest);
          if (++notYet >= Math.min(cfg.notYet, addrs.length)) throw new NoBlockError(first, latest);
          continue;
        }
        if (classified.kind === "busy") {
          lastErr = classified.error;
          if (++busy >= cfg.busyLimit) throw new BusyError(classified.retryAfterSecs, lastErr.message);
          continue;
        }
        throw classified.error;
      } catch (err) {
        await closeSocket(socket, reader, writer);
        if (err instanceof NoBlockError || err instanceof BusyError) throw err;
        if (ctx.signal.aborted) throw ctx.signal.reason;
        penalize(addr, true, 0);
        lastErr = err;
      }
    }
    if (notYet > 0) throw new NoBlockError(first, latest);
    throw new Error(`round ${first}: giving up after ${cfg.attempts} upstreams: ${lastErr?.message}`);
  }

  async function serveSocketStream(first, count, request, runtimeCtx) {
    let connection;
    try {
      connection = await openSocketStream(first, count, {
        signal: request.signal,
        budget: { left: cfg.budget },
      });
    } catch (err) {
      return refuse(err);
    }

    const { addr, socket, reader, writer, head } = connection;
    const end = first + count;
    const abort = new AbortController();
    const signal = AbortSignal.any([request.signal, abort.signal]);
    const transform = typeof IdentityTransformStream === "function" ? new IdentityTransformStream() : new TransformStream();
    const bodyWriter = transform.writable.getWriter();
    let next = connection.next;

    const pump = (async () => {
      try {
        await bodyWriter.write(head.initial);
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          await bodyWriter.write(value);
        }
        await bodyWriter.close();
      } catch (err) {
        await bodyWriter.abort(err).catch(() => {});
      } finally {
        abort.abort();
        await closeSocket(socket, reader, writer);
      }
    })();

    const pace = (async () => {
      const interval = Math.max(1, (1000 * Math.max(1, cfg.socketBatch)) / Math.max(1, cfg.socketRate));
      try {
        while (next < end && !signal.aborted) {
          await sleep(interval, signal);
          if (signal.aborted) break;
          const to = Math.min(next + Math.max(1, cfg.socketBatch), end);
          await writer.write(socketRequests(addr, next, to, end));
          next = to;
        }
      } catch (err) {
        if (!signal.aborted) abort.abort(err);
      }
    })();

    const work = Promise.all([pump, pace]);
    runtimeCtx?.waitUntil?.(work);
    return new Response(transform.readable, {
      headers: { "Content-Type": RESPONSES_CONTENT_TYPE, "Cache-Control": "no-store", "X-Upstream": addr },
    });
  }

  // refuse answers a request whose first block could not be fetched.
  function refuse(err) {
    if (err instanceof NoBlockError) {
      return new Response(null, {
        status: 404,
        headers: { "Cache-Control": "public, max-age=1, must-revalidate", [LATEST_ROUND_HEADER]: String(err.latest) },
      });
    }
    // The status and header a busy block service answers with, so that
    // clients treat the proxy like one.
    const retryAfter = err instanceof BusyError ? Math.max(err.retryAfterSecs, 3) : 3;
    return new Response(`upstreams unavailable: ${err?.message ?? err}\n`, {
      status: 503,
      headers: { "Retry-After": String(retryAfter) },
    });
  }

  async function serveBlock(round, request) {
    try {
      const data = await fetchBlock(round, { signal: request.signal, budget: { left: cfg.attempts } });
      return new Response(data, {
        headers: {
          "Content-Type": BLOCK_CONTENT_TYPE,
          "Content-Length": String(data.length),
          "Cache-Control": "public, max-age=31536000, immutable",
        },
      });
    } catch (err) {
      return refuse(err);
    }
  }

  async function serveStream(first, request, query, runtimeCtx) {
    const follow = query.get("follow") === "1";
    let count = Number(query.get("count") ?? 0);
    if (!Number.isSafeInteger(count) || count < 0) return new Response("bad count\n", { status: 400 });
    if (count === 0 || count > cfg.maxCount) count = cfg.maxCount;
    const end = first + count;

    const acceptsResponses = request.headers.get("Accept")?.split(",").some((v) => v.trim().split(";")[0] === RESPONSES_CONTENT_TYPE);
    if (cfg.connect && acceptsResponses && !follow) return serveSocketStream(first, count, request, runtimeCtx);

    const abort = new AbortController();
    const ctx = { signal: AbortSignal.any([request.signal, abort.signal]), budget: { left: cfg.budget } };

    // fetchOne fetches one block of the stream. With follow set it waits
    // for rounds the upstreams have not reached, while the budget lasts.
    const fetchOne = async (round) => {
      for (;;) {
        try {
          return await fetchBlock(round, ctx);
        } catch (err) {
          if (!follow || !(err instanceof NoBlockError)) throw err;
          // Each round ahead of the upstreams is about one roundTimeMs
          // away, so fetches for later rounds ask less often.
          const ahead = Math.min(Math.max(round - Math.min(err.latest, round), 1), 30);
          await sleep(ahead * cfg.roundTimeMs, ctx.signal);
        }
      }
    };

    // Blocks are fetched concurrently and sent in round order. queue holds
    // the fetches in flight, the oldest first.
    const queue = [];
    let nextToStart = first;
    let nextToSend = first;
    const fill = () => {
      while (queue.length < cfg.window && nextToStart < end) {
        const p = fetchOne(nextToStart++);
        // Rejections are handled when the fetch reaches the queue's head.
        p.catch(() => {});
        queue.push(p);
      }
    };

    fill();
    let head;
    try {
      head = await queue[0];
    } catch (err) {
      abort.abort();
      return refuse(err);
    }

    const body = new ReadableStream({
      async pull(controller) {
        if (queue.length === 0) {
          controller.enqueue(encodeFrame(FRAME_END, nextToSend));
          controller.close();
          return;
        }
        let data;
        try {
          data = head ?? (await queue[0]);
        } catch (err) {
          abort.abort();
          if (err instanceof NoBlockError || err instanceof BudgetError) {
            controller.enqueue(encodeFrame(FRAME_END, nextToSend));
          } else if (!request.signal.aborted) {
            controller.enqueue(encodeFrame(FRAME_ERROR, nextToSend, new TextEncoder().encode(String(err?.message ?? err))));
          }
          controller.close();
          return;
        }
        head = null;
        queue.shift();
        controller.enqueue(encodeFrame(FRAME_BLOCK, nextToSend++, data));
        fill();
      },
      cancel() {
        abort.abort();
      },
    });
    return new Response(body, {
      headers: { "Content-Type": STREAM_CONTENT_TYPE, "Cache-Control": "no-store", "X-Accel-Buffering": "no" },
    });
  }

  return {
    async fetch(request, runtimeCtx) {
      const url = new URL(request.url);
      if (request.method !== "GET") return new Response("method not allowed\n", { status: 405 });
      if (url.pathname === "/healthz") return new Response("ok\n");

      if (cfg.token) {
        const got = (request.headers.get("Authorization") ?? "").replace(/^Bearer /, "");
        if (!tokenMatches(got, cfg.token)) {
          return new Response("unauthorized\n", { status: 401, headers: { "WWW-Authenticate": "Bearer" } });
        }
      }
      if (url.pathname === "/status") {
        const list = await upstreams();
        const now = Date.now();
        // ?probe=<round> asks every upstream for that round once and
        // reports what each answered, to see which are reachable from
        // here and hold the round.
        let probe;
        const probeRound = Number(url.searchParams.get("probe") ?? NaN);
        if (Number.isSafeInteger(probeRound) && probeRound >= 0) {
          probe = await Promise.all(
            list.map(async (addr) => {
              const started = Date.now();
              try {
                const resp = await cfg.fetch(`http://${addr}/v1/${cfg.network}/block/${probeRound.toString(36)}`, {
                  redirect: "manual",
                  signal: AbortSignal.timeout(10000),
                });
                const bytes = (await resp.arrayBuffer()).byteLength;
                return { addr, status: resp.status, bytes, ms: Date.now() - started };
              } catch (err) {
                return { addr, error: String(err?.message ?? err), ms: Date.now() - started };
              }
            }),
          );
        }
        return Response.json({
          probe,
          network: cfg.network,
          upstreams: list.length,
          usable: list.filter((a) => state(a).until <= now).length,
          // What this runtime instance has seen of each upstream.
          states: list.map((a) => ({ addr: a, fails: state(a).fails, leftAloneMs: Math.max(state(a).until - now, 0) })),
          window: cfg.window,
          maxCount: cfg.maxCount,
          sockets: Boolean(cfg.connect),
        });
      }

      const m = url.pathname.match(/^\/v1\/([^/]+)\/(block|blocks)\/([0-9a-z]{1,11})$/);
      if (!m) return new Response("not found\n", { status: 404 });
      if (decodeURIComponent(m[1]) !== cfg.network) return new Response(`this proxy serves ${cfg.network}\n`, { status: 400 });
      const round = parseInt(m[3], 36);
      if (!Number.isSafeInteger(round)) return new Response("bad round\n", { status: 400 });
      return m[2] === "block" ? serveBlock(round, request) : serveStream(round, request, url.searchParams, runtimeCtx);
    },
  };
}

// configFromEnv builds createProxy options from BLOCKPROXY_* variables, the
// same names the Go server reads.
export function configFromEnv(env) {
  const list = (s) => (s ? String(s).split(/[,\s]+/).filter(Boolean) : undefined);
  const int = (s) => (s !== undefined && s !== "" && Number.isFinite(Number(s)) ? Number(s) : undefined);
  const options = {
    network: env.BLOCKPROXY_NETWORK,
    upstreams: list(env.BLOCKPROXY_UPSTREAMS),
    extraUpstreams: list(env.BLOCKPROXY_EXTRA_UPSTREAMS),
    bootstrap: list(env.BLOCKPROXY_BOOTSTRAP),
    window: int(env.BLOCKPROXY_WINDOW),
    maxCount: int(env.BLOCKPROXY_MAX_COUNT),
    budget: int(env.BLOCKPROXY_BUDGET),
    sockets: env.BLOCKPROXY_SOCKETS === "1" || env.BLOCKPROXY_SOCKETS === "true",
    socketRate: int(env.BLOCKPROXY_SOCKET_RATE),
    socketBatch: int(env.BLOCKPROXY_SOCKET_BATCH),
    token: env.BLOCKPROXY_TOKEN,
  };
  for (const key of Object.keys(options)) if (options[key] === undefined) delete options[key];
  return options;
}

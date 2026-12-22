import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { test } from "node:test";

import { createProxy, peekBlock, FRAME_BLOCK, FRAME_END, FRAME_ERROR } from "../src/proxy.js";
import { connect } from "../src/sockets.js";

const NETWORK = "testnet-v1.0";

test("the socket adapter reads, writes and closes a TCP connection", async (t) => {
  const server = createServer((req, res) => res.end("socket adapter"));
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => server.close());

  const socket = await connect(`127.0.0.1:${server.address().port}`);
  const writer = socket.writable.getWriter();
  await writer.write(new TextEncoder().encode("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"));
  const response = await new Response(socket.readable).text();
  assert.match(response, /HTTP\/1\.1 200/);
  assert.match(response, /socket adapter/);
  await socket.close();
});

test("the socket adapter rejects a refused TCP connection", async (t) => {
  const server = createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  await assert.rejects(connect(`127.0.0.1:${port}`));
  t.after(() => server.close());
});

// Minimal msgpack encoder for the test blocks.
function enc(v) {
  if (typeof v === "number") {
    if (v < 128) return [v];
    if (v < 2 ** 8) return [0xcc, v];
    if (v < 2 ** 16) return [0xcd, v >> 8, v & 255];
    if (v < 2 ** 32) return [0xce, ...new Uint8Array(new Uint32Array([v]).buffer).reverse()];
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigUint64(0, BigInt(v));
    return [0xcf, ...b];
  }
  if (typeof v === "string") {
    const b = [...new TextEncoder().encode(v)];
    return b.length < 32 ? [0xa0 | b.length, ...b] : [0xd9, b.length, ...b];
  }
  if (v instanceof Uint8Array) return [0xc5, v.length >> 8, v.length & 255, ...v];
  if (Array.isArray(v)) return [0x90 | v.length, ...v.flatMap(enc)];
  const entries = Object.entries(v);
  return [0x80 | entries.length, ...entries.flatMap(([k, x]) => [...enc(k), ...enc(x)])];
}

// encodedBlock mimics rpcs.EncodedBlockCert: zero fields are omitted, so
// round 0 has no rnd field.
function encodedBlock(round) {
  const block = { gen: NETWORK, gh: new Uint8Array(32), txns: [{ a: 1 }, { b: [1, 2, 3] }] };
  if (round !== 0) block.rnd = round;
  block.ts = 1000 + round;
  return new Uint8Array(enc({ block, cert: { rnd: round, vote: [] } }));
}

// startUpstream serves the rounds below state.length like a block service.
async function startUpstream(state) {
  state.requests = 0;
  state.served = 0;
  const server = createServer((req, res) => {
    const m = req.url.match(/^\/v1\/([^/]+)\/block\/([0-9a-z]+)$/);
    if (!m || m[1] !== NETWORK) return res.writeHead(400).end();
    const round = parseInt(m[2], 36);
    state.requests++;
    if (state.busyEvery && state.requests % state.busyEvery === 0) {
      return res.writeHead(503, { "Retry-After": "1" }).end();
    }
    if (state.notArchival || round >= state.length) {
      return res.writeHead(404, { "X-Latest-Round": String(state.length - 1) }).end();
    }
    state.served++;
    res.writeHead(200, { "Content-Type": "application/x-algorand-block-v1" });
    res.end(encodedBlock(round + (state.offset ?? 0)));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  state.addr = `127.0.0.1:${server.address().port}`;
  state.close = () => server.close();
  return state;
}

async function proxyOver(t, states, options = {}) {
  for (const s of states) await startUpstream(s);
  t.after(() => states.forEach((s) => s.close()));
  return createProxy({ network: NETWORK, upstreams: states.map((s) => s.addr), roundTimeMs: 20, ...options });
}

const get = (proxy, path, headers) => proxy.fetch(new Request(`http://proxy${path}`, { headers }));

// readStream decodes a block stream into its blocks and final frame.
async function readStream(resp) {
  const b = new Uint8Array(await resp.arrayBuffer());
  const view = new DataView(b.buffer);
  const blocks = [];
  for (let o = 0; o < b.length; ) {
    const type = view.getUint8(o);
    const round = Number(view.getBigUint64(o + 1));
    const length = view.getUint32(o + 9);
    const payload = b.subarray(o + 13, o + 13 + length);
    o += 13 + length;
    if (type !== FRAME_BLOCK) {
      assert.equal(o, b.length, "frames after the final one");
      return { blocks, final: { type, round, message: new TextDecoder().decode(payload) } };
    }
    blocks.push({ round, payload });
  }
  return { blocks, final: null };
}

function assertBlocks(blocks, first, count) {
  assert.equal(blocks.length, count);
  blocks.forEach((blk, i) => {
    assert.equal(blk.round, first + i);
    assert.deepEqual(blk.payload, encodedBlock(first + i));
  });
}

function decodeHTTPResponses(bytes) {
  const responses = [];
  for (let offset = 0; offset < bytes.length; ) {
    let end = -1;
    for (let i = offset; i + 3 < bytes.length; i++) {
      if (bytes[i] === 13 && bytes[i + 1] === 10 && bytes[i + 2] === 13 && bytes[i + 3] === 10) {
        end = i + 4;
        break;
      }
    }
    assert.notEqual(end, -1, "incomplete HTTP response headers");
    const lines = new TextDecoder().decode(bytes.subarray(offset, end)).slice(0, -4).split("\r\n");
    const status = Number(lines.shift().split(" ")[1]);
    const headers = Object.fromEntries(lines.map((line) => {
      const colon = line.indexOf(":");
      return [line.slice(0, colon).toLowerCase(), line.slice(colon + 1).trim()];
    }));
    let body;
    if (headers["transfer-encoding"]?.toLowerCase() === "chunked") {
      const chunks = [];
      let chunkOffset = end;
      let size;
      for (;;) {
        let lineEnd = chunkOffset;
        while (lineEnd + 1 < bytes.length && (bytes[lineEnd] !== 13 || bytes[lineEnd + 1] !== 10)) lineEnd++;
        assert.ok(lineEnd + 1 < bytes.length, "incomplete chunk size");
        size = parseInt(new TextDecoder().decode(bytes.subarray(chunkOffset, lineEnd)), 16);
        assert.ok(Number.isInteger(size), "invalid chunk size");
        chunkOffset = lineEnd + 2;
        if (size === 0) {
          if (bytes[chunkOffset] === 13 && bytes[chunkOffset + 1] === 10) chunkOffset += 2;
          else {
            let trailerEnd = findHeaderEnd(bytes.subarray(chunkOffset));
            assert.notEqual(trailerEnd, -1, "incomplete chunk trailers");
            chunkOffset += trailerEnd;
          }
          break;
        }
        assert.ok(chunkOffset + size + 1 < bytes.length, "incomplete response chunk");
        chunks.push(bytes.subarray(chunkOffset, chunkOffset + size));
        chunkOffset += size;
        assert.equal(bytes[chunkOffset], 13);
        assert.equal(bytes[chunkOffset + 1], 10);
        chunkOffset += 2;
      }
      const length = chunks.reduce((n, chunk) => n + chunk.length, 0);
      body = new Uint8Array(length);
      let bodyOffset = 0;
      for (const chunk of chunks) {
        body.set(chunk, bodyOffset);
        bodyOffset += chunk.length;
      }
      offset = chunkOffset;
    } else {
      const length = Number(headers["content-length"] ?? 0);
      body = bytes.subarray(end, end + length);
      assert.equal(body.length, length, "incomplete HTTP response body");
      offset = end + length;
    }
    responses.push({ status, headers, body });
  }
  return responses;
}

function findHeaderEnd(bytes) {
  for (let i = 0; i + 3 < bytes.length; i++) {
    if (bytes[i] === 13 && bytes[i + 1] === 10 && bytes[i + 2] === 13 && bytes[i + 3] === 10) return i + 4;
  }
  return -1;
}

test("peekBlock reads the round and genesis ID", () => {
  for (const round of [0, 1, 255, 70000, 2 ** 40]) {
    assert.deepEqual(peekBlock(encodedBlock(round)), { round, genesisID: NETWORK });
  }
  const data = encodedBlock(7);
  for (const bad of [new Uint8Array(0), new Uint8Array([0xc0]), new TextEncoder().encode("not a block"), data.subarray(0, data.length / 2), new Uint8Array(enc({ cert: 1 }))]) {
    assert.throws(() => peekBlock(bad), /not an encoded block/);
  }
});

test("a single block is served like a block service would", async (t) => {
  const good = { length: 100 };
  const proxy = await proxyOver(t, [{ length: 100, notArchival: true }, { length: 100, offset: 1 }, good]);
  for (let round = 0; round < 20; round++) {
    const resp = await get(proxy, `/v1/${NETWORK}/block/${round.toString(36)}`);
    assert.equal(resp.status, 200);
    assert.equal(resp.headers.get("Content-Type"), "application/x-algorand-block-v1");
    assert.deepEqual(new Uint8Array(await resp.arrayBuffer()), encodedBlock(round));
  }
  assert.equal(good.served, 20);

  let resp = await get(proxy, `/v1/${NETWORK}/block/${(500).toString(36)}`);
  assert.equal(resp.status, 404);
  assert.equal(resp.headers.get("X-Latest-Round"), "99");
  resp = await get(proxy, "/v1/othernet/block/1");
  assert.equal(resp.status, 400);
});

test("a stream delivers consecutive rounds from upstreams that refuse some requests", async (t) => {
  const ups = [{ length: 400, busyEvery: 25 }, { length: 400 }, { length: 400, busyEvery: 25 }, { length: 400 }];
  const proxy = await proxyOver(t, ups);
  const resp = await get(proxy, `/v1/${NETWORK}/blocks/a?count=300`);
  assert.equal(resp.status, 200);
  const { blocks, final } = await readStream(resp);
  assertBlocks(blocks, 10, 300);
  assert.deepEqual(final, { type: FRAME_END, round: 310, message: "" });
  for (const u of ups) assert.ok(u.served > 0);
});

test("a stream ends early at the latest round, the count limit or the budget", async (t) => {
  const proxy = await proxyOver(t, [{ length: 50 }, { length: 50 }], { maxCount: 30 });
  let s = await readStream(await get(proxy, `/v1/${NETWORK}/blocks/0?count=1000`));
  assertBlocks(s.blocks, 0, 30);
  assert.equal(s.final.round, 30);
  s = await readStream(await get(proxy, `/v1/${NETWORK}/blocks/u?count=1000`));
  assertBlocks(s.blocks, 30, 20);
  assert.deepEqual(s.final, { type: FRAME_END, round: 50, message: "" });
  const resp = await get(proxy, `/v1/${NETWORK}/blocks/1e?count=10`);
  assert.equal(resp.status, 404);
  assert.equal(resp.headers.get("X-Latest-Round"), "49");

  const small = await proxyOver(t, [{ length: 50 }], { budget: 12, window: 1 });
  s = await readStream(await get(small, `/v1/${NETWORK}/blocks/0?count=40`));
  assertBlocks(s.blocks, 0, 12);
  assert.deepEqual(s.final, { type: FRAME_END, round: 12, message: "" });
});

test("a following stream waits for new rounds", async (t) => {
  const ups = [{ length: 5 }, { length: 5 }];
  const proxy = await proxyOver(t, ups);
  const timer = setInterval(() => ups.forEach((u) => u.length++), 10);
  t.after(() => clearInterval(timer));
  const s = await readStream(await get(proxy, `/v1/${NETWORK}/blocks/0?count=60&follow=1`));
  assertBlocks(s.blocks, 0, 60);
  assert.equal(s.final.type, FRAME_END);
});

test("a stream the proxy cannot continue ends with an error frame", async (t) => {
  // The upstream serves the wrong block from round 5 on.
  const server = createServer((req, res) => {
    let round = parseInt(req.url.split("/").pop(), 36);
    if (round >= 5) round += 100;
    res.end(encodedBlock(round));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const proxy = createProxy({ network: NETWORK, upstreams: [`127.0.0.1:${server.address().port}`], attempts: 1, window: 1 });
  const s = await readStream(await get(proxy, `/v1/${NETWORK}/blocks/0?count=10`));
  assertBlocks(s.blocks, 0, 5);
  assert.equal(s.final.type, FRAME_ERROR);
  assert.equal(s.final.round, 5);
  assert.match(s.final.message, /asked for round 5/);
});

test("a token is required when configured, except for the health check", async (t) => {
  const proxy = await proxyOver(t, [{ length: 5 }], { token: "secret" });
  assert.equal((await get(proxy, "/healthz")).status, 200);
  assert.equal((await get(proxy, `/v1/${NETWORK}/block/1`)).status, 401);
  assert.equal((await get(proxy, `/v1/${NETWORK}/block/1`, { Authorization: "Bearer wrong!" })).status, 401);
  assert.equal((await get(proxy, `/v1/${NETWORK}/block/1`, { Authorization: "Bearer secret" })).status, 200);
  const status = await (await get(proxy, "/status", { Authorization: "Bearer secret" })).json();
  assert.equal(status.upstreams, 1);
});

test("archival nodes are found through DNS over HTTPS", async (t) => {
  const up = await startUpstream({ length: 10 });
  t.after(() => up.close());
  const [host, port] = up.addr.split(":");
  const lookups = [];
  const proxy = createProxy({
    network: NETWORK,
    bootstrap: ["example.test"],
    fetch: (url, init) => {
      if (!String(url).startsWith("https://cloudflare-dns.com/")) return fetch(url, init);
      lookups.push(String(url));
      return Response.json({ Answer: [{ type: 33, data: `1 1 ${port} ${host}.` }] });
    },
  });
  // The same host under another top-level domain is listed once.
  const twice = createProxy({
    network: NETWORK,
    bootstrap: ["example.network", "example.net"],
    extraUpstreams: ["192.0.2.1:4160"],
    fetch: (url) => Response.json({ Answer: [{ type: 33, data: `1 1 4160 a-1.${new URL(url).searchParams.get("name").split(".").pop()}.` }, { type: 33, data: "1 1 4160 a-2.other.org." }] }),
  });
  assert.equal((await (await get(twice, "/status")).json()).upstreams, 3);
  const resp = await get(proxy, `/v1/${NETWORK}/block/3`);
  assert.equal(resp.status, 200);
  await resp.arrayBuffer();
  assert.deepEqual(lookups, ["https://cloudflare-dns.com/dns-query?name=_archive._tcp.testnet.example.test&type=SRV"]);
});

test("busy upstreams make the proxy report busy instead of trying them all", async (t) => {
  const ups = [1, 2, 3, 4, 5, 6].map(() => ({ length: 100, busyEvery: 1 }));
  const proxy = await proxyOver(t, ups);
  const resp = await get(proxy, `/v1/${NETWORK}/blocks/0?count=50`);
  assert.equal(resp.status, 503);
  assert.equal(resp.headers.get("Retry-After"), "3");
  // Six blocks are fetched at once and each stops after two refusals.
  const requests = ups.reduce((n, u) => n + u.requests, 0);
  assert.ok(requests <= 12, `${requests} upstream requests`);
});

test("socket streams relay raw consecutive HTTP responses and an upstream 404", async (t) => {
  const up = await startUpstream({ length: 5 });
  t.after(() => up.close());
  const proxy = createProxy({
    network: NETWORK,
    upstreams: [up.addr],
    sockets: true,
    connect,
    socketBatch: 2,
    socketRate: 10000,
  });
  assert.equal((await (await get(proxy, "/status")).json()).sockets, true);
  const resp = await get(proxy, `/v1/${NETWORK}/blocks/0?count=10`, { Accept: "application/x-algorand-block-responses-v1" });
  assert.equal(resp.status, 200);
  assert.equal(resp.headers.get("Content-Type"), "application/x-algorand-block-responses-v1");
  const responses = decodeHTTPResponses(new Uint8Array(await resp.arrayBuffer()));
  assert.deepEqual(responses.map((r) => r.status), [200, 200, 200, 200, 200, 404, 404, 404, 404, 404]);
  for (let round = 0; round < 5; round++) assert.deepEqual(responses[round].body, encodedBlock(round));
  assert.equal(responses[5].headers["x-latest-round"], "4");
});

test("socket streams map first-round missing and busy responses before starting the raw stream", async (t) => {
  const missing = await startUpstream({ length: 5 });
  const busy = await startUpstream({ length: 5, busyEvery: 1 });
  t.after(() => {
    missing.close();
    busy.close();
  });
  const makeProxy = (up, extra = {}) => createProxy({ network: NETWORK, upstreams: [up.addr], sockets: true, connect, busyLimit: 1, ...extra });
  let resp = await get(makeProxy(missing), `/v1/${NETWORK}/blocks/5?count=2`, { Accept: "application/x-algorand-block-responses-v1" });
  assert.equal(resp.status, 404);
  assert.equal(resp.headers.get("X-Latest-Round"), "4");
  resp = await get(makeProxy(busy), `/v1/${NETWORK}/blocks/0?count=2`, { Accept: "application/x-algorand-block-responses-v1" });
  assert.equal(resp.status, 503);
  assert.equal(resp.headers.get("Retry-After"), "3");
});

test("socket response header timeout closes the upstream connection", async (t) => {
  const server = createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const socketClosed = once(server, "connection").then(([socket]) => once(socket, "close"));
  const proxy = createProxy({
    network: NETWORK,
    upstreams: [`127.0.0.1:${server.address().port}`],
    sockets: true,
    connect,
    attempts: 1,
    requestTimeoutMs: 20,
  });
  const resp = await get(proxy, `/v1/${NETWORK}/blocks/0?count=1`, { Accept: "application/x-algorand-block-responses-v1" });
  assert.equal(resp.status, 503);
  await socketClosed;
});

test("socket mode falls back to framed streams without negotiation or with follow", async (t) => {
  const up = await startUpstream({ length: 20 });
  t.after(() => up.close());
  const proxy = createProxy({ network: NETWORK, upstreams: [up.addr], sockets: true, connect, roundTimeMs: 5 });
  const normal = await get(proxy, `/v1/${NETWORK}/blocks/0?count=1`);
  assert.equal(normal.headers.get("Content-Type"), "application/x-algorand-block-stream-v1");
  assert.equal((await readStream(normal)).blocks.length, 1);
  const follow = await get(proxy, `/v1/${NETWORK}/blocks/0?count=1&follow=1`, { Accept: "application/x-algorand-block-responses-v1" });
  assert.equal(follow.headers.get("Content-Type"), "application/x-algorand-block-stream-v1");
  assert.equal((await readStream(follow)).blocks.length, 1);
});

test("canceling a socket response closes its upstream connection", async (t) => {
  const server = createServer((req, res) => {
    const round = parseInt(req.url.split("/").pop(), 36);
    res.writeHead(200, { "Content-Type": "application/x-algorand-block-v1" });
    res.end(encodedBlock(round));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  let upstreamSocket;
  server.on("connection", (socket) => (upstreamSocket = socket));
  const proxy = createProxy({
    network: NETWORK,
    upstreams: [`127.0.0.1:${server.address().port}`],
    sockets: true,
    connect,
    socketBatch: 1,
    socketRate: 1,
  });
  const resp = await get(proxy, `/v1/${NETWORK}/blocks/0?count=100`, { Accept: "application/x-algorand-block-responses-v1" });
  const reader = resp.body.getReader();
  await reader.read();
  const closed = once(upstreamSocket, "close");
  await reader.cancel();
  await closed;
});

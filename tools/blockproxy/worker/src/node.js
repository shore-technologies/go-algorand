// Serves the proxy on Node, which has the fetch API but no built-in server
// for fetch handlers: node src/node.js
import { createServer } from "node:http";
import { Readable } from "node:stream";
import { createProxy, configFromEnv } from "./proxy.js";
import { connect } from "./sockets.js";

// serve adapts a fetch handler to a node:http server.
export function serve(handler, port, host) {
  const server = createServer(async (req, res) => {
    const abort = new AbortController();
    res.on("close", () => abort.abort());
    try {
      const request = new Request(`http://${req.headers.host ?? "localhost"}${req.url}`, {
        method: req.method,
        headers: req.headers,
        signal: abort.signal,
      });
      const response = await handler.fetch(request);
      res.writeHead(response.status, Object.fromEntries(response.headers));
      if (response.body) Readable.fromWeb(response.body).on("error", () => res.destroy()).pipe(res);
      else res.end();
    } catch (err) {
      if (!res.headersSent) res.writeHead(500);
      res.end(String(err));
    }
  });
  return new Promise((resolve) => server.listen(port, host, () => resolve(server)));
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.PORT ?? 8080);
  await serve(createProxy({ ...configFromEnv(process.env), connect }), port);
  console.log(JSON.stringify({ msg: "serving", port, network: process.env.BLOCKPROXY_NETWORK }));
}

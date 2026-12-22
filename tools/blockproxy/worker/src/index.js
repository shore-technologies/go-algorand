// Entry point for runtimes that serve a module's default fetch handler:
// Cloudflare Workers (wrangler), Bun (bun run) and Deno (deno serve).
import { createProxy, configFromEnv } from "./proxy.js";
import { connect } from "./sockets.js";

// The proxy is created on the first request because Workers only provide
// env then. It is kept for the life of the isolate.
let proxy;

export default {
  fetch(request, env, ctx) {
    proxy ??= createProxy({ ...configFromEnv(env ?? globalThis.process?.env ?? {}), connect });
    return proxy.fetch(request, ctx);
  },
};

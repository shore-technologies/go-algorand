// connect adapts Cloudflare sockets and node:net to a common web-stream API.
let cloudflareConnect;
try {
  ({ connect: cloudflareConnect } = await import("cloudflare:sockets"));
} catch {
  // The Cloudflare module is unavailable outside Workers.
}

export async function connect(addr) {
  if (cloudflareConnect) {
    const socket = cloudflareConnect(addr);
    await socket.opened;
    return socket;
  }

  const { createConnection } = await import("node:net");
  const match = addr.match(/^\[([^\]]+)\]:(\d+)$/) ?? addr.match(/^([^:]+):(\d+)$/);
  if (!match) throw new Error(`invalid socket address: ${addr}`);
  const host = match[1];
  const port = Number(match[2]);
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error(`invalid socket address: ${addr}`);

  const socket = createConnection({ host, port });
  await new Promise((resolve, reject) => {
    const onError = (err) => {
      socket.off("connect", onConnect);
      reject(err);
    };
    const onConnect = () => {
      socket.off("error", onError);
      socket.setNoDelay(true);
      resolve();
    };
    socket.once("error", onError);
    socket.once("connect", onConnect);
  });

  let readableController;
  const readable = new ReadableStream(
    {
      start(controller) {
        readableController = controller;
        socket.pause();
        socket.on("data", (chunk) => {
          socket.pause();
          controller.enqueue(new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength));
        });
        socket.on("end", () => controller.close());
        socket.on("error", (err) => controller.error(err));
      },
      pull() {
        socket.resume();
      },
      cancel() {
        socket.destroy();
      },
    },
    { highWaterMark: 0 },
  );

  const writable = new WritableStream({
    write(chunk) {
      return new Promise((resolve, reject) => {
        socket.write(chunk, (err) => (err ? reject(err) : resolve()));
      });
    },
    close() {
      socket.end();
    },
    abort(reason) {
      socket.destroy(reason instanceof Error ? reason : undefined);
    },
  });

  socket.on("close", () => {
    try {
      readableController?.close();
    } catch {
      // The stream may already have been closed or canceled.
    }
  });

  return {
    readable,
    writable,
    close() {
      socket.destroy();
    },
  };
}
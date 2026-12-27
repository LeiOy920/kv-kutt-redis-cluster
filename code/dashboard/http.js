const http = require("node:http");
const { createKvError } = require("../contracts");
const { failure } = require("./api");

function json(res, status, value) {
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  res.end(JSON.stringify(value));
}

async function body(req) {
  let size = 0;
  const chunks = [];
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 256 * 1024) throw createKvError("INVALID", "Too large");
    chunks.push(chunk);
  }
  try { return JSON.parse(Buffer.concat(chunks).toString()); }
  catch { throw createKvError("INVALID", "Invalid JSON"); }
}

function createServer(handler, host = "127.0.0.1") {
  return http.createServer(async (req, res) => {
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'");
    try {
      const url = new URL(req.url, "http://localhost");
      if (req.method !== "GET") {
        // The local proxy holds the admin credential. Reject foreign origins
        // and browser requests using a rebound hostname, even on loopback.
        const origin = req.headers.origin;
        const hostname = new URL("http://" + req.headers.host).hostname;
        if (![host, "localhost", "127.0.0.1", "[::1]"].includes(hostname) ||
            (origin && origin !== "http://" + req.headers.host) ||
            req.headers["sec-fetch-site"] === "cross-site") {
          return json(res, 403, failure({ code: "FORBIDDEN" }).error);
        }
      }
      await handler(req, res, url);
    } catch (err) {
      const { status, error } = failure(err);
      if (!res.headersSent) json(res, status, error);
      else res.destroy();
    }
  });
}

function listen(server, defaultPort, host = "127.0.0.1") {
  server.listen(Number(process.env.PORT ?? defaultPort), host, () => {
    console.log("http://" + host + ":" + server.address().port);
  });
}

module.exports = { json, body, createServer, listen };

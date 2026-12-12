import http from "node:http";
import https from "node:https";

const PORT = Number(process.env.PORT || 10000);
const UPSTREAM = new URL(
  process.env.UPSTREAM_ORIGIN ||
    "https://rudolphs-macbook-pro-m4-max-3.tail5d5d95.ts.net",
);
const upstreamOrigin = UPSTREAM.origin;
const upstreamPort =
  Number(UPSTREAM.port) || (UPSTREAM.protocol === "http:" ? 80 : 443);
const transport = UPSTREAM.protocol === "http:" ? http : https;

function buildUpstreamHeaders(req, isUpgrade) {
  const headers = { ...req.headers };
  const incomingHost = req.headers.host || "";

  headers.host = UPSTREAM.host;
  headers["x-forwarded-host"] = incomingHost;
  headers["x-forwarded-proto"] = "https";

  if (
    incomingHost &&
    (headers.origin === `https://${incomingHost}` ||
      headers.origin === `http://${incomingHost}`)
  ) {
    headers.origin = upstreamOrigin;
  }

  if (incomingHost && typeof headers.referer === "string") {
    for (const scheme of ["https://", "http://"]) {
      const prefix = `${scheme}${incomingHost}`;
      if (headers.referer.startsWith(prefix)) {
        headers.referer = `${upstreamOrigin}${headers.referer.slice(prefix.length)}`;
        break;
      }
    }
  }

  if (!isUpgrade) {
    delete headers.connection;
    delete headers.upgrade;
    delete headers["keep-alive"];
  }

  return headers;
}

function formatRawHeaders(statusLine, headers) {
  const lines = [statusLine];
  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined) continue;
    if (Array.isArray(value)) {
      for (const item of value) {
        lines.push(`${key}: ${item}`);
      }
    } else {
      lines.push(`${key}: ${value}`);
    }
  }
  return `${lines.join("\r\n")}\r\n\r\n`;
}

const server = http.createServer((req, res) => {
  if (req.url === "/_proxy_health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  const upReq = transport.request(
    {
      hostname: UPSTREAM.hostname,
      port: upstreamPort,
      path: req.url,
      method: req.method,
      headers: buildUpstreamHeaders(req, false),
    },
    (upRes) => {
      const outHeaders = { ...upRes.headers };
      const incomingHost = req.headers.host;
      if (
        incomingHost &&
        typeof outHeaders.location === "string" &&
        outHeaders.location.startsWith(upstreamOrigin)
      ) {
        outHeaders.location = `https://${incomingHost}${outHeaders.location.slice(upstreamOrigin.length)}`;
      }
      res.writeHead(upRes.statusCode || 502, outHeaders);
      upRes.pipe(res);
    },
  );

  upReq.on("error", (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { "content-type": "application/json; charset=utf-8" });
      res.end(
        JSON.stringify({
          error: "Upstream unavailable",
          detail: err.message,
        }),
      );
    } else {
      res.destroy();
    }
  });

  req.pipe(upReq);
});

server.on("upgrade", (req, clientSocket, head) => {
  const upReq = transport.request({
    hostname: UPSTREAM.hostname,
    port: upstreamPort,
    path: req.url,
    method: "GET",
    headers: buildUpstreamHeaders(req, true),
  });

  upReq.on("upgrade", (upRes, upstreamSocket, upHead) => {
    const statusText = upRes.statusMessage || "Switching Protocols";
    clientSocket.write(
      formatRawHeaders(`HTTP/1.1 ${upRes.statusCode || 101} ${statusText}`, upRes.headers),
    );
    if (upHead && upHead.length > 0) clientSocket.write(upHead);
    if (head && head.length > 0) upstreamSocket.write(head);

    upstreamSocket.pipe(clientSocket);
    clientSocket.pipe(upstreamSocket);

    const teardown = () => {
      if (!upstreamSocket.destroyed) upstreamSocket.destroy();
      if (!clientSocket.destroyed) clientSocket.destroy();
    };
    upstreamSocket.on("error", teardown);
    clientSocket.on("error", teardown);
    upstreamSocket.on("close", teardown);
    clientSocket.on("close", teardown);
  });

  upReq.on("response", (upRes) => {
    const statusText = upRes.statusMessage || "OK";
    clientSocket.write(
      formatRawHeaders(`HTTP/1.1 ${upRes.statusCode || 502} ${statusText}`, upRes.headers),
    );
    upRes.pipe(clientSocket);
  });

  upReq.on("error", () => {
    if (!clientSocket.destroyed) {
      clientSocket.end("HTTP/1.1 502 Bad Gateway\r\n\r\n");
    }
  });

  upReq.end();
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`T3 edge proxy listening on :${PORT} -> ${upstreamOrigin}`);
});

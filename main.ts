import WsClient from "ws";

const UPSTREAM_ORIGIN = (
  Deno.env.get("UPSTREAM_ORIGIN") ||
  "https://rudolphs-macbook-pro-m4-max-3.tail5d5d95.ts.net"
).replace(/\/+$/, "");

const HOP_BY_HOP = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "content-length",
]);

function normalizeCloseCode(code?: number): number {
  if (
    typeof code !== "number" ||
    code < 1000 ||
    code === 1005 ||
    code === 1006 ||
    code === 1015 ||
    code >= 5000
  ) {
    return 1000;
  }
  return code;
}

function handleWebSocket(req: Request, url: URL): Response {
  const protoHeader = req.headers.get("sec-websocket-protocol");
  const protocols = protoHeader
    ? protoHeader
        .split(",")
        .map((p) => p.trim())
        .filter(Boolean)
    : [];

  const { socket: clientSocket, response } = Deno.upgradeWebSocket(
    req,
    protocols.length > 0 ? { protocol: protocols[0] } : undefined,
  );
  clientSocket.binaryType = "arraybuffer";

  const upstreamBase = UPSTREAM_ORIGIN.replace(/^http/i, "ws");
  const upstreamWsUrl = `${upstreamBase}${url.pathname}${url.search}`;

  const wsHeaders: Record<string, string> = {
    origin: UPSTREAM_ORIGIN,
    "x-forwarded-host": url.host,
    "x-forwarded-proto": "https",
  };
  for (const name of [
    "cookie",
    "authorization",
    "dpop",
    "user-agent",
    "accept-language",
    "x-forwarded-for",
  ]) {
    const val = req.headers.get(name);
    if (val) wsHeaders[name] = val;
  }

  const upstream = new WsClient(
    upstreamWsUrl,
    protocols.length > 0 ? protocols : undefined,
    { headers: wsHeaders },
  );

  const pendingClientMessages: Array<string | ArrayBuffer | ArrayBufferView> =
    [];

  upstream.on("open", () => {
    while (
      pendingClientMessages.length > 0 &&
      upstream.readyState === WsClient.OPEN
    ) {
      const msg = pendingClientMessages.shift()!;
      upstream.send(msg);
    }
  });

  upstream.on("message", (data, isBinary) => {
    if (clientSocket.readyState !== WebSocket.OPEN) return;
    if (isBinary) {
      if (data instanceof ArrayBuffer) {
        clientSocket.send(data);
      } else if (Array.isArray(data)) {
        const total = data.reduce((sum, buf) => sum + buf.byteLength, 0);
        const merged = new Uint8Array(total);
        let offset = 0;
        for (const buf of data) {
          merged.set(buf, offset);
          offset += buf.byteLength;
        }
        clientSocket.send(merged);
      } else {
        clientSocket.send(data);
      }
    } else {
      clientSocket.send(typeof data === "string" ? data : data.toString());
    }
  });

  clientSocket.onmessage = (event) => {
    const payload = event.data;
    if (upstream.readyState === WsClient.OPEN) {
      upstream.send(payload);
    } else if (upstream.readyState === WsClient.CONNECTING) {
      pendingClientMessages.push(payload);
    }
  };

  upstream.on("close", (code, reason) => {
    if (
      clientSocket.readyState === WebSocket.OPEN ||
      clientSocket.readyState === WebSocket.CONNECTING
    ) {
      clientSocket.close(
        normalizeCloseCode(code),
        reason ? reason.toString().slice(0, 120) : "",
      );
    }
  });

  upstream.on("error", () => {
    if (
      clientSocket.readyState === WebSocket.OPEN ||
      clientSocket.readyState === WebSocket.CONNECTING
    ) {
      clientSocket.close(1011, "Upstream WebSocket error");
    }
  });

  clientSocket.onclose = (event) => {
    if (
      upstream.readyState === WsClient.OPEN ||
      upstream.readyState === WsClient.CONNECTING
    ) {
      upstream.close(normalizeCloseCode(event.code), event.reason || "");
    }
  };

  clientSocket.onerror = () => {
    if (
      upstream.readyState === WsClient.OPEN ||
      upstream.readyState === WsClient.CONNECTING
    ) {
      upstream.terminate();
    }
  };

  return response;
}

Deno.serve(async (req: Request): Promise<Response> => {
  const url = new URL(req.url);

  if (url.pathname === "/_proxy_health") {
    return new Response(JSON.stringify({ ok: true }), {
      status: 200,
      headers: { "content-type": "application/json; charset=utf-8" },
    });
  }

  if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
    return handleWebSocket(req, url);
  }

  const targetUrl = `${UPSTREAM_ORIGIN}${url.pathname}${url.search}`;
  const fwdHeaders = new Headers();
  req.headers.forEach((value, key) => {
    if (!HOP_BY_HOP.has(key.toLowerCase())) {
      fwdHeaders.append(key, value);
    }
  });

  fwdHeaders.set("x-forwarded-host", url.host);
  fwdHeaders.set("x-forwarded-proto", "https");

  const origin = req.headers.get("origin");
  if (origin === url.origin) {
    fwdHeaders.set("origin", UPSTREAM_ORIGIN);
  }

  const referer = req.headers.get("referer");
  if (referer && referer.startsWith(url.origin)) {
    fwdHeaders.set(
      "referer",
      `${UPSTREAM_ORIGIN}${referer.slice(url.origin.length)}`,
    );
  }

  const upstreamRes = await fetch(targetUrl, {
    method: req.method,
    headers: fwdHeaders,
    body: req.method === "GET" || req.method === "HEAD" ? undefined : req.body,
    redirect: "manual",
  });

  const resHeaders = new Headers();
  upstreamRes.headers.forEach((value, key) => {
    const lower = key.toLowerCase();
    if (lower !== "transfer-encoding" && lower !== "connection") {
      resHeaders.append(key, value);
    }
  });

  const location = upstreamRes.headers.get("location");
  if (location && location.startsWith(UPSTREAM_ORIGIN)) {
    resHeaders.set(
      "location",
      `${url.origin}${location.slice(UPSTREAM_ORIGIN.length)}`,
    );
  }

  return new Response(upstreamRes.body, {
    status: upstreamRes.status,
    headers: resHeaders,
  });
});

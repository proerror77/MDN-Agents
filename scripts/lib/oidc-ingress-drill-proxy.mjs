#!/usr/bin/env node
/**
 * Isolated local RS256 OIDC IdP + verifying identity ingress reverse proxy
 * for MandoForge production-like target deployment drills.
 *
 * Security invariants:
 * - Generates an ephemeral 2048-bit RSA keypair strictly in memory (never writes private keys to disk).
 * - Exposes /.well-known/openid-configuration and /jwks.json with the active RS256 public JWK.
 * - Accepts ONLY loopback upstream URLs (127.0.0.1 / [::1] / localhost) so it cannot be misused as an open proxy.
 * - Cryptographically verifies Authorization: Bearer <RS256 JWT> (alg, kid, signature, iss, aud, exp, sub, tenant_id).
 * - Strips client-supplied x-mandoforge-* and authorization headers before forwarding upstream.
 * - Injects ONLY verified x-mandoforge-subject and x-mandoforge-tenant-id (never x-mandoforge-roles).
 * - Writes minted drill tokens and readiness metadata atomically with mode 0600.
 */

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";

const UUID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);
const STRIPPED_EXACT_HEADERS = new Set([
  "authorization",
  "proxy-authorization",
  "host",
  "x-forwarded-for",
  "forwarded",
]);

function isStrippedHeader(name) {
  const lower = name.toLowerCase();
  return lower.startsWith("x-mandoforge-") || STRIPPED_EXACT_HEADERS.has(lower);
}

function fail(message) {
  console.error(`oidc-ingress-drill-proxy error: ${message}`);
  process.exit(1);
}

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 1) {
    const flag = argv[i];
    if (!flag.startsWith("--")) {
      fail(`unexpected positional argument: ${flag}`);
    }
    const key = flag.slice(2);
    if (
      ![
        "upstream-url",
        "listen-port",
        "issuer",
        "audience",
        "mint-spec-file",
        "tokens-file",
        "ready-file",
      ].includes(key)
    ) {
      fail(`unsupported flag: ${flag}`);
    }
    const value = argv[i + 1];
    if (value === undefined || value.startsWith("--")) {
      fail(`missing value for flag: ${flag}`);
    }
    args[key] = value;
    i += 1;
  }
  return args;
}

function base64UrlEncode(input) {
  const buf = Buffer.isBuffer(input) ? input : Buffer.from(input, "utf8");
  return buf
    .toString("base64")
    .replace(/=/g, "")
    .replace(/\+/g, "-")
    .replace(/\//g, "_");
}

function base64UrlDecode(str) {
  if (typeof str !== "string" || !/^[A-Za-z0-9_-]+$/.test(str)) {
    throw new Error("invalid base64url encoding");
  }
  const padded = str + "=".repeat((4 - (str.length % 4)) % 4);
  return Buffer.from(padded.replace(/-/g, "+").replace(/_/g, "/"), "base64");
}

function writeFileAtomic0600(targetPath, content) {
  const dir = path.dirname(targetPath);
  fs.mkdirSync(dir, { recursive: true });
  const tmpPath = `${targetPath}.tmp.${process.pid}.${crypto.randomBytes(6).toString("hex")}`;
  fs.writeFileSync(tmpPath, content, { mode: 0o600 });
  fs.chmodSync(tmpPath, 0o600);
  fs.renameSync(tmpPath, targetPath);
}

function signRs256Jwt(privateKey, kid, payload, options = {}) {
  const header = { alg: "RS256", typ: "JWT", kid };
  const headerB64 = base64UrlEncode(JSON.stringify(header));
  const payloadB64 = base64UrlEncode(JSON.stringify(payload));
  const signingInput = `${headerB64}.${payloadB64}`;
  const sig = crypto.sign("RSA-SHA256", Buffer.from(signingInput, "utf8"), privateKey);
  if (options.tamperSignature) {
    sig[0] ^= 0xff;
  }
  return `${signingInput}.${base64UrlEncode(sig)}`;
}

function verifyRs256Jwt(token, publicKey, expectedKid, expectedIssuer, expectedAudience) {
  const parts = token.split(".");
  if (parts.length !== 3) {
    return { ok: false, reason: "malformed jwt structure" };
  }
  let header;
  let payload;
  let signature;
  try {
    header = JSON.parse(base64UrlDecode(parts[0]).toString("utf8"));
    payload = JSON.parse(base64UrlDecode(parts[1]).toString("utf8"));
    signature = base64UrlDecode(parts[2]);
  } catch {
    return { ok: false, reason: "invalid jwt encoding" };
  }
  if (!header || typeof header !== "object" || header.alg !== "RS256" || header.kid !== expectedKid) {
    return { ok: false, reason: "unsupported alg or unknown kid" };
  }
  const signingInput = `${parts[0]}.${parts[1]}`;
  const verified = crypto.verify(
    "RSA-SHA256",
    Buffer.from(signingInput, "utf8"),
    publicKey,
    signature
  );
  if (!verified) {
    return { ok: false, reason: "invalid rs256 signature" };
  }
  const nowSec = Math.floor(Date.now() / 1000);
  if (!payload || typeof payload !== "object") {
    return { ok: false, reason: "invalid payload" };
  }
  if (payload.iss !== expectedIssuer) {
    return { ok: false, reason: "issuer mismatch" };
  }
  if (payload.aud !== expectedAudience) {
    return { ok: false, reason: "audience mismatch" };
  }
  if (typeof payload.iat !== "number" || typeof payload.exp !== "number" || payload.exp <= payload.iat) {
    return { ok: false, reason: "invalid iat/exp claims" };
  }
  if (nowSec >= payload.exp) {
    return { ok: false, reason: "token expired" };
  }
  if (typeof payload.nbf === "number" && nowSec < payload.nbf) {
    return { ok: false, reason: "token not yet valid" };
  }
  if (
    typeof payload.sub !== "string" ||
    payload.sub.trim().length === 0 ||
    /[\r\n]/.test(payload.sub)
  ) {
    return { ok: false, reason: "missing or invalid subject claim" };
  }
  if (typeof payload.tenant_id !== "string" || !UUID_RE.test(payload.tenant_id)) {
    return { ok: false, reason: "missing or invalid tenant_id claim" };
  }
  return {
    ok: true,
    subject: payload.sub.trim(),
    tenantId: payload.tenant_id.trim(),
  };
}

const args = parseArgs(process.argv.slice(2));
const upstreamRaw = args["upstream-url"];
const listenPort = Number(args["listen-port"] ?? "0");
const audience = args.audience || "mandoforge-pilot-api";
const mintSpecFile = args["mint-spec-file"];
const tokensFile = args["tokens-file"];
const readyFile = args["ready-file"];

if (!upstreamRaw) {
  fail("--upstream-url is required");
}
if (!Number.isInteger(listenPort) || listenPort < 0 || listenPort > 65535) {
  fail("--listen-port must be an integer between 0 and 65535");
}
let upstreamUrl;
try {
  upstreamUrl = new URL(upstreamRaw);
} catch (err) {
  fail(`invalid --upstream-url: ${err.message}`);
}
if (
  upstreamUrl.protocol !== "http:" ||
  !LOOPBACK_HOSTS.has(upstreamUrl.hostname) ||
  upstreamUrl.username ||
  upstreamUrl.password
) {
  fail("--upstream-url must use credential-free http:// on a loopback host (127.0.0.1 / localhost / ::1)");
}

// Generate ephemeral 2048-bit RSA keypair strictly in memory.
const { publicKey, privateKey } = crypto.generateKeyPairSync("rsa", {
  modulusLength: 2048,
});
const publicJwk = publicKey.export({ format: "jwk" });
const kid = `drill-rs256-${crypto.randomBytes(6).toString("hex")}`;
const jwksBody = JSON.stringify({
  keys: [
    {
      ...publicJwk,
      kid,
      use: "sig",
      alg: "RS256",
    },
  ],
});

let boundPort = listenPort;
let issuer = args.issuer || "";

const server = http.createServer((req, res) => {
  const reqUrl = new URL(req.url || "/", `http://127.0.0.1:${boundPort}`);

  if (req.method === "GET" && reqUrl.pathname === "/_proxy/healthz") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ status: "ok", kid, issuer, audience }));
    return;
  }

  if (req.method === "GET" && reqUrl.pathname === "/.well-known/openid-configuration") {
    const base = `http://127.0.0.1:${boundPort}`;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        issuer,
        jwks_uri: `${base}/jwks.json`,
        id_token_signing_alg_values_supported: ["RS256"],
        response_types_supported: ["id_token"],
        subject_types_supported: ["public"],
      })
    );
    return;
  }

  if (req.method === "GET" && reqUrl.pathname === "/jwks.json") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(jwksBody);
    return;
  }

  const authHeader = req.headers.authorization || "";
  const bearerMatch = /^Bearer\s+([^\s]+)$/i.exec(authHeader.trim());
  if (!bearerMatch) {
    res.writeHead(401, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "missing or malformed bearer jwt" }));
    return;
  }

  const verification = verifyRs256Jwt(
    bearerMatch[1],
    publicKey,
    kid,
    issuer,
    audience
  );
  if (!verification.ok) {
    res.writeHead(401, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: `oidc jwt rejected: ${verification.reason}` }));
    return;
  }

  const forwardHeaders = {};
  for (const [k, v] of Object.entries(req.headers)) {
    if (isStrippedHeader(k)) {
      continue;
    }
    forwardHeaders[k] = v;
  }
  forwardHeaders["x-mandoforge-subject"] = verification.subject;
  forwardHeaders["x-mandoforge-tenant-id"] = verification.tenantId;

  const proxyReq = http.request(
    {
      hostname: upstreamUrl.hostname,
      port: Number(upstreamUrl.port || 80),
      path: `${reqUrl.pathname}${reqUrl.search}`,
      method: req.method,
      headers: forwardHeaders,
    },
    (proxyRes) => {
      res.writeHead(proxyRes.statusCode || 502, proxyRes.headers);
      proxyRes.pipe(res);
    }
  );

  proxyReq.on("error", (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: `upstream unavailable: ${err.code || err.message}` }));
    } else {
      res.destroy();
    }
  });

  req.on("aborted", () => {
    proxyReq.destroy();
  });

  req.pipe(proxyReq);
});

server.listen(listenPort, "127.0.0.1", () => {
  const addr = server.address();
  boundPort = typeof addr === "object" && addr ? addr.port : listenPort;
  if (!issuer) {
    issuer = `http://127.0.0.1:${boundPort}`;
  }

  if (mintSpecFile && tokensFile) {
    const spec = JSON.parse(fs.readFileSync(mintSpecFile, "utf8"));
    const nowSec = Math.floor(Date.now() / 1000);
    const minted = {};
    for (const [name, entry] of Object.entries(spec)) {
      const payload = {
        iss: entry.iss || issuer,
        aud: entry.wrongAudience ? "wrong-audience" : entry.aud || audience,
        sub: entry.sub,
        tenant_id: entry.tenant_id,
        iat: nowSec - 5,
        exp: entry.expired ? nowSec - 60 : nowSec + 3600,
      };
      minted[name] = signRs256Jwt(privateKey, kid, payload, {
        tamperSignature: Boolean(entry.tamperSignature),
      });
    }
    writeFileAtomic0600(tokensFile, JSON.stringify(minted, null, 2));
  }

  if (readyFile) {
    writeFileAtomic0600(
      readyFile,
      JSON.stringify(
        {
          status: "ready",
          port: boundPort,
          base_url: `http://127.0.0.1:${boundPort}`,
          issuer,
          audience,
          kid,
          upstream_url: upstreamUrl.origin,
        },
        null,
        2
      )
    );
  }
});

let shuttingDown = false;
function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

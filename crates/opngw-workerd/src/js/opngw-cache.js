// The Cache API of an isolate host (opngw ADR-0122 §9): the service every Worker's
// `cacheApiOutbound` names, on the protocol workerd's `caches` speak (api/cache.c++):
//
// - `GET <url>` with `Cache-Control: only-if-cached` matches: a hit answers the stored response
//   with `CF-Cache-Status: HIT`, a miss a 504 with `CF-Cache-Status: MISS`;
// - `PUT <url>` stores the body, a response serialized as HTTP/1.1: 204 stored, 413 not;
// - `PURGE <url>` deletes: 200 deleted, 404 not found.
//
// One cache per environment (`ctx.props.partition`, the Worker's environment network), as a zone
// has one on Cloudflare; `caches.open(name)` (`CF-Cache-Namespace`) is a cache of its own and
// `cf.cacheKey` replaces the URL as the key. Whether and how long a response is stored follows
// Miniflare (http-cache-semantics as a shared cache, as workerd's own CacheDirectory): not
// stored are `no-store`, `private`, `Set-Cookie` (unless `private=set-cookie`, which drops it),
// an `Authorization` without `public`, `s-maxage` or `must-revalidate`, and statuses not
// stored by default without freshness information; the lifetime is `s-maxage`, else `max-age`,
// else `Expires` − `Date`, else a tenth of the time since `Last-Modified`, less `Age`. A match
// answers `Range` (one or several), `If-None-Match` and `If-Modified-Since`.
//
// Entries live in memory, least recently used out first: at most ENTRY bytes per entry,
// PARTITION per environment and TOTAL per host. A cache may drop any entry at any time, as
// Cloudflare's does; a host that restarts starts empty.
const ENTRY = 4 << 20;
const PARTITION = 16 << 20;
const TOTAL = 32 << 20;
const DAY = 864e5;
const KNOWN = new Set([200, 203, 204, 206, 300, 301, 302, 303, 307, 308, 404, 405, 410, 414, 501]);
const BY_DEFAULT = new Set([200, 203, 204, 300, 301, 404, 405, 410, 414, 501]);
const HOP_BY_HOP = ["connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade"];

// key → { partition, size, expires, status, text, headers: [[name, value]], body: Uint8Array };
// a Map keeps insertion order, so re-inserting on use makes the first entry the least recent.
const entries = new Map();
const used = new Map();
let total = 0;

function drop(key) {
  const entry = entries.get(key);
  if (!entry) return false;
  entries.delete(key);
  total -= entry.size;
  used.set(entry.partition, (used.get(entry.partition) ?? 0) - entry.size);
  return true;
}

function keyOf(request, partition) {
  const namespace = request.headers.get("cf-cache-namespace") ?? "";
  const key = typeof request.cf?.cacheKey === "string" && request.cf.cacheKey !== "" ? request.cf.cacheKey : request.url;
  return `${partition}\n${namespace}\n${key}`;
}

function fresh(key, now) {
  const entry = entries.get(key);
  if (!entry) return null;
  if (entry.expires <= now) {
    drop(key);
    return null;
  }
  entries.delete(key);
  entries.set(key, entry);
  return entry;
}

function directive(part) {
  const at = part.indexOf("=");
  const name = (at < 0 ? part : part.slice(0, at)).trim().toLowerCase();
  const value = at < 0 ? null : part.slice(at + 1).trim().replace(/^"|"$/g, "");
  return [name, value];
}

function deltaMs(value) {
  const digits = /^\s*(\d+)/.exec(value ?? "");
  return digits ? Number(digits[1]) * 1000 : 0;
}

function dateMs(value) {
  if (!value) return null;
  const ms = Date.parse(value);
  return Number.isNaN(ms) ? null : ms;
}

// How long a response stays fresh (ms), or null if it must not be stored; `headers` (a Headers)
// lose hop-by-hop headers, and `private=set-cookie` drops Set-Cookie.
function lifetime(status, headers, authorization, now) {
  const cacheControl = headers.get("cache-control");
  const cc = new Map(
    (cacheControl ?? "").split(",").map(directive).filter(([name]) => name !== ""),
  );
  if (cacheControl === null && (headers.get("pragma") ?? "").includes("no-cache")) cc.set("no-cache", null);
  const connection = (headers.get("connection") ?? "").toLowerCase();
  for (const name of [...HOP_BY_HOP, ...connection.split(",").map((n) => n.trim()).filter(Boolean)]) {
    headers.delete(name);
  }
  if (cc.get("private") === "set-cookie") {
    cc.delete("private");
    headers.delete("set-cookie");
    const kept = (cacheControl ?? "")
      .split(",")
      .filter((part) => {
        const [name, value] = directive(part);
        return !(name === "private" && value === "set-cookie");
      })
      .join(",")
      .replace(/^[\s,]+|[\s,]+$/g, "");
    if (kept) headers.set("cache-control", kept);
    else headers.delete("cache-control");
  }
  const on = (name) => cc.has(name) && cc.get(name) !== "";
  const expires = headers.get("expires") || null;
  const storable =
    KNOWN.has(status) &&
    !on("no-store") &&
    !on("private") &&
    !headers.has("set-cookie") &&
    (!authorization || on("must-revalidate") || on("public") || on("s-maxage")) &&
    (expires !== null || on("max-age") || on("s-maxage") || on("public") || BY_DEFAULT.has(status));
  if (!storable) return null;
  const age = deltaMs(headers.get("age"));
  const less = (ms) => Math.max(0, ms - age);
  if (on("no-cache") || on("proxy-revalidate")) return 0;
  for (const name of ["s-maxage", "max-age"]) {
    if (on(name)) return less(deltaMs(cc.get(name)));
  }
  const min = on("immutable") ? DAY : 0;
  const served = dateMs(headers.get("date")) ?? now;
  if (expires !== null) {
    const at = dateMs(expires);
    return at === null || at < served ? 0 : less(Math.max(min, at - served));
  }
  const modified = dateMs(headers.get("last-modified"));
  const heuristic = modified !== null && served > modified ? Math.floor((served - modified) / 10) : 0;
  return less(Math.max(min, heuristic));
}

// The inclusive byte ranges of a Range header for a body of `size` bytes: [] for the whole body,
// null when it cannot be satisfied (Miniflare's shared/range.ts).
function ranges(header, size) {
  const at = header.indexOf("=");
  if (at < 0 || header.slice(0, at).trim().toLowerCase() !== "bytes") return null;
  const spec = header.slice(at + 1);
  const out = [];
  if (spec.trim() === "") return out;
  const bound = (s) => {
    s = s.trim();
    if (s === "") return undefined;
    return /^\d+$/.test(s) ? Number(s) : NaN;
  };
  for (const part of spec.split(",")) {
    const dash = part.indexOf("-");
    if (dash < 0) return null;
    const first = bound(part.slice(0, dash));
    const last = bound(part.slice(dash + 1));
    if (Number.isNaN(first) || Number.isNaN(last)) return null;
    if (first !== undefined) {
      if (first >= size || (last !== undefined && first > last)) return null;
      out.push([first, last === undefined ? size - 1 : Math.min(last, size - 1)]);
    } else if (last === undefined) {
      return null;
    } else if (last >= size) {
      return [];
    } else if (last > 0) {
      out.push([size - last, size - 1]);
    }
  }
  return out;
}

function entityTag(value) {
  let v = value.trim();
  if (v.startsWith("W/")) v = v.slice(2);
  if (v.length < 3 || !v.startsWith('"') || !v.endsWith('"')) return null;
  return v.slice(1, -1);
}

function notModified(request, headers) {
  const inm = request.headers.get("if-none-match");
  const etag = headers.get("etag") ? entityTag(headers.get("etag")) : null;
  if (inm !== null && etag !== null && (inm.trim() === "*" || inm.split(",").some((t) => entityTag(t) === etag))) {
    return true;
  }
  const modified = dateMs(headers.get("last-modified"));
  const since = dateMs(request.headers.get("if-modified-since"));
  return modified !== null && since !== null && modified <= since;
}

// A response serialized as HTTP/1.1: status, text, headers and the body after the blank line.
function parseResponse(bytes) {
  let end = -1;
  for (let i = 0; i + 3 < bytes.length && i < 64 << 10; i++) {
    if (bytes[i] === 13 && bytes[i + 1] === 10 && bytes[i + 2] === 13 && bytes[i + 3] === 10) {
      end = i;
      break;
    }
  }
  if (end < 0) return null;
  let head = "";
  for (let i = 0; i < end; i++) head += String.fromCharCode(bytes[i]);
  const lines = head.split("\r\n");
  const status = /^HTTP\/1\.[01] (\d{3})(?: (.*))?$/.exec(lines[0]);
  if (!status) return null;
  const headers = new Headers();
  for (const line of lines.slice(1)) {
    const colon = line.indexOf(":");
    if (colon <= 0) return null;
    try {
      headers.append(line.slice(0, colon).trim(), line.slice(colon + 1).trim());
    } catch {
      return null;
    }
  }
  return { status: Number(status[1]), text: status[2] ?? "", headers, body: bytes.subarray(end + 4) };
}

const miss = () => new Response(null, { status: 504, headers: { "cf-cache-status": "MISS" } });

function match(request, key) {
  const entry = fresh(key, Date.now());
  if (!entry) return miss();
  const headers = new Headers(entry.headers);
  headers.set("cf-cache-status", "HIT");
  const size = entry.body.length;
  const range = request.headers.get("range");
  const wanted = range === null ? [] : ranges(range, size);
  if (wanted === null) {
    headers.delete("content-length");
    headers.set("content-range", `bytes */${size}`);
    return new Response(null, { status: 416, headers });
  }
  if (notModified(request, headers)) {
    headers.delete("content-length");
    return new Response(null, { status: 304, headers });
  }
  if (wanted.length === 0) {
    headers.set("content-length", String(size));
    const nobody = entry.status === 204 || entry.status === 304;
    return new Response(nobody ? null : entry.body.slice(), { status: entry.status, statusText: entry.text, headers });
  }
  if (wanted.length === 1) {
    const [first, last] = wanted[0];
    headers.set("content-range", `bytes ${first}-${last}/${size}`);
    headers.set("content-length", String(last - first + 1));
    return new Response(entry.body.slice(first, last + 1), { status: 206, statusText: "Partial Content", headers });
  }
  const boundary = `opngw-boundary-${crypto.randomUUID().replaceAll("-", "")}`;
  const type = headers.get("content-type");
  const encoder = new TextEncoder();
  const chunks = [];
  for (const [first, last] of wanted) {
    let head = `--${boundary}\r\n`;
    if (type) head += `Content-Type: ${type}\r\n`;
    head += `Content-Range: bytes ${first}-${last}/${size}\r\n\r\n`;
    chunks.push(encoder.encode(head), entry.body.subarray(first, last + 1), encoder.encode("\r\n"));
  }
  chunks.push(encoder.encode(`--${boundary}--`));
  const length = chunks.reduce((n, c) => n + c.length, 0);
  const body = new Uint8Array(length);
  let at = 0;
  for (const c of chunks) {
    body.set(c, at);
    at += c.length;
  }
  headers.set("content-type", `multipart/byteranges; boundary=${boundary}`);
  headers.set("content-length", String(length));
  return new Response(body, { status: 206, statusText: "Partial Content", headers });
}

async function put(request, key, partition) {
  const declared = Number(request.headers.get("content-length") ?? "0");
  if (declared > ENTRY + (64 << 10)) return new Response(null, { status: 413 });
  const bytes = new Uint8Array(await request.arrayBuffer());
  const parsed = parseResponse(bytes);
  if (!parsed) return new Response(null, { status: 400 });
  const now = Date.now();
  const ttl = lifetime(parsed.status, parsed.headers, request.headers.has("authorization"), now);
  const length = parsed.headers.get("content-length");
  if (ttl === null || parsed.body.length > ENTRY) return new Response(null, { status: 413 });
  if (length !== null && Number(length) !== parsed.body.length) return new Response(null, { status: 400 });
  if (ttl === 0) {
    drop(key);
    return new Response(null, { status: 204 });
  }
  const body = parsed.body.slice();
  const headers = [...parsed.headers];
  const size = body.length + headers.reduce((n, [k, v]) => n + k.length + v.length, 0) + key.length;
  drop(key);
  // Room in the environment's share and in the host's, least recently used first.
  for (const [k, e] of entries) {
    if (total + size <= TOTAL && (used.get(partition) ?? 0) + size <= PARTITION) break;
    if (total + size > TOTAL || e.partition === partition) drop(k);
  }
  if (total + size > TOTAL || (used.get(partition) ?? 0) + size > PARTITION) return new Response(null, { status: 413 });
  entries.set(key, { partition, size, expires: now + ttl, status: parsed.status, text: parsed.text, headers, body });
  total += size;
  used.set(partition, (used.get(partition) ?? 0) + size);
  return new Response(null, { status: 204 });
}

export default {
  async fetch(request, env, ctx) {
    const partition = String(ctx?.props?.partition ?? "");
    const key = keyOf(request, partition);
    switch (request.method) {
      case "GET":
        return match(request, key);
      case "PUT":
        return put(request, key, partition);
      case "PURGE": {
        const found = fresh(key, Date.now()) !== null;
        drop(key);
        return new Response(null, { status: found ? 200 : 404 });
      }
      default:
        return new Response(null, { status: 405 });
    }
  },
};

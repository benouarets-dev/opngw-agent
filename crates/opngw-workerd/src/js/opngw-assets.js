// Generated assets worker of an opngw isolate (opngw ADR-0122 §5): serves a Workers project's
// static assets like Cloudflare does: html_handling, not_found_handling, _headers, _redirects,
// ETags. The files are in the disk service `FILES`; `__ASSETS__` is the build's manifest.
// The entry module asks with `x-opngw-assets: probe` and gets `x-opngw-assets-miss: 1` instead of
// the not-found handling when no asset matches (then the Worker answers).
const CONFIG = __ASSETS__;
const FILES = CONFIG.files ?? {};
const has = (path) => Object.prototype.hasOwnProperty.call(FILES, path);
const CACHE = "public, max-age=0, must-revalidate";

// Where a path leads: { file } to serve, { redirect } to send, or null.
function resolve(path) {
  const mode = CONFIG.html_handling ?? "auto-trailing-slash";
  if (mode === "none") return has(path) ? { file: path } : null;
  if (path.endsWith("/index.html")) {
    const dir = path.slice(0, -"index.html".length);
    if (has(path)) {
      return mode === "drop-trailing-slash" && dir !== "/"
        ? { redirect: dir.slice(0, -1) }
        : { redirect: dir };
    }
  } else if (path.endsWith(".html") && has(path)) {
    const bare = path.slice(0, -".html".length);
    return mode === "force-trailing-slash" ? { redirect: `${bare}/` } : { redirect: bare };
  }
  if (path.endsWith("/")) {
    const index = `${path}index.html`;
    const html = path === "/" ? null : `${path.slice(0, -1)}.html`;
    if (mode === "drop-trailing-slash" && path !== "/") {
      if (has(index) || (html && has(html))) return { redirect: path.slice(0, -1) };
      return null;
    }
    if (has(index)) return { file: index };
    if (html && has(html)) {
      return mode === "force-trailing-slash" ? { file: html } : { redirect: path.slice(0, -1) };
    }
    return null;
  }
  if (has(path)) return { file: path };
  const html = `${path}.html`;
  const index = `${path}/index.html`;
  if (mode === "force-trailing-slash") {
    if (has(html) || has(index)) return { redirect: `${path}/` };
    return null;
  }
  if (has(html)) return { file: html };
  if (has(index)) return mode === "drop-trailing-slash" ? { file: index } : { redirect: `${path}/` };
  return null;
}

// The nearest 404.html upwards from a path.
function notFoundPage(path) {
  let dir = path.endsWith("/") ? path : path.slice(0, path.lastIndexOf("/") + 1);
  for (;;) {
    if (has(`${dir}404.html`)) return `${dir}404.html`;
    if (dir === "/") return null;
    dir = dir.slice(0, dir.slice(0, -1).lastIndexOf("/") + 1);
  }
}

// `_redirects`: `<from> <to> [status]`, `*` splats (`:splat`) and `:placeholders`.
const REDIRECTS = String(CONFIG.redirects ?? "")
  .split("\n")
  .map((l) => l.trim())
  .filter((l) => l && !l.startsWith("#"))
  .map((l) => l.split(/\s+/))
  .filter((p) => p.length >= 2)
  .map(([from, to, status]) => ({ from, to, status: Number(status ?? 302) }));

function pattern(from) {
  const names = [];
  const source = from
    .split("/")
    .map((part) => {
      if (part === "*") {
        names.push("splat");
        return "(.*)";
      }
      if (part.startsWith(":")) {
        names.push(part.slice(1));
        return "([^/]+)";
      }
      return part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    })
    .join("/");
  return { re: new RegExp(`^${source}$`), names };
}

function redirectFor(url) {
  for (const r of REDIRECTS) {
    const absolute = /^https?:\/\//.test(r.from);
    const subject = absolute ? `${url.origin}${url.pathname}` : url.pathname;
    const { re, names } = pattern(r.from);
    const m = re.exec(subject);
    if (!m) continue;
    let to = r.to;
    names.forEach((name, i) => {
      to = to.replaceAll(name === "splat" ? ":splat" : `:${name}`, m[i + 1]);
    });
    return { to, status: r.status };
  }
  return null;
}

// `_headers`: a path pattern line, then indented `Name: value` or `! Name` lines.
const HEADER_RULES = [];
{
  let current = null;
  for (const raw of String(CONFIG.headers ?? "").split("\n")) {
    if (!raw.trim() || raw.trim().startsWith("#")) continue;
    if (!/^\s/.test(raw)) {
      current = { ...pattern(raw.trim()), set: [], remove: [] };
      HEADER_RULES.push(current);
    } else if (current) {
      const line = raw.trim();
      if (line.startsWith("!")) current.remove.push(line.slice(1).trim());
      else {
        const at = line.indexOf(":");
        if (at > 0) current.set.push([line.slice(0, at).trim(), line.slice(at + 1).trim()]);
      }
    }
  }
}

function withHeaders(response, url) {
  if (HEADER_RULES.length === 0) return response;
  const headers = new Headers(response.headers);
  for (const rule of HEADER_RULES) {
    if (!rule.re.test(url.pathname)) continue;
    for (const name of rule.remove) headers.delete(name);
    for (const [name, value] of rule.set) headers.append(name, value);
  }
  return new Response(response.body, { status: response.status, statusText: response.statusText, headers });
}

async function serve(env, request, path, status = 200) {
  const meta = FILES[path];
  const etag = `"${meta.etag}"`;
  const headers = new Headers({ "content-type": meta.type, etag, "cache-control": CACHE });
  if (status === 200 && (request.headers.get("if-none-match") ?? "").split(",").some((t) => t.trim().replace(/^W\//, "") === etag)) {
    return new Response(null, { status: 304, headers });
  }
  if (request.method === "HEAD") {
    headers.set("content-length", String(meta.size));
    return new Response(null, { status, headers });
  }
  const file = await env.FILES.fetch(`http://assets${path.split("/").map(encodeURIComponent).join("/")}`);
  if (!file.ok) return new Response("Not Found", { status: 404 });
  return new Response(file.body, { status, headers });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const probe = request.headers.get("x-opngw-assets") === "probe";
    const miss = () => new Response(null, { status: 404, headers: { "x-opngw-assets-miss": "1" } });
    if (request.method !== "GET" && request.method !== "HEAD") {
      return probe ? miss() : new Response("Method Not Allowed", { status: 405, headers: { allow: "GET, HEAD" } });
    }
    let path;
    try {
      path = decodeURIComponent(url.pathname);
    } catch {
      return new Response("Bad Request", { status: 400 });
    }
    const redirect = redirectFor(url);
    if (redirect && redirect.status === 200 && has(redirect.to)) {
      return withHeaders(await serve(env, request, redirect.to), url);
    }
    if (redirect) {
      return withHeaders(new Response(null, { status: redirect.status, headers: { location: redirect.to } }), url);
    }
    const found = resolve(path);
    if (found?.redirect) {
      // Permanent: the canonical form of an HTML path never changes for a deployment.
      return withHeaders(new Response(null, { status: 308, headers: { location: `${found.redirect}${url.search}` } }), url);
    }
    if (found?.file) return withHeaders(await serve(env, request, found.file), url);
    const mode = CONFIG.not_found_handling ?? "none";
    const navigation = request.headers.get("sec-fetch-mode") === "navigate";
    if (mode === "single-page-application" && has("/index.html") && (!probe || navigation)) {
      return withHeaders(await serve(env, request, "/index.html"), url);
    }
    if (probe) return miss();
    if (mode === "404-page") {
      const page = notFoundPage(path);
      if (page) return withHeaders(await serve(env, request, page, 404), url);
    }
    return new Response("Not Found", { status: 404 });
  },
};

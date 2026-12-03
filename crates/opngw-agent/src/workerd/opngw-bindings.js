// @opngw/sdk dist/workerd-bindings.js, opngw-sdk commit b86b808 (AGPL-3.0-only). Vendored: the
// runner loads it into workerd as the internal module opngw:bindings (opngw ADR-0086).
// src/errors.ts
var OpngwError = class extends Error {
  name = "OpngwError";
  /** Machine-readable code: the RPC error code (`invalid`, `not_found`, …) or one of the SDK's. */
  code;
  /** HTTP status of the RPC response, `0` for errors raised before or without a request. */
  status;
  constructor(code, message, status = 0, options) {
    super(message, options);
    this.code = code;
    this.status = status;
  }
};
var BindingNotFoundError = class extends OpngwError {
  name = "BindingNotFoundError";
};
var WrongKindError = class extends OpngwError {
  name = "WrongKindError";
};
var InvalidRequestError = class extends OpngwError {
  name = "InvalidRequestError";
};
var NotFoundError = class extends OpngwError {
  name = "NotFoundError";
};
var TooLargeError = class extends OpngwError {
  name = "TooLargeError";
};
var UnavailableError = class extends OpngwError {
  name = "UnavailableError";
};
var TimeoutError = class extends OpngwError {
  name = "TimeoutError";
};
var SqliteError = class extends OpngwError {
  name = "SqliteError";
};
var ConfigurationError = class extends OpngwError {
  name = "ConfigurationError";
};

// src/bucket.ts
function rangeHeader(range) {
  if ("suffix" in range) return `bytes=-${range.suffix}`;
  if (range.length === void 0) return `bytes=${range.offset}-`;
  return `bytes=${range.offset}-${range.offset + range.length - 1}`;
}
function toObject(o) {
  const obj = {
    key: o.key,
    size: o.size,
    etag: o.etag,
    httpEtag: `"${o.etag}"`,
    uploaded: o.uploaded,
    httpMetadata: o.contentType ? { contentType: o.contentType } : {},
    customMetadata: o.customMetadata
  };
  if (o.range) obj.range = o.range;
  return obj;
}
function withBody(object, stream) {
  const response = new Response(stream);
  return Object.assign(object, {
    get body() {
      return response.body ?? new ReadableStream();
    },
    get bodyUsed() {
      return response.bodyUsed;
    },
    arrayBuffer: () => response.arrayBuffer(),
    bytes: async () => new Uint8Array(await response.arrayBuffer()),
    text: () => response.text(),
    json: () => response.json(),
    blob: () => response.blob()
  });
}
function validateKey(key) {
  if (!key) throw new InvalidRequestError("invalid", "an object key must not be empty");
}
var BucketBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "bucket";
  /** The object with a streamed body, or `null` when it does not exist. */
  async get(key, options = {}) {
    validateKey(key);
    const found = await this.backend.get(
      key,
      options.range ? { range: rangeHeader(options.range) } : {}
    );
    if (!found) return null;
    return withBody(toObject(found.object), found.body ?? new ReadableStream());
  }
  /** Metadata only, or `null` when the object does not exist. */
  async head(key) {
    validateKey(key);
    const found = await this.backend.get(key, { head: true });
    return found ? toObject(found.object) : null;
  }
  /** Stores an object; streams are sent as they are read (≤ 5 GiB). */
  async put(key, value, options = {}) {
    validateKey(key);
    let body;
    let contentType = options.httpMetadata?.contentType;
    if (value === null || typeof value === "string" || value instanceof ReadableStream) {
      body = value;
    } else if (value instanceof Blob) {
      body = value;
      contentType ??= value.type || void 0;
    } else if (value instanceof ArrayBuffer) {
      body = value;
    } else {
      body = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    }
    const put = {};
    if (contentType) put.contentType = contentType;
    if (options.customMetadata) put.customMetadata = options.customMetadata;
    const stored = await this.backend.put(key, body, put);
    return {
      key: stored.key,
      size: stored.size,
      etag: stored.etag,
      httpEtag: `"${stored.etag}"`,
      uploaded: /* @__PURE__ */ new Date(),
      httpMetadata: contentType ? { contentType } : {},
      customMetadata: options.customMetadata ?? {}
    };
  }
  /** Deletes one or more objects; missing objects are not an error. */
  async delete(keys) {
    const list = Array.isArray(keys) ? keys : [keys];
    list.forEach(validateKey);
    await Promise.all(list.map((k) => this.backend.delete(k)));
  }
  /** One page of objects; pass `cursor` to continue while `truncated` is true. */
  async list(options = {}) {
    if (options.limit !== void 0 && (options.limit < 1 || options.limit > 1e3)) {
      throw new InvalidRequestError("invalid", "limit must be between 1 and 1000");
    }
    const page = await this.backend.list(options);
    const listing = {
      objects: page.objects.map((o) => ({
        key: o.key,
        size: o.size,
        etag: o.etag,
        httpEtag: `"${o.etag}"`,
        uploaded: o.uploaded,
        httpMetadata: {},
        customMetadata: {}
      })),
      delimitedPrefixes: page.prefixes,
      truncated: page.truncated
    };
    if (page.cursor !== void 0) listing.cursor = page.cursor;
    return listing;
  }
};
function rpcBucketBackend(rpc, name) {
  return {
    get: (key, options) => rpc.bucketGet(name, key, options),
    put: (key, body, options) => rpc.bucketPut(name, key, body, options),
    delete: (key) => rpc.bucketDelete(name, key),
    list: (options) => rpc.bucketList(name, options)
  };
}

// src/split.ts
function splitStatements(text) {
  const out = [];
  let start = 0;
  let i = 0;
  let meaningful = false;
  const push = (end) => {
    const stmt = text.slice(start, end).trim();
    if (meaningful && stmt) out.push(stmt);
    meaningful = false;
  };
  while (i < text.length) {
    const c = text[i];
    const next = text[i + 1];
    if (c === "-" && next === "-") {
      const nl = text.indexOf("\n", i);
      i = nl === -1 ? text.length : nl + 1;
      continue;
    }
    if (c === "/" && next === "*") {
      const end = text.indexOf("*/", i + 2);
      i = end === -1 ? text.length : end + 2;
      continue;
    }
    if (c === "'" || c === '"' || c === "`" || c === "[") {
      const close = c === "[" ? "]" : c;
      let j = i + 1;
      while (j < text.length) {
        if (text[j] === close) {
          if (close !== "]" && text[j + 1] === close) {
            j += 2;
            continue;
          }
          break;
        }
        j++;
      }
      meaningful = true;
      i = j + 1;
      continue;
    }
    if (c === "$") {
      const m = /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/.exec(text.slice(i));
      if (m) {
        const tag = m[0];
        const end = text.indexOf(tag, i + tag.length);
        meaningful = true;
        i = end === -1 ? text.length : end + tag.length;
        continue;
      }
    }
    if (c === ";") {
      push(i);
      start = i + 1;
      i++;
      continue;
    }
    if (!/\s/.test(c)) meaningful = true;
    i++;
  }
  push(text.length);
  return out;
}

// src/base64.ts
var ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
var LOOKUP = new Uint8Array(128).fill(255);
for (let i = 0; i < ALPHABET.length; i++) LOOKUP[ALPHABET.charCodeAt(i)] = i;
function encodeBase64(bytes) {
  let out = "";
  let i = 0;
  for (; i + 2 < bytes.length; i += 3) {
    const n = bytes[i] << 16 | bytes[i + 1] << 8 | bytes[i + 2];
    out += ALPHABET[n >> 18 & 63] + ALPHABET[n >> 12 & 63] + ALPHABET[n >> 6 & 63] + ALPHABET[n & 63];
  }
  const rest = bytes.length - i;
  if (rest === 1) {
    const n = bytes[i] << 16;
    out += ALPHABET[n >> 18 & 63] + ALPHABET[n >> 12 & 63] + "==";
  } else if (rest === 2) {
    const n = bytes[i] << 16 | bytes[i + 1] << 8;
    out += ALPHABET[n >> 18 & 63] + ALPHABET[n >> 12 & 63] + ALPHABET[n >> 6 & 63] + "=";
  }
  return out;
}
function decodeBase64(text) {
  const clean = text.replace(/[\s=]/g, "");
  const out = new Uint8Array(Math.floor(clean.length * 3 / 4));
  let bits = 0;
  let value = 0;
  let o = 0;
  for (let i = 0; i < clean.length; i++) {
    const code = clean.charCodeAt(i);
    const v = code < 128 ? LOOKUP[code] : 255;
    if (v === 255) throw new TypeError("invalid base64");
    value = value << 6 | v;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out[o++] = value >> bits & 255;
    }
  }
  return out.subarray(0, o);
}

// src/values.ts
var WireBigInt = class {
  constructor(value) {
    this.value = value;
  }
};
function encodeValue(value) {
  if (value === null || value === void 0) return null;
  switch (typeof value) {
    case "number":
      if (!Number.isFinite(value)) throw new TypeError(`cannot bind ${String(value)}`);
      return value;
    case "string":
      return value;
    case "boolean":
      return value ? 1 : 0;
    case "bigint":
      return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : new WireBigInt(value);
  }
  if (value instanceof Uint8Array) return { blob: encodeBase64(value) };
  if (value instanceof ArrayBuffer) return { blob: encodeBase64(new Uint8Array(value)) };
  throw new TypeError(`cannot bind a value of type ${Object.prototype.toString.call(value)}`);
}
function decodeValue(value) {
  if (value === null || typeof value === "number" || typeof value === "string") return value;
  if (typeof value === "boolean") return value ? 1 : 0;
  if (typeof value === "object" && "blob" in value && typeof value.blob === "string") {
    return decodeBase64(value.blob);
  }
  throw new TypeError(`unexpected value in a SQLite result: ${JSON.stringify(value)}`);
}
var BIGINT_MARK = "\0opngw-bigint:";
function toJson(body) {
  const text = JSON.stringify(
    body,
    (_key, value) => value instanceof WireBigInt ? BIGINT_MARK + value.value.toString() : value
  );
  return text.includes(BIGINT_MARK) ? text.replace(/"\\u0000opngw-bigint:(-?\d+)"/g, "$1") : text;
}

// src/sqlite.ts
function toMeta(meta) {
  return {
    changes: meta?.changes ?? 0,
    last_row_id: meta?.last_row_id ?? 0,
    duration: meta?.duration_ms ?? 0
  };
}
function toRaw(result) {
  return {
    columns: result.columns,
    rows: result.rows.map((row) => row.map(decodeValue)),
    meta: toMeta(result.meta)
  };
}
function toObjects(raw) {
  return raw.rows.map((row) => {
    const obj = {};
    raw.columns.forEach((name, i) => {
      obj[name] = row[i] ?? null;
    });
    return obj;
  });
}
var SqlitePreparedStatement = class _SqlitePreparedStatement {
  constructor(db, sql, params = []) {
    this.db = db;
    this.sql = sql;
    this.params = params;
  }
  bind(...values) {
    return new _SqlitePreparedStatement(this.db, this.sql, values);
  }
  /** @internal */
  toWire() {
    return { sql: this.sql, params: this.params.map(encodeValue) };
  }
  /** All rows as objects. */
  async all() {
    const raw = await this.db.executeOne(this);
    return { results: toObjects(raw), success: true, meta: raw.meta };
  }
  async first(column) {
    const raw = await this.db.executeOne(this);
    const [row] = toObjects(raw);
    if (!row) return null;
    if (column === void 0) return row;
    if (!(column in row)) {
      throw new OpngwError("invalid", `column ${column} is not in the result`);
    }
    return row[column] ?? null;
  }
  /** Runs the statement; the result carries meta data and no rows. */
  async run() {
    const raw = await this.db.executeOne(this);
    return { results: [], success: true, meta: raw.meta };
  }
  async raw(options) {
    const raw = await this.db.executeOne(this);
    const rows = raw.rows;
    return options?.columnNames ? [raw.columns, ...rows] : rows;
  }
};
var SqliteBinding = class {
  constructor(name, executor) {
    this.name = name;
    this.executor = executor;
  }
  kind = "sqlite";
  prepare(sql) {
    return new SqlitePreparedStatement(this, sql);
  }
  /** Runs the statements in one transaction: all or none. */
  async batch(statements) {
    if (statements.length === 0) return [];
    const results = await this.executor.query(statements.map((s) => s.toWire()));
    return results.map((r) => {
      const raw = toRaw(r);
      return { results: toObjects(raw), success: true, meta: raw.meta };
    });
  }
  /**
   * Runs SQL text without parameters, split at top-level semicolons, as one transaction.
   * Trigger bodies with inner semicolons are not split correctly: use `prepare()` for those.
   */
  async exec(sql) {
    const statements = splitStatements(sql);
    if (statements.length === 0) return { count: 0, duration: 0 };
    const results = await this.executor.query(statements.map((s) => ({ sql: s, params: [] })));
    return {
      count: results.length,
      duration: results.reduce((sum, r) => sum + (r.meta?.duration_ms ?? 0), 0)
    };
  }
  /**
   * Runs statements in one transaction and returns raw results (columns, rows as arrays, meta).
   * Not part of D1: drivers such as Strata's use it to keep duplicate column names apart.
   */
  async execute(statements) {
    if (statements.length === 0) return [];
    const wire = statements.map((s) => ({ sql: s.sql, params: (s.params ?? []).map(encodeValue) }));
    return (await this.executor.query(wire)).map(toRaw);
  }
  /** @internal */
  async executeOne(statement) {
    const [result] = await this.executor.query([statement.toWire()]);
    if (!result) throw new OpngwError("invalid", "the SQLite query API returned no result");
    return toRaw(result);
  }
};

// src/transport.ts
var META_PREFIX = "x-opngw-meta-";
async function errorFromResponse(response, context) {
  let code = `http_${response.status}`;
  let message = response.statusText || `HTTP ${response.status}`;
  try {
    const body = await response.json();
    if (typeof body.error?.code === "string") code = body.error.code;
    if (typeof body.error?.message === "string") message = body.error.message;
  } catch {
  }
  const text = `${context}: ${message}`;
  const status = response.status;
  switch (code) {
    case "invalid":
      return new InvalidRequestError(code, text, status);
    case "not_found":
      return context.startsWith("bucket") && !/binding/i.test(message) ? new NotFoundError(code, text, status) : new BindingNotFoundError(code, text, status);
    case "wrong_kind":
      return new WrongKindError(code, text, status);
    case "too_large":
      return new TooLargeError(code, text, status);
    case "unavailable":
      return new UnavailableError(code, text, status);
    case "timeout":
      return new TimeoutError(code, text, status);
  }
  return context.includes("sqlite") ? new SqliteError(code, text, status) : new OpngwError(code, text, status);
}
function networkError(context, cause) {
  const detail = cause instanceof Error ? cause.message : String(cause);
  return new UnavailableError("unavailable", `${context}: ${detail}`, 0, { cause });
}
function encodeKey(key) {
  return key.split("/").map(encodeURIComponent).join("/");
}
var BindingsRpc = class {
  baseUrl;
  fetch;
  constructor(baseUrl, fetchImpl) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.fetch = fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
  }
  async call(url, init, context) {
    let response;
    try {
      response = await this.fetch(url, init);
    } catch (cause) {
      throw networkError(context, cause);
    }
    return response;
  }
  async expectOk(response, context) {
    if (!response.ok) throw await errorFromResponse(response, context);
    return response;
  }
  async listBindings() {
    const ctx = "bindings";
    const res = await this.expectOk(await this.call(`${this.baseUrl}/v1/bindings`, {}, ctx), ctx);
    return await res.json();
  }
  // --- SQLite -------------------------------------------------------------------------------
  sqliteUrl(name) {
    return `${this.baseUrl}/v1/sqlite/${encodeURIComponent(name)}/query`;
  }
  /** `POST /v1/sqlite/{name}/query`: one statement, or a batch in one transaction. */
  sqliteQuery(name, statements) {
    return postSqliteQuery(this.fetch, this.sqliteUrl(name), {}, statements, `sqlite ${name}`);
  }
  // --- Buckets ------------------------------------------------------------------------------
  objectUrl(name, key) {
    return `${this.baseUrl}/v1/buckets/${encodeURIComponent(name)}/objects/${encodeKey(key)}`;
  }
  /** `GET`/`HEAD` of an object; `null` for a missing object. */
  async bucketGet(name, key, options) {
    const ctx = `bucket ${name}`;
    const headers = {};
    if (options.range) headers.range = options.range;
    const res = await this.call(
      this.objectUrl(name, key),
      { method: options.head ? "HEAD" : "GET", headers },
      ctx
    );
    if (res.status === 404) {
      if (options.head) return null;
      const err = await errorFromResponse(res, ctx);
      if (err instanceof BindingNotFoundError) throw err;
      return null;
    }
    await this.expectOk(res, ctx);
    return { object: objectFromHeaders(key, res.headers), body: options.head ? null : res.body };
  }
  /** `PUT` of an object with a streamed or buffered body. */
  async bucketPut(name, key, body, options) {
    const ctx = `bucket ${name}`;
    const headers = {};
    if (options.contentType) headers["content-type"] = options.contentType;
    for (const [k, v] of Object.entries(options.customMetadata ?? {})) {
      headers[META_PREFIX + k.toLowerCase()] = v;
    }
    const init = { method: "PUT", headers, body };
    if (body instanceof ReadableStream) init.duplex = "half";
    const res = await this.expectOk(await this.call(this.objectUrl(name, key), init, ctx), ctx);
    return await res.json();
  }
  /** `DELETE` of an object (`204`, also for a missing object). */
  async bucketDelete(name, key) {
    const ctx = `bucket ${name}`;
    const res = await this.call(this.objectUrl(name, key), { method: "DELETE" }, ctx);
    await this.expectOk(res, ctx);
    await res.body?.cancel();
  }
  /** `GET /v1/buckets/{name}/objects?prefix=&delimiter=&cursor=&limit=`. */
  async bucketList(name, options) {
    const ctx = `bucket ${name}`;
    const query = new URLSearchParams();
    if (options.prefix !== void 0) query.set("prefix", options.prefix);
    if (options.delimiter !== void 0) query.set("delimiter", options.delimiter);
    if (options.cursor !== void 0) query.set("cursor", options.cursor);
    if (options.limit !== void 0) query.set("limit", String(options.limit));
    const qs = query.size ? `?${query.toString()}` : "";
    const url = `${this.baseUrl}/v1/buckets/${encodeURIComponent(name)}/objects${qs}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    const body = await res.json();
    return {
      objects: body.objects.map((o) => ({ ...o, uploaded: new Date(o.uploaded) })),
      prefixes: body.prefixes ?? [],
      truncated: body.truncated,
      cursor: body.cursor ?? void 0
    };
  }
  // --- PostgreSQL ---------------------------------------------------------------------------
  /** `GET /v1/postgres/{name}?role=app|owner`. */
  async postgres(name, role) {
    const ctx = `postgres ${name}`;
    const url = `${this.baseUrl}/v1/postgres/${encodeURIComponent(name)}?role=${role}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    const body = await res.json();
    return {
      connectionString: body.connection_string,
      host: body.host,
      port: body.port,
      database: body.database,
      user: body.user,
      password: body.password
    };
  }
};
async function postSqliteQuery(fetchImpl, url, headers, statements, context) {
  const body = statements.length === 1 ? statements[0] : { batch: statements };
  let res;
  try {
    res = await fetchImpl(url, {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: toJson(body)
    });
  } catch (cause) {
    throw networkError(context, cause);
  }
  if (!res.ok) throw await errorFromResponse(res, context);
  const parsed = await res.json();
  return parsed.results;
}
function objectFromHeaders(key, headers) {
  const customMetadata = {};
  headers.forEach((value, name) => {
    if (name.startsWith(META_PREFIX)) customMetadata[name.slice(META_PREFIX.length)] = value;
  });
  const modified = headers.get("last-modified");
  const contentRange = headers.get("content-range");
  const length = Number(headers.get("content-length") ?? "0");
  let size = length;
  let range;
  const m = contentRange ? /bytes (\d+)-(\d+)\/(\d+|\*)/.exec(contentRange) : null;
  if (m) {
    range = { offset: Number(m[1]), length: Number(m[2]) - Number(m[1]) + 1 };
    if (m[3] !== "*") size = Number(m[3]);
  }
  return {
    key,
    size,
    etag: (headers.get("etag") ?? "").replace(/^W\//, "").replace(/"/g, ""),
    uploaded: modified ? new Date(modified) : /* @__PURE__ */ new Date(0),
    contentType: headers.get("content-type") ?? void 0,
    customMetadata,
    range
  };
}

// src/workerd.ts
var BASE = "http://opngw-bindings";
function rpcOf(env) {
  return new BindingsRpc(BASE, (input, init) => env.rpc.fetch(input, init));
}
function sqlite(env) {
  const rpc = rpcOf(env);
  return new SqliteBinding(env.name, {
    query: (statements) => rpc.sqliteQuery(env.name, statements)
  });
}
function bucket(env) {
  return new BucketBinding(env.name, rpcBucketBackend(rpcOf(env), env.name));
}
function postgres(env) {
  const fail = () => {
    throw new ConfigurationError(
      "unsupported_in_isolates",
      `binding ${env.name}: PostgreSQL bindings are not available in isolates yet (opngw ADR-0086); use a container component`
    );
  };
  return new Proxy(
    { kind: "postgres", name: env.name },
    {
      get(target, prop) {
        if (prop === "kind" || prop === "name") return target[prop];
        if (typeof prop === "symbol" || prop === "then" || prop === "toJSON") return void 0;
        return fail();
      }
    }
  );
}
export {
  bucket,
  postgres,
  sqlite
};

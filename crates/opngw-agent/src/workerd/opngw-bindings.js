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
var ObjectNotFoundError = class extends NotFoundError {
  name = "ObjectNotFoundError";
};
var InstanceNotFoundError = class extends NotFoundError {
  name = "InstanceNotFoundError";
};
var WorkflowNotFoundError = class extends NotFoundError {
  name = "WorkflowNotFoundError";
};
var InstanceExistsError = class extends OpngwError {
  name = "InstanceExistsError";
};
var InstanceFinishedError = class extends OpngwError {
  name = "InstanceFinishedError";
};
var InstanceBusyError = class extends OpngwError {
  name = "InstanceBusyError";
};
var UnknownCallError = class extends OpngwError {
  name = "UnknownCallError";
};
var MethodNotAllowedError = class extends OpngwError {
  name = "MethodNotAllowedError";
  /** The `allow` header of the answer, if any. */
  allow;
  constructor(code, message, status = 0, options) {
    super(code, message, status, options);
    this.allow = options?.allow;
  }
};
var PreconditionFailedError = class extends OpngwError {
  name = "PreconditionFailedError";
};
var NotModifiedError = class extends OpngwError {
  name = "NotModifiedError";
};
var RangeNotSatisfiableError = class extends OpngwError {
  name = "RangeNotSatisfiableError";
  size;
  constructor(code, message, status = 0, options) {
    super(code, message, status, options);
    this.size = options?.size;
  }
};
var TooLargeError = class extends OpngwError {
  name = "TooLargeError";
};
var FullError = class extends OpngwError {
  name = "FullError";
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
var bigintTag;
function tag() {
  if (!bigintTag) {
    const t = `opngw-bigint-${Math.random().toString(36).slice(2)}:`;
    bigintTag = { tag: t, mark: "\0" + t, text: new RegExp(`"\\\\u0000${t}(-?\\d+)"`, "g") };
  }
  return bigintTag;
}
function toJson(body) {
  let used;
  const text = JSON.stringify(body, (_key, value) => {
    if (!(value instanceof WireBigInt)) return value;
    used ??= tag();
    return used.mark + value.value.toString();
  });
  return used ? text.replace(used.text, "$1") : text;
}

// src/transport.ts
var HTTP_METADATA_HEADERS = [
  ["contentType", "content-type"],
  ["contentLanguage", "content-language"],
  ["contentDisposition", "content-disposition"],
  ["contentEncoding", "content-encoding"],
  ["cacheControl", "cache-control"]
];
var CONDITION_HEADERS = [
  ["ifMatch", "if-match"],
  ["ifNoneMatch", "if-none-match"],
  ["ifUnmodifiedSince", "if-unmodified-since"],
  ["ifModifiedSince", "if-modified-since"]
];
var META_PREFIX = "x-opngw-meta-";
var KV_METADATA_HEADER = "x-opngw-kv-metadata";
var KV_EXPIRATION_HEADER = "x-opngw-kv-expiration";
var ERROR_HEADER = "x-opngw-error";
function codeOfStatus(status, kind) {
  switch (status) {
    case 304:
      return "not_modified";
    case 400:
      return kind.sqlite ? "sql" : "invalid";
    case 404:
      return kind.object ? "object_not_found" : kind.key ? "key_not_found" : "binding_not_found";
    case 405:
      return "method_not_allowed";
    case 409:
      return "wrong_kind";
    case 412:
      return "precondition_failed";
    case 413:
      return "too_large";
    case 507:
      return "full";
    case 416:
      return "range_not_satisfiable";
    case 502:
    case 503:
      return "unavailable";
    case 408:
    case 504:
      return "timeout";
  }
  return `http_${status}`;
}
async function errorFromResponse(response, context, kind = {}) {
  let code = "";
  let message = "";
  try {
    const body = await response.json();
    if (typeof body.error?.code === "string") code = body.error.code;
    if (typeof body.error?.message === "string") message = body.error.message;
  } catch {
  }
  code ||= response.headers.get(ERROR_HEADER) ?? "";
  code ||= codeOfStatus(response.status, kind);
  message ||= response.statusText || `HTTP ${response.status}`;
  const text = `${context}: ${message}`;
  const status = response.status;
  switch (code) {
    case "invalid":
      return new InvalidRequestError(code, text, status);
    case "binding_not_found":
      return new BindingNotFoundError(code, text, status);
    case "object_not_found":
      return new ObjectNotFoundError(code, text, status);
    case "not_found":
      return kind.object && !/binding/i.test(message) ? new ObjectNotFoundError(code, text, status) : new BindingNotFoundError(code, text, status);
    case "unknown_call":
      return new UnknownCallError(code, text, status);
    case "method_not_allowed": {
      const allow = response.headers.get("allow");
      return new MethodNotAllowedError(code, text, status, allow ? { allow } : {});
    }
    case "wrong_kind":
      return new WrongKindError(code, text, status);
    case "precondition_failed":
      return new PreconditionFailedError(code, text, status);
    case "not_modified":
      return new NotModifiedError(code, text, status);
    case "too_large":
      return new TooLargeError(code, text, status);
    case "range_not_satisfiable": {
      const m = /^bytes \*\/(\d+)$/.exec(response.headers.get("content-range") ?? "");
      return new RangeNotSatisfiableError(code, text, status, m ? { size: Number(m[1]) } : {});
    }
    case "full":
      return new FullError(code, text, status);
    case "instance_not_found":
      return new InstanceNotFoundError(code, text, status);
    case "workflow_not_found":
      return new WorkflowNotFoundError(code, text, status);
    case "instance_exists":
      return new InstanceExistsError(code, text, status);
    case "instance_finished":
      return new InstanceFinishedError(code, text, status);
    case "busy":
      return new InstanceBusyError(code, text, status);
    case "unavailable":
      return new UnavailableError(code, text, status);
    case "timeout":
      return new TimeoutError(code, text, status);
  }
  return kind.sqlite ? new SqliteError(code, text, status) : new OpngwError(code, text, status);
}
function networkError(context, cause) {
  const detail = cause instanceof Error ? cause.message : String(cause);
  return new UnavailableError("unavailable", `${context}: ${detail}`, 0, { cause });
}
var UNRESERVED = /^[A-Za-z0-9\-._~]$/;
function encodeKey(key) {
  let out = "";
  for (const byte of new TextEncoder().encode(key)) {
    const c = String.fromCharCode(byte);
    out += c === "/" || UNRESERVED.test(c) ? c : `%${byte.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  const segments = out.split("/");
  return segments.some((s) => s === "." || s === "..") ? segments.join("%2F") : out;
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
  async expectOk(response, context, kind = {}) {
    if (!response.ok) throw await errorFromResponse(response, context, kind);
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
  /**
   * `GET`/`HEAD` of an object; `null` for a missing object (`object_not_found`). A missing
   * binding throws `BindingNotFoundError`, also for `HEAD` (by the `x-opngw-error` header); a
   * failed condition throws `PreconditionFailedError` (412) or `NotModifiedError` (304).
   */
  async bucketGet(name, key, options) {
    const ctx = `bucket ${name}`;
    const headers = {};
    if (options.range) headers.range = options.range;
    for (const [field, header] of CONDITION_HEADERS) {
      const value = options[field];
      if (value) headers[header] = value;
    }
    const res = await this.call(
      this.objectUrl(name, key),
      { method: options.head ? "HEAD" : "GET", headers },
      ctx
    );
    if (res.status !== 200 && res.status !== 206) {
      const err = await errorFromResponse(res, ctx, { object: true });
      if (err instanceof ObjectNotFoundError) return null;
      throw err;
    }
    return { object: objectFromHeaders(key, res.headers), body: options.head ? null : res.body };
  }
  /** `PUT` of an object; a condition that does not hold throws `PreconditionFailedError`. */
  async bucketPut(name, key, body, options) {
    const ctx = `bucket ${name}`;
    const headers = {};
    for (const [field, header] of CONDITION_HEADERS) {
      const value = options.conditions?.[field];
      if (value) headers[header] = value;
    }
    for (const [field, header] of HTTP_METADATA_HEADERS) {
      const value = options.httpMetadata?.[field];
      if (value) headers[header] = value;
    }
    for (const [k, v] of Object.entries(options.customMetadata ?? {})) {
      headers[META_PREFIX + k.toLowerCase()] = v;
    }
    const init = { method: "PUT", headers, body };
    if (body instanceof ReadableStream) init.duplex = "half";
    const res = await this.expectOk(await this.call(this.objectUrl(name, key), init, ctx), ctx);
    const stored = await res.json();
    return { key: stored.key || key, size: stored.size, etag: stored.etag.replace(/"/g, "") };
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
      objects: body.objects.map((o) => ({
        ...o,
        etag: o.etag.replace(/"/g, ""),
        uploaded: new Date(o.uploaded)
      })),
      prefixes: body.prefixes ?? [],
      truncated: body.truncated,
      cursor: body.cursor ?? void 0
    };
  }
  // --- KV (ADR-0090) ----------------------------------------------------------------------
  kvUrl(name, rest) {
    return `${this.baseUrl}/v1/kv/${encodeURIComponent(name)}/${rest}`;
  }
  /** `GET /v1/kv/{name}/values/{key}`: the value and its metadata, `null` for a missing key. */
  async kvGet(name, key, cacheTtl) {
    const ctx = `kv ${name}`;
    const query = cacheTtl !== void 0 ? `?cache_ttl=${cacheTtl}` : "";
    const res = await this.call(
      this.kvUrl(name, `values/${encodeURIComponent(key)}${query}`),
      {},
      ctx
    );
    if (res.status === 404) {
      const error = await errorFromResponse(res, ctx, { key: true });
      if (error.code === "key_not_found") return null;
      throw error;
    }
    await this.expectOk(res, ctx, { key: true });
    const metadata = res.headers.get(KV_METADATA_HEADER);
    const expiration = res.headers.get(KV_EXPIRATION_HEADER);
    return {
      value: new Uint8Array(await res.arrayBuffer()),
      metadata: metadata === null ? null : JSON.parse(decodeURIComponent(metadata)),
      ...expiration !== null ? { expiration: Number(expiration) } : {}
    };
  }
  /** `PUT /v1/kv/{name}/values/{key}`. */
  async kvPut(name, key, value, options) {
    const ctx = `kv ${name}`;
    const params = new URLSearchParams();
    if (options.expiration !== void 0) params.set("expiration", String(options.expiration));
    if (options.expirationTtl !== void 0) {
      params.set("expiration_ttl", String(options.expirationTtl));
    }
    const query = params.size ? `?${params.toString()}` : "";
    const headers = { "content-type": "application/octet-stream" };
    if (options.metadata !== void 0 && options.metadata !== null) {
      headers[KV_METADATA_HEADER] = encodeURIComponent(JSON.stringify(options.metadata));
    }
    const res = await this.call(
      this.kvUrl(name, `values/${encodeURIComponent(key)}${query}`),
      { method: "PUT", headers, body: value },
      ctx
    );
    await this.expectOk(res, ctx);
  }
  /** `DELETE /v1/kv/{name}/values/{key}`. */
  async kvDelete(name, key) {
    const ctx = `kv ${name}`;
    const res = await this.call(
      this.kvUrl(name, `values/${encodeURIComponent(key)}`),
      { method: "DELETE" },
      ctx
    );
    await this.expectOk(res, ctx);
  }
  /** `GET /v1/kv/{name}/keys?prefix=&cursor=&limit=`. */
  async kvList(name, options) {
    const ctx = `kv ${name}`;
    const params = new URLSearchParams();
    if (options.prefix) params.set("prefix", options.prefix);
    if (options.cursor) params.set("cursor", options.cursor);
    if (options.limit !== void 0) params.set("limit", String(options.limit));
    const query = params.size ? `?${params.toString()}` : "";
    const res = await this.expectOk(await this.call(this.kvUrl(name, `keys${query}`), {}, ctx), ctx);
    const body = await res.json();
    return {
      keys: body.keys,
      complete: body.list_complete,
      ...body.cursor ? { cursor: body.cursor } : {}
    };
  }
  // --- Queues (ADR-0090) ------------------------------------------------------------------
  async queuePost(name, call, body) {
    const ctx = `queue ${name}`;
    const res = await this.expectOk(
      await this.call(
        `${this.baseUrl}/v1/queue/${encodeURIComponent(name)}/${call}`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body)
        },
        ctx
      ),
      ctx
    );
    return res.json();
  }
  /** `POST /v1/queue/{name}/messages` → the messages' ids. */
  async queueSend(name, messages) {
    const answer = await this.queuePost(name, "messages", { messages });
    return answer.ids;
  }
  /** `POST /v1/queue/{name}/pull`. */
  async queuePull(name, options) {
    const body = {};
    if (options.batchSize !== void 0) body.batch_size = options.batchSize;
    if (options.visibilityTimeoutMs !== void 0) {
      body.visibility_timeout_ms = options.visibilityTimeoutMs;
    }
    const answer = await this.queuePost(name, "pull", body);
    return answer.messages;
  }
  /** `POST /v1/queue/{name}/ack`. */
  async queueAck(name, request) {
    return await this.queuePost(name, "ack", {
      acks: request.acks ?? [],
      retries: (request.retries ?? []).map(
        (r) => r.delaySeconds === void 0 ? { lease_id: r.leaseId } : { lease_id: r.leaseId, delay_seconds: r.delaySeconds }
      )
    });
  }
  // --- Workflows (ADR-0091) ---------------------------------------------------------------
  async workflowCall(name, method, rest, body) {
    const ctx = `workflow ${name}`;
    const init = method === "GET" ? {} : {
      method,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body ?? {})
    };
    const url = `${this.baseUrl}/v1/workflow/${encodeURIComponent(name)}/instances${rest}`;
    return this.expectOk(await this.call(url, init, ctx), ctx);
  }
  /** `POST /v1/workflow/{name}/instances` `{"id"?, "params"?}` → `201 {"id", "status"}`. */
  async workflowCreate(name, body) {
    const res = await this.workflowCall(name, "POST", "", body);
    return await res.json();
  }
  /** `GET /v1/workflow/{name}/instances/{id}`. */
  async workflowStatus(name, id) {
    const res = await this.workflowCall(name, "GET", `/${encodeURIComponent(id)}`);
    return await res.json();
  }
  /** `POST /v1/workflow/{name}/instances/{id}/{pause|resume|terminate|restart}`. */
  async workflowAction(name, id, action) {
    const res = await this.workflowCall(name, "POST", `/${encodeURIComponent(id)}/${action}`, {});
    return await res.json();
  }
  /** `POST /v1/workflow/{name}/instances/{id}/events` `{"type", "payload"?}` → `204`. */
  async workflowEvent(name, id, event) {
    const res = await this.workflowCall(name, "POST", `/${encodeURIComponent(id)}/events`, event);
    await res.body?.cancel();
  }
  // --- Services -----------------------------------------------------------------------------
  /** `ANY /v1/service/{name}/{path}` (see {@link serviceCall}). */
  service(name, pathAndQuery, init) {
    return serviceCall(this.fetch, this.baseUrl, name, pathAndQuery, init);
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
var SERVICE_FAILURES = /* @__PURE__ */ new Set([
  "binding_not_found",
  "wrong_kind",
  "unknown_call",
  "invalid",
  "unavailable",
  "timeout"
]);
async function serviceCall(fetchImpl, baseUrl, name, pathAndQuery, init) {
  const ctx = `service ${name}`;
  const path = pathAndQuery.startsWith("/") ? pathAndQuery : `/${pathAndQuery}`;
  const url = `${baseUrl.replace(/\/+$/, "")}/v1/service/${encodeURIComponent(name)}${path}`;
  let response;
  try {
    response = await fetchImpl(url, init);
  } catch (cause) {
    if (init.signal?.aborted) throw cause;
    throw networkError(ctx, cause);
  }
  const code = response.headers.get(ERROR_HEADER);
  if (code && SERVICE_FAILURES.has(code)) throw await errorFromResponse(response, ctx);
  return response;
}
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
  if (!res.ok) throw await errorFromResponse(res, context, { sqlite: true });
  const parsed = await res.json();
  return parsed.results;
}
function objectFromHeaders(key, headers) {
  const customMetadata = {};
  headers.forEach((value, name) => {
    if (name.startsWith(META_PREFIX)) customMetadata[name.slice(META_PREFIX.length)] = value;
  });
  const httpMetadata = {};
  for (const [field, header] of HTTP_METADATA_HEADERS) {
    const value = headers.get(header);
    if (value !== null) httpMetadata[field] = value;
  }
  const modified = headers.get("last-modified");
  const contentRange = headers.get("content-range");
  let size = Number(headers.get("content-length") ?? "0");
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
    httpMetadata,
    customMetadata,
    range
  };
}

// src/bucket.ts
var MAX_KEY_BYTES = 1024;
var MAX_CUSTOM_METADATA_BYTES = 2048;
function nonNegativeInteger(n) {
  return Number.isSafeInteger(n) && n >= 0;
}
function rangeHeader(range) {
  if ("suffix" in range) {
    if (!nonNegativeInteger(range.suffix) || range.suffix === 0) {
      throw new InvalidRequestError("invalid", "a suffix range needs a positive integer suffix");
    }
    return `bytes=-${range.suffix}`;
  }
  if (!nonNegativeInteger(range.offset)) {
    throw new InvalidRequestError("invalid", "a range offset is a non-negative integer");
  }
  if (range.length === void 0) return `bytes=${range.offset}-`;
  if (!nonNegativeInteger(range.length) || range.length === 0) {
    throw new InvalidRequestError("invalid", "a range length is a positive integer");
  }
  return `bytes=${range.offset}-${range.offset + range.length - 1}`;
}
function quoteEtag(etag) {
  const t = etag.trim();
  return t === "*" || t.startsWith('"') || t.startsWith('W/"') ? t : `"${t}"`;
}
function httpDate(date, what) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
    throw new InvalidRequestError("invalid", `onlyIf: ${what} is not a valid Date`);
  }
  return date.toUTCString();
}
function conditions(onlyIf) {
  const out = {};
  if (!onlyIf) return out;
  if (onlyIf instanceof Headers) {
    for (const [field, header] of CONDITION_HEADERS) {
      const value = onlyIf.get(header);
      if (value) out[field] = value;
    }
    return out;
  }
  if (onlyIf.etagMatches) out.ifMatch = quoteEtag(onlyIf.etagMatches);
  if (onlyIf.etagDoesNotMatch) out.ifNoneMatch = quoteEtag(onlyIf.etagDoesNotMatch);
  if (onlyIf.uploadedBefore !== void 0)
    out.ifUnmodifiedSince = httpDate(onlyIf.uploadedBefore, "uploadedBefore");
  if (onlyIf.uploadedAfter !== void 0)
    out.ifModifiedSince = httpDate(onlyIf.uploadedAfter, "uploadedAfter");
  return out;
}
function writeHttpMetadata(headers) {
  for (const [field, header] of HTTP_METADATA_HEADERS) {
    const value = this.httpMetadata[field];
    if (value) headers.set(header, value);
  }
  headers.set("etag", this.httpEtag);
}
function makeObject(o) {
  const obj = {
    key: o.key,
    size: o.size,
    etag: o.etag,
    httpEtag: `"${o.etag}"`,
    uploaded: o.uploaded,
    httpMetadata: o.httpMetadata ?? {},
    customMetadata: o.customMetadata ?? {},
    writeHttpMetadata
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
var LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
function validateKey(key) {
  if (typeof key !== "string" || !key) {
    throw new InvalidRequestError("invalid", "an object key must not be empty");
  }
  if (LONE_SURROGATE.test(key)) {
    throw new InvalidRequestError("invalid", "an object key must be valid Unicode");
  }
  if (new TextEncoder().encode(key).length > MAX_KEY_BYTES) {
    throw new InvalidRequestError("invalid", `an object key has at most ${MAX_KEY_BYTES} bytes`);
  }
  if (key === "." || key === "..") {
    throw new InvalidRequestError("invalid", `the object key ${key} cannot be used in a URL`);
  }
}
var TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
var PRINTABLE_ASCII = /^[\x20-\x7e]*$/;
function normalizeCustomMetadata(metadata) {
  const out = {};
  let bytes = 0;
  for (const [name, value] of Object.entries(metadata ?? {})) {
    if (!TOKEN.test(name)) {
      throw new InvalidRequestError(
        "invalid",
        `metadata name ${JSON.stringify(name)} is not an HTTP token`
      );
    }
    if (typeof value !== "string" || !PRINTABLE_ASCII.test(value) || value.trim() !== value) {
      throw new InvalidRequestError(
        "invalid",
        `metadata ${name}: values are printable ASCII without leading or trailing spaces`
      );
    }
    const lower = name.toLowerCase();
    if (Object.hasOwn(out, lower)) {
      throw new InvalidRequestError("invalid", `metadata name ${lower} is given twice`);
    }
    out[lower] = value;
    bytes += lower.length + value.length;
  }
  if (bytes > MAX_CUSTOM_METADATA_BYTES) {
    throw new TooLargeError(
      "too_large",
      `custom metadata has ${bytes} bytes; names and values together have at most ${MAX_CUSTOM_METADATA_BYTES}`
    );
  }
  return out;
}
function httpMetadataOf(given) {
  const out = {};
  for (const [field, header] of HTTP_METADATA_HEADERS) {
    const value = given instanceof Headers ? given.get(header) : given?.[field];
    if (value) out[field] = value;
  }
  return out;
}
var BucketBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "bucket";
  async get(key, options = {}) {
    validateKey(key);
    const request = conditions(options.onlyIf);
    if (options.range) request.range = rangeHeader(options.range);
    let found;
    try {
      found = await this.backend.get(key, request);
    } catch (err) {
      if (!(err instanceof PreconditionFailedError || err instanceof NotModifiedError)) throw err;
      const meta = await this.backend.get(key, { head: true });
      return meta ? makeObject(meta.object) : null;
    }
    if (!found) return null;
    return withBody(makeObject(found.object), found.body ?? new ReadableStream());
  }
  /** Metadata only, or `null` when the object does not exist. */
  async head(key) {
    validateKey(key);
    const found = await this.backend.get(key, { head: true });
    return found ? makeObject(found.object) : null;
  }
  async put(key, value, options = {}) {
    validateKey(key);
    const customMetadata = normalizeCustomMetadata(options.customMetadata);
    const httpMetadata = httpMetadataOf(options.httpMetadata);
    const wire = conditions(options.onlyIf);
    let body;
    if (value === null || typeof value === "string" || value instanceof ReadableStream) {
      body = value;
    } else if (value instanceof Blob) {
      body = value;
      if (!httpMetadata.contentType && value.type) httpMetadata.contentType = value.type;
    } else if (value instanceof ArrayBuffer) {
      body = value;
    } else {
      body = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    }
    let stored;
    try {
      stored = await this.backend.put(key, body, {
        httpMetadata,
        customMetadata,
        ...Object.keys(wire).length ? { conditions: wire } : {}
      });
    } catch (err) {
      if (err instanceof PreconditionFailedError && options.onlyIf) return null;
      throw err;
    }
    return makeObject({ ...stored, uploaded: /* @__PURE__ */ new Date(), httpMetadata, customMetadata });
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
      objects: page.objects.map((o) => makeObject(o)),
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

// src/kv.ts
var KV_MAX_KEY = 512;
var KV_MAX_VALUE = 2 << 20;
var KV_MAX_METADATA = 1024;
var encoder = new TextEncoder();
var decoder = new TextDecoder();
function checkKey(key) {
  if (typeof key !== "string" || key === "") {
    throw new InvalidRequestError("invalid", "a key is a non-empty string");
  }
  if (encoder.encode(key).length > KV_MAX_KEY) {
    throw new TooLargeError("too_large", `a key has at most ${KV_MAX_KEY} bytes`);
  }
}
function convert(bytes, type) {
  switch (type) {
    case "text":
      return decoder.decode(bytes);
    case "json":
      return JSON.parse(decoder.decode(bytes));
    case "arrayBuffer":
      return bytes.slice().buffer;
    case "stream":
      return new ReadableStream({
        start(controller) {
          controller.enqueue(bytes);
          controller.close();
        }
      });
  }
}
async function bytesOf(value) {
  if (typeof value === "string") return encoder.encode(value);
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof ReadableStream) {
    return new Uint8Array(await new Response(value).arrayBuffer());
  }
  throw new InvalidRequestError(
    "invalid",
    "a value is a string, ArrayBuffer, ArrayBufferView or ReadableStream"
  );
}
function optionsOf(options) {
  if (options === void 0) return { type: "text" };
  if (typeof options === "string") return { type: options };
  return {
    type: options.type ?? "text",
    ...options.cacheTtl !== void 0 ? { cacheTtl: options.cacheTtl } : {}
  };
}
var KvNamespace = class {
  kind = "kv";
  name;
  backend;
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  async get(key, options) {
    if (Array.isArray(key)) {
      const result = await this.getWithMetadata(key, options);
      return new Map([...result].map(([k, v]) => [k, v.value]));
    }
    return (await this.getWithMetadata(key, options)).value;
  }
  async getWithMetadata(key, options) {
    const { type, cacheTtl } = optionsOf(options);
    if (Array.isArray(key)) {
      if (key.length > 100) {
        throw new InvalidRequestError("invalid", "get takes at most 100 keys at once");
      }
      if (type !== "text" && type !== "json") {
        throw new InvalidRequestError("invalid", "several keys are read as text or json");
      }
      const entries = await Promise.all(
        key.map(async (k) => [k, await this.one(k, type, cacheTtl)])
      );
      return new Map(entries);
    }
    return this.one(key, type, cacheTtl);
  }
  async one(key, type, cacheTtl) {
    checkKey(key);
    if (cacheTtl !== void 0 && !(Number.isInteger(cacheTtl) && cacheTtl >= 30)) {
      throw new InvalidRequestError("invalid", "cacheTtl is a whole number of at least 30 seconds");
    }
    const entry = await this.backend.get(key, cacheTtl);
    if (!entry) return { value: null, metadata: null, cacheStatus: null };
    return {
      value: convert(entry.value, type),
      metadata: entry.metadata ?? null,
      cacheStatus: null
    };
  }
  /** Stores `value` under `key`; last write wins. */
  async put(key, value, options = {}) {
    checkKey(key);
    const bytes = await bytesOf(value);
    if (bytes.length > KV_MAX_VALUE) {
      throw new TooLargeError("too_large", "a value has at most 2 MiB");
    }
    if (options.metadata !== void 0 && options.metadata !== null) {
      const text = JSON.stringify(options.metadata);
      if (encoder.encode(text).length > KV_MAX_METADATA) {
        throw new TooLargeError("too_large", "metadata has at most 1024 bytes as JSON");
      }
    }
    await this.backend.put(key, bytes, options);
  }
  /** Removes `key`; a missing key is no error. */
  async delete(key) {
    checkKey(key);
    await this.backend.delete(key);
  }
  /** Keys in the order of their UTF-8 bytes, a page of at most `limit`. */
  async list(options = {}) {
    const limit = options.limit ?? 1e3;
    if (!Number.isInteger(limit) || limit < 1 || limit > 1e3) {
      throw new InvalidRequestError("invalid", "limit is 1 to 1000");
    }
    const page = await this.backend.list({ ...options, limit });
    const keys = page.keys;
    return page.complete || !page.cursor ? { keys, list_complete: true, cacheStatus: null } : { keys, list_complete: false, cursor: page.cursor, cacheStatus: null };
  }
};

// src/queue.ts
var QUEUE_MAX_MESSAGE = 128 << 10;
var QUEUE_MAX_BATCH = 100;
var QUEUE_MAX_BATCH_BYTES = 256 << 10;
var QUEUE_MAX_DELAY = 12 * 3600;
var encoder2 = new TextEncoder();
function wireMessage(body, contentType, delaySeconds) {
  let type;
  if (contentType === void 0 || contentType === "v8") {
    type = body instanceof ArrayBuffer || ArrayBuffer.isView(body) ? "bytes" : "json";
  } else if (contentType === "json" || contentType === "text" || contentType === "bytes") {
    type = contentType;
  } else {
    throw new InvalidRequestError("invalid", `unknown content type ${String(contentType)}`);
  }
  let wire;
  let size;
  if (type === "bytes") {
    if (!(body instanceof ArrayBuffer || ArrayBuffer.isView(body))) {
      throw new InvalidRequestError("invalid", "a bytes message's body is an ArrayBuffer or view");
    }
    const bytes = body instanceof ArrayBuffer ? new Uint8Array(body) : new Uint8Array(body.buffer, body.byteOffset, body.byteLength);
    wire = encodeBase64(bytes);
    size = bytes.length;
  } else if (type === "text") {
    if (typeof body !== "string") {
      throw new InvalidRequestError("invalid", "a text message's body is a string");
    }
    wire = body;
    size = encoder2.encode(body).length;
  } else {
    const text = JSON.stringify(body);
    if (text === void 0) {
      throw new InvalidRequestError("invalid", "a json message's body must be JSON-serializable");
    }
    wire = body;
    size = encoder2.encode(text).length;
  }
  if (size > QUEUE_MAX_MESSAGE) {
    throw new TooLargeError("too_large", "a message has at most 128 KiB");
  }
  if (delaySeconds !== void 0 && !(Number.isInteger(delaySeconds) && delaySeconds >= 0 && delaySeconds <= QUEUE_MAX_DELAY)) {
    throw new InvalidRequestError("invalid", "delaySeconds is a whole number from 0 to 43200");
  }
  return {
    message: {
      body: wire,
      content_type: type,
      ...delaySeconds !== void 0 ? { delay_seconds: delaySeconds } : {}
    },
    size
  };
}
function messageBody(body, contentType) {
  if (contentType !== "bytes") return body;
  return decodeBase64(typeof body === "string" ? body : "").slice().buffer;
}
var QueueBinding = class {
  kind = "queue";
  name;
  backend;
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  /** Sends one message; it is stored durably when the promise resolves. */
  async send(body, options = {}) {
    const { message } = wireMessage(body, options.contentType, options.delaySeconds);
    await this.backend.send([message]);
  }
  /** Sends up to 100 messages (256 KiB together) in one call, all or none. */
  async sendBatch(messages, options = {}) {
    const wire = [];
    let total = 0;
    for (const m of messages) {
      const { message, size } = wireMessage(
        m.body,
        m.contentType,
        m.delaySeconds ?? options.delaySeconds
      );
      wire.push(message);
      total += size;
    }
    if (wire.length === 0) return;
    if (wire.length > QUEUE_MAX_BATCH) {
      throw new TooLargeError("too_large", "a batch has at most 100 messages");
    }
    if (total > QUEUE_MAX_BATCH_BYTES) {
      throw new TooLargeError("too_large", "a batch has at most 256 KiB");
    }
    await this.backend.send(wire);
  }
  /** Leases up to `batchSize` messages (a pull consumer); acknowledge them with `ack`. */
  async pull(options = {}) {
    const pulled = await this.backend.pull(options);
    return pulled.map((m) => ({
      id: m.id,
      leaseId: m.lease_id,
      timestamp: new Date(m.timestamp),
      attempts: m.attempts,
      body: messageBody(m.body, m.content_type)
    }));
  }
  /** Deletes acknowledged messages and returns retried ones to the queue (after a delay). */
  async ack(request) {
    return this.backend.ack(Array.isArray(request) ? { acks: request } : request);
  }
};

// src/service.ts
var ServiceBinding = class {
  kind = "service";
  name;
  send;
  constructor(name, send) {
    this.name = name;
    this.send = send;
  }
  /**
   * Sends a request to the bound component, as `fetch` does. Only the path and query of the URL
   * count (`"/charges"`, `"http://payments/charges"` and a `Request` for any host are the same);
   * method, headers and body are passed on, redirects come back as they are. Throws
   * `BindingNotFoundError`, `WrongKindError` or `UnavailableError` (no ready instance of the
   * target within 30 s) for failures of the binding; the target's own answers, errors included,
   * are returned.
   */
  async fetch(input, init) {
    const request = input instanceof Request && init === void 0 ? input : new Request(
      input instanceof Request ? input : new URL(String(input), `http://${this.name}`),
      init
    );
    const url = new URL(request.url);
    const hasBody = request.body !== null && request.method !== "GET" && request.method !== "HEAD";
    return this.send(url.pathname + url.search, {
      method: request.method,
      headers: request.headers,
      redirect: "manual",
      signal: request.signal,
      ...hasBody ? { body: request.body, duplex: "half" } : {}
    });
  }
};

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
        const tag2 = m[0];
        const end = text.indexOf(tag2, i + tag2.length);
        meaningful = true;
        i = end === -1 ? text.length : end + tag2.length;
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

// src/workflow-binding.ts
var WORKFLOW_MAX_BATCH = 100;
var WORKFLOW_MAX_JSON = 1 << 20;
var WORKFLOW_MAX_EVENT_TYPE = 256;
var STATUSES = /* @__PURE__ */ new Set([
  "queued",
  "running",
  "paused",
  "errored",
  "terminated",
  "complete",
  "waiting",
  "waitingForPause"
]);
var ID = /^[A-Za-z0-9_][A-Za-z0-9_-]{0,99}$/;
function isWorkflowInstanceId(id) {
  return typeof id === "string" && ID.test(id);
}
function checkId(id) {
  if (!isWorkflowInstanceId(id)) {
    throw new InvalidRequestError(
      "invalid",
      "an instance id has 1\u2013100 characters of [A-Za-z0-9_-] and does not start with -"
    );
  }
  return id;
}
var encoder3 = new TextEncoder();
function checkJson(value, what) {
  let text;
  try {
    text = JSON.stringify(value);
  } catch (cause) {
    throw new InvalidRequestError("invalid", `${what} is not JSON`, 0, { cause });
  }
  if (text !== void 0 && encoder3.encode(text).length > WORKFLOW_MAX_JSON) {
    throw new TooLargeError("too_large", `${what} has at most 1 MiB as JSON`);
  }
}
function statusName(status) {
  return typeof status === "string" && STATUSES.has(status) ? status : "unknown";
}
var WorkflowInstance = class {
  id;
  backend;
  constructor(id, backend) {
    this.id = id;
    this.backend = backend;
  }
  /** The instance's status, with its output once complete and its error once errored. */
  async status() {
    const wire = await this.backend.status(this.id);
    return {
      status: statusName(wire.status),
      ...wire.output !== void 0 && wire.output !== null ? { output: wire.output } : {},
      ...wire.error ? { error: { name: wire.error.name, message: wire.error.message } } : {}
    };
  }
  /**
   * Pauses the instance: the engine does not call it until `resume` (a call in flight finishes
   * first, `waitingForPause`). Throws `InstanceFinishedError` once it has ended.
   */
  async pause() {
    await this.backend.action(this.id, "pause");
  }
  /** Resumes a paused instance. Throws `InstanceFinishedError` once it has ended. */
  async resume() {
    await this.backend.action(this.id, "resume");
  }
  /** Ends the instance as `terminated`. */
  async terminate() {
    await this.backend.action(this.id, "terminate");
  }
  /**
   * Starts the instance again with its params, dropping its steps and events (also once it has
   * ended). Throws `InstanceBusyError` while a call of the engine holds it.
   */
  async restart() {
    await this.backend.action(this.id, "restart");
  }
  /** Delivers an event to `step.waitForEvent(…, { type })`; kept until a step waits for it. */
  async sendEvent(event) {
    if (typeof event?.type !== "string" || event.type.trim() === "" || encoder3.encode(event.type).length > WORKFLOW_MAX_EVENT_TYPE) {
      throw new InvalidRequestError("invalid", "an event's type has 1\u2013256 characters");
    }
    if (event.payload !== void 0) checkJson(event.payload, "an event's payload");
    await this.backend.event(
      this.id,
      event.payload === void 0 ? { type: event.type } : { type: event.type, payload: event.payload }
    );
  }
};
var WorkflowBinding = class {
  kind = "workflow";
  name;
  backend;
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  body(options) {
    const body = {};
    if (options?.id !== void 0) body.id = checkId(options.id);
    if (options?.params !== void 0) {
      checkJson(options.params, "params");
      body.params = options.params;
    }
    return body;
  }
  /**
   * Starts an instance (with the engine's UUID as its id unless `id` is given). Throws
   * `InstanceExistsError` when the id is taken, `WorkflowNotFoundError` when no live deployment
   * has the workflow.
   */
  async create(options) {
    const created = await this.backend.create(this.body(options));
    return new WorkflowInstance(created.id, this.backend);
  }
  /**
   * Starts up to 100 instances, one after another. Like Cloudflare's, it is idempotent: an id
   * that exists already gives a handle to that instance instead of an error.
   */
  async createBatch(batch) {
    if (batch.length > WORKFLOW_MAX_BATCH) {
      throw new InvalidRequestError("invalid", "createBatch takes at most 100 instances");
    }
    const bodies = batch.map((options) => this.body(options));
    const instances = [];
    for (const body of bodies) {
      try {
        const created = await this.backend.create(body);
        instances.push(new WorkflowInstance(created.id, this.backend));
      } catch (error) {
        if (!(error instanceof InstanceExistsError) || body.id === void 0) throw error;
        instances.push(new WorkflowInstance(body.id, this.backend));
      }
    }
    return instances;
  }
  /** The instance of that id; throws `InstanceNotFoundError` when there is none. */
  async get(id) {
    checkId(id);
    const found = await this.backend.status(id);
    return new WorkflowInstance(found.id || id, this.backend);
  }
};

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
function service(env) {
  const rpc = rpcOf(env);
  return new ServiceBinding(env.name, (path, init) => rpc.service(env.name, path, init));
}
function kv(env) {
  const rpc = rpcOf(env);
  return new KvNamespace(env.name, {
    get: (k, ttl) => rpc.kvGet(env.name, k, ttl),
    put: (k, v, o) => rpc.kvPut(env.name, k, v, o),
    delete: (k) => rpc.kvDelete(env.name, k),
    list: (o) => rpc.kvList(env.name, o)
  });
}
function queue(env) {
  const rpc = rpcOf(env);
  return new QueueBinding(env.name, {
    send: (m) => rpc.queueSend(env.name, m),
    pull: (o) => rpc.queuePull(env.name, o),
    ack: (r) => rpc.queueAck(env.name, r)
  });
}
function workflow(env) {
  const rpc = rpcOf(env);
  return new WorkflowBinding(env.name, {
    create: (b) => rpc.workflowCreate(env.name, b),
    status: (id) => rpc.workflowStatus(env.name, id),
    action: (id, a) => rpc.workflowAction(env.name, id, a),
    event: (id, e) => rpc.workflowEvent(env.name, id, e)
  });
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
  kv,
  postgres,
  queue,
  service,
  sqlite,
  workflow
};

/**
 * HTTP application: routing, request parsing and all object-store endpoints.
 * Pure Node.js `http` — no framework and no runtime dependencies.
 */

import type { IncomingMessage, ServerResponse } from 'node:http';
import { createHash } from 'node:crypto';
import { createWriteStream, openSync, writeSync, fsyncSync, closeSync, ftruncateSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { open } from 'node:fs/promises';
import { join } from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';

import type { PartState, Store, VersionDto } from './store.ts';
import type { FaultConfig } from './faults.ts';
import { forceKill } from './faults.ts';
import { DownloadLeases, runGc, type GcResult } from './gc.ts';
import { ApiError, randomId, sleep } from './util.ts';
import { onceDrain, readJsonBody, sendError, sendJson } from './http.ts';

export interface AppDeps {
  store: Store;
  faults: FaultConfig;
  leases: DownloadLeases;
  lastGc: { current: GcResult | null };
}

interface Ctx extends AppDeps {
  req: IncomingMessage;
  res: ServerResponse;
  url: URL;
  params: Record<string, string>;
}

type RouteHandler = (ctx: Ctx) => Promise<void>;

interface CompiledRoute {
  method: string;
  regex: RegExp;
  keys: string[];
  handler: RouteHandler;
}

function compileRoute(method: string, pattern: string, handler: RouteHandler): CompiledRoute {
  const keys: string[] = [];
  const source = pattern.replace(/:[A-Za-z_]+/g, (token) => {
    keys.push(token.slice(1));
    return '([^/]+)';
  });
  return { method, regex: new RegExp(`^${source}/?$`), keys, handler };
}

/**
 * Process-local, per-position serialiser. Node's SQLite calls and the part
 * file writes are synchronous inside a handler, but two concurrent HTTP
 * requests can interleave at await points. This lock makes the
 * validate-offset → append → fsync → commit sequence for one position atomic,
 * so two PATCHes at the same offset cannot both append (no duplication) and a
 * stale writer cannot overwrite a newer prefix. Retries at an already
 * acknowledged offset short-circuit without touching the file.
 */
class PositionLocks {
  private readonly chains = new Map<string, Promise<unknown>>();

  async withLock<T>(uploadId: string, idx: number, fn: () => Promise<T>): Promise<T> {
    const key = `${uploadId}#${idx}`;
    const prev = this.chains.get(key) ?? Promise.resolve();
    // The tail for this key resolves once both the previous holder and the
    // current operation have finished; it is deleted when it settles.
    const tail = prev.then(fn, fn);
    this.chains.set(key, tail);
    try {
      return await tail;
    } finally {
      if (this.chains.get(key) === tail) this.chains.delete(key);
    }
  }
}

export function createApp(deps: AppDeps): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
  const positionLocks = new PositionLocks();
  const routes: CompiledRoute[] = [
    compileRoute('GET', '/health', handleHealth),
    compileRoute('GET', '/', handleRoot),
    compileRoute('GET', '/stats', handleStats),

    // Upload sessions and ordered manifests
    compileRoute('POST', '/uploads', handleCreateUpload),
    compileRoute('GET', '/uploads/:uid', handleGetUpload),
    compileRoute('POST', '/uploads/:uid/abort', handleAbortUpload),

    // Segment bytes: content-addressed upload, or position-bound upload+confirm
    compileRoute('PUT', '/segments/:digest', handlePutSegment),
    compileRoute('PUT', '/uploads/:uid/positions/:idx', handlePutPosition),
    compileRoute('POST', '/uploads/:uid/positions/:idx/confirm', handleConfirmPosition),

    // Byte-offset resumable uploads for one position
    compileRoute('PATCH', '/uploads/:uid/positions/:idx/blocks', (ctx) =>
      handlePatchBlock(ctx, positionLocks),
    ),
    compileRoute('POST', '/uploads/:uid/positions/:idx/complete', (ctx) =>
      handleCompletePart(ctx, positionLocks),
    ),
    compileRoute('DELETE', '/uploads/:uid/positions/:idx/part', (ctx) =>
      handleDiscardPart(ctx, positionLocks),
    ),

    // Publish (idempotent per session)
    compileRoute('POST', '/uploads/:uid/publish', handlePublish),

    // Published versions
    compileRoute('GET', '/versions', handleListVersions),
    compileRoute('GET', '/versions/:vid', handleGetVersion),
    compileRoute('DELETE', '/versions/:vid', handleDeleteVersion),
    compileRoute('GET', '/versions/:vid/content', handleDownload),
    compileRoute('GET', '/versions/:vid/download', handleDownload),
    compileRoute('GET', '/download/:vid', handleDownload),

    // Active reclaim
    compileRoute('POST', '/gc', handleGc),
    compileRoute('GET', '/gc/last', handleLastGc),
  ];

  return async function app(req, res) {
    // Never let a response socket error escape as an uncaught exception.
    res.on('error', () => {
      /* client gone / socket reset; pumps check res.destroyed */
    });
    try {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      let pathname = url.pathname;
      if (pathname === '/api') pathname = '/';
      else if (pathname.startsWith('/api/')) pathname = pathname.slice(4);

      const method = req.method ?? 'GET';
      for (const route of routes) {
        if (route.method !== method) continue;
        const match = pathname.match(route.regex);
        if (!match) continue;
        const params: Record<string, string> = {};
        route.keys.forEach((key, i) => {
          params[key] = decodeURIComponent(match[i + 1] ?? '');
        });
        await route.handler({ req, res, url, params, ...deps });
        return;
      }
      throw new ApiError(404, 'ROUTE_NOT_FOUND', { method, path: pathname });
    } catch (err) {
      sendError(res, err);
    }
  };
}

// --------------------------------------------------------------------------- handlers

async function handleHealth(ctx: Ctx): Promise<void> {
  sendJson(ctx.res, 200, {
    ok: true,
    service: 'render-cache-object-store',
    pid: process.pid,
    time: Date.now(),
  });
}

async function handleRoot(ctx: Ctx): Promise<void> {
  sendJson(ctx.res, 200, {
    service: 'render-cache-object-store',
    name: 'render-cache-store',
    docs: 'See README.md for startup and HTTP API documentation.',
    endpoints: [
      'POST /uploads',
      'GET  /uploads/:uid',
      'POST /uploads/:uid/positions/:idx/confirm',
      'PUT  /uploads/:uid/positions/:idx',
      'PATCH /uploads/:uid/positions/:idx/blocks',
      'POST /uploads/:uid/positions/:idx/complete',
      'DELETE /uploads/:uid/positions/:idx/part',
      'PUT  /segments/:digest',
      'POST /uploads/:uid/publish',
      'POST /uploads/:uid/abort',
      'GET  /versions',
      'GET  /versions/:vid',
      'GET  /versions/:vid/content',
      'DELETE /versions/:vid',
      'POST /gc',
      'GET  /stats',
    ],
  });
}

async function handleStats(ctx: Ctx): Promise<void> {
  sendJson(ctx.res, 200, {
    ok: true,
    stats: ctx.store.stats(ctx.leases.size),
    lastGc: ctx.lastGc.current,
  });
}

async function handleCreateUpload(ctx: Ctx): Promise<void> {
  const body = (await readJsonBody(ctx.req)) as
    | { manifest?: unknown; task?: unknown }
    | undefined;
  if (!body || typeof body !== 'object') {
    throw new ApiError(400, 'BAD_REQUEST', { reason: 'JSON body with "manifest" array required' });
  }
  const upload = ctx.store.createUpload({ manifest: body.manifest, task: body.task });
  sendJson(ctx.res, 201, { ok: true, uploadId: upload.id, upload });
}

async function handleGetUpload(ctx: Ctx): Promise<void> {
  const upload = ctx.store.requireUpload(ctx.params.uid);
  sendJson(ctx.res, 200, { ok: true, upload });
}

async function handleAbortUpload(ctx: Ctx): Promise<void> {
  const result = ctx.store.abortUpload(ctx.params.uid);
  sendJson(ctx.res, 200, { ok: true, ...result });
}

async function handlePublish(ctx: Ctx): Promise<void> {
  const uid = ctx.params.uid;
  const { version, alreadyPublished } = ctx.store.publishUpload(uid);

  // Fault fixture: the publish transaction is durable now, but the response
  // is never sent because the process is hard-killed.
  if (ctx.faults.publishCrash === uid) {
    forceKill(`publish ${uid} committed (version ${version.id})`);
  }
  sendJson(ctx.res, alreadyPublished ? 200 : 201, {
    ok: true,
    alreadyPublished,
    versionId: version.id,
    version,
  });
}

async function handleListVersions(ctx: Ctx): Promise<void> {
  sendJson(ctx.res, 200, { ok: true, versions: ctx.store.listVersions() });
}

async function handleGetVersion(ctx: Ctx): Promise<void> {
  const vid = ctx.params.vid;
  const status = ctx.store.getVersionStatus(vid);
  if (status === 'missing') throw new ApiError(404, 'VERSION_NOT_FOUND', { versionId: vid });
  if (status === 'deleted') {
    throw new ApiError(410, 'VERSION_DELETED', { versionId: vid, hint: 'version has been deleted' });
  }
  const version = ctx.store.getVersion(vid)!;
  sendJson(ctx.res, 200, { ok: true, version });
}

async function handleDeleteVersion(ctx: Ctx): Promise<void> {
  const result = ctx.store.deleteVersion(ctx.params.vid);
  sendJson(ctx.res, 200, { ok: true, ...result });
}

/**
 * Content-addressed segment upload: PUT /segments/<sha256> with raw bytes.
 * The streamed hash must match the digest in the URL.
 */
async function handlePutSegment(ctx: Ctx): Promise<void> {
  const digest = ctx.params.digest.toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(digest)) {
    throw new ApiError(400, 'BAD_DIGEST', { digest: ctx.params.digest });
  }
  const tmpPath = join(ctx.store.tmpDir, `seg-${randomId('', 6)}.tmp`);
  const actual = await streamVerified(ctx.req, tmpPath, digest);
  const { placed, bytes } = ctx.store.placeSegment(digest, tmpPath);
  sendJson(ctx.res, 200, { ok: true, digest, bytes, placed, hashMatches: actual === digest });
}

/**
 * Position-bound upload: PUT /uploads/:uid/positions/:idx with raw segment
 * bytes. The bytes are hashed and must equal the digest pinned by the
 * manifest at that index; on success the position is confirmed immediately.
 */
async function handlePutPosition(ctx: Ctx): Promise<void> {
  const { uid, idx: idxRaw } = ctx.params;
  const index = Number(idxRaw);
  const upload = ctx.store.requireUpload(uid);
  if (!Number.isInteger(index) || index < 0 || index >= upload.total) {
    throw new ApiError(404, 'POSITION_NOT_FOUND', { uploadId: uid, index: idxRaw });
  }
  if (upload.status !== 'active') {
    throw new ApiError(409, 'UPLOAD_NOT_ACTIVE', { uploadId: uid, status: upload.status });
  }
  const expected = upload.manifest[index];
  const tmpPath = join(ctx.store.tmpDir, `part-${uid}-${index}-${randomId('', 6)}.tmp`);
  // streamVerified hashes the body and throws DIGEST_MISMATCH (and removes the
  // temp file) unless the bytes match the manifest-pinned digest.
  await streamVerified(ctx.req, tmpPath, expected);
  ctx.store.placeSegment(expected, tmpPath);
  const pos = ctx.store.confirmPosition(uid, index, 'upload');
  // A whole-segment upload supersedes any half-finished resumable part.
  ctx.store.discardPart(uid, index);

  if (ctx.faults.confirmCrash === `${uid}:${index}`) {
    forceKill(`confirm ${uid} position ${index} committed`);
  }
  sendJson(ctx.res, 200, { ok: true, uploadId: uid, ...pos });
}

/**
 * Confirm a position by digest-only reuse: the pinned segment content must
 * already exist in the store (published version or another active upload).
 * No request body is required; an optional JSON {"digest": "..."} is
 * cross-checked against the manifest pin.
 */
async function handleConfirmPosition(ctx: Ctx): Promise<void> {
  const { uid, idx: idxRaw } = ctx.params;
  const index = Number(idxRaw);
  const upload = ctx.store.requireUpload(uid);
  if (!Number.isInteger(index) || index < 0 || index >= upload.total) {
    throw new ApiError(404, 'POSITION_NOT_FOUND', { uploadId: uid, index: idxRaw });
  }
  const body = (await readJsonBody(ctx.req)) as { digest?: unknown } | undefined;
  if (body && typeof body === 'object' && typeof body.digest === 'string') {
    if (body.digest.toLowerCase() !== upload.manifest[index]) {
      throw new ApiError(400, 'DIGEST_PIN_MISMATCH', {
        uploadId: uid,
        index,
        manifestDigest: upload.manifest[index],
        bodyDigest: body.digest,
      });
    }
  }
  const pos = ctx.store.confirmPosition(uid, index, 'reuse');
  // Reuse confirmation supersedes any half-finished resumable part.
  ctx.store.discardPart(uid, index);

  if (ctx.faults.confirmCrash === `${uid}:${index}`) {
    forceKill(`confirm-reuse ${uid} position ${index} committed`);
  }
  sendJson(ctx.res, 200, { ok: true, uploadId: uid, ...pos });
}

// ------------------------------------------------------- byte-offset resumable

/** Parse a non-negative integer header, returning null when absent. */
function headerInt(req: IncomingMessage, name: string): number | null {
  const raw = req.headers[name.toLowerCase()];
  if (raw === undefined) return null;
  const value = Array.isArray(raw) ? raw[0] : raw;
  if (value === undefined) return null;
  const n = Number(value);
  if (!Number.isInteger(n) || n < 0) {
    throw new ApiError(400, 'BAD_HEADER', { header: name, value: String(value).slice(0, 40) });
  }
  return n;
}

/**
 * Resumable block upload:
 *   PATCH /uploads/:uid/positions/:idx/blocks
 *   Content-Range: bytes <offset>-<offset+len-1>/<total|* >
 *   (or the simpler X-Upload-Offset / X-Upload-Length headers)
 *
 * The block is appended only when it starts exactly at the acknowledged
 * offset. Re-POSTing a block whose end is already acknowledged is an
 * idempotent no-op (response lost / retry after reconnect), including the
 * final block. Concurrent submissions at the same offset are serialised by
 * the position lock, so bytes are never appended twice and one request can
 * never overwrite another's prefix.
 */
async function handlePatchBlock(ctx: Ctx, locks: PositionLocks): Promise<void> {
  const { uid, idx: idxRaw } = ctx.params;
  const index = Number(idxRaw);
  if (!Number.isInteger(index) || index < 0) {
    throw new ApiError(404, 'POSITION_NOT_FOUND', { uploadId: uid, index: idxRaw });
  }

  const parsedRange = parseContentRange(ctx.req);
  const headerOffset = headerInt(ctx.req, 'x-upload-offset');
  const headerLength = headerInt(ctx.req, 'x-upload-length');
  const offset = parsedRange?.offset ?? headerOffset;
  if (offset === null) {
    throw new ApiError(400, 'OFFSET_REQUIRED', {
      hint: 'send Content-Range: bytes <start>-<end>/<total|*> or X-Upload-Offset',
    });
  }
  const declaredLength = parsedRange?.total ?? headerLength;

  await locks.withLock(uid, index, async () => {
    const upload = ctx.store.requireUpload(uid);
    if (upload.status === 'aborted') {
      throw new ApiError(409, 'UPLOAD_ABORTED', { uploadId: uid });
    }
    if (upload.status === 'published') {
      throw new ApiError(409, 'UPLOAD_PUBLISHED', { uploadId: uid, versionId: upload.versionId });
    }
    if (index >= upload.total) {
      throw new ApiError(404, 'POSITION_NOT_FOUND', { uploadId: uid, index });
    }
    const digest = upload.manifest[index];

    // Read the whole block body once; its length decides between an idempotent
    // retry (already inside the acknowledged prefix) and a real append.
    const block = await readRawBody(ctx.req);
    const blockEnd = offset + block.length;

    // The Content-Range span must describe the body that actually arrived
    // (a zero-length block is conventionally sent as start == start).
    if (parsedRange && block.length > 0 && parsedRange.end !== blockEnd - 1) {
      throw new ApiError(400, 'RANGE_BODY_MISMATCH', {
        headerEnd: parsedRange.end,
        bodyEnd: blockEnd - 1,
        bodyBytes: block.length,
      });
    }
    if (parsedRange && parsedRange.total !== null && blockEnd > parsedRange.total) {
      throw new ApiError(413, 'BLOCK_EXCEEDS_LENGTH', {
        length: parsedRange.total,
        attempted: blockEnd,
      });
    }

    // A lost response on the final block (or an explicit complete) leaves the
    // position confirmed and the part row gone. A retry of that exact last
    // block is an idempotent acknowledgement of committed work — never a new
    // append — while any other write to a confirmed position is a conflict.
    if (upload.positions[index]?.confirmed) {
      const bytes = upload.positions[index].bytes;
      // A retry whose block ends exactly at the confirmed segment size (e.g.
      // the last block re-sent after a lost response) is acknowledged without
      // touching any bytes. Blocks beyond the segment or starting past it are
      // conflicts; no new write can target a confirmed position.
      if (bytes !== null && blockEnd === bytes && offset >= 0 && offset < bytes) {
        sendJson(ctx.res, 200, {
          ok: true,
          uploadId: uid,
          index,
          digest,
          offset: bytes,
          length: bytes,
          complete: true,
          reused: true,
          position: upload.positions[index],
        });
        return;
      }
      throw new ApiError(409, 'POSITION_ALREADY_CONFIRMED', { uploadId: uid, index, digest });
    }

    const target = ctx.store.requireActivePosition(uid, index);
    let part: PartState | null = target.part;
    if (part === null) {
      part = ctx.store.declarePart(uid, index, digest, declaredLength);
    } else if (declaredLength !== null) {
      part = ctx.store.declarePart(uid, index, digest, declaredLength);
    }

    const acknowledged = part.offset;
    const partFile = ctx.store.partPath(uid, index);

    // Idempotent retry: the entire block range is already acknowledged. This
    // covers a lost response on any block, the last block included — no bytes
    // are written and the stored prefix is untouched. A zero-length segment
    // declared complete (length 0, empty body) is caught here too and
    // finalised below.
    if (blockEnd <= acknowledged && !(block.length === 0 && part.length === 0)) {
      const current = ctx.store.getPart(uid, index)!;
      const complete = current.length !== null && current.offset >= current.length;
      sendJson(ctx.res, 200, {
        ok: true,
        uploadId: uid,
        index,
        digest,
        offset: current.offset,
        length: current.length,
        complete,
        reused: true,
      });
      return;
    }

    // A block that starts before the resume point but extends past it is
    // ambiguous (its leading bytes are history); require a resume at exactly
    // the acknowledged offset rather than guessing a splice.
    if (offset !== acknowledged) {
      throw new ApiError(409, 'OFFSET_MISMATCH', {
        uploadId: uid,
        index,
        expected: acknowledged,
        received: offset,
        hint: `resume from byte ${acknowledged}`,
      });
    }

    if (part.length !== null && blockEnd > part.length) {
      throw new ApiError(413, 'BLOCK_EXCEEDS_LENGTH', {
        uploadId: uid,
        index,
        length: part.length,
        attempted: blockEnd,
      });
    }

    // Durable append: write → fsync → commit the new offset. On a hard kill
    // anywhere afterwards the bytes are either both present and committed, or
    // the startup reconciliation truncates the unacknowledged tail. An empty
    // block (zero-length segment) has nothing to write, but still needs a
    // committed parts row so finalisation can hash-verify and confirm it.
    if (block.length > 0) {
      let fd: number;
      try {
        fd = openSync(partFile, 'a');
      } catch {
        // First block: ensure the directory exists and create the file.
        fd = openSync(partFile, 'w');
      }
      try {
        let written = 0;
        while (written < block.length) {
          written += writeSync(fd, block, written, block.length - written, null);
        }
        fsyncSync(fd);
      } catch (err) {
        try {
          ftruncateSync(fd, acknowledged);
        } catch {
          /* best effort */
        }
        throw err;
      } finally {
        closeSync(fd);
      }
    }

    const updated = ctx.store.commitPartOffset(uid, index, blockEnd);

    // Fault fixture: the offset is durable now, but the response is lost to a
    // real SIGKILL. The client reconnects, queries the offset and retries.
    if (ctx.faults.blockCrash === `${uid}:${index}`) {
      forceKill(`block ack ${uid} position ${index} offset ${blockEnd} committed`);
    }

    const autoComplete = updated.length !== null && updated.offset >= updated.length;
    let position = null;
    if (autoComplete) {
      // Hash-verify the whole segment against the manifest pin and confirm.
      position = ctx.store.finalizePart(uid, index);
    }

    sendJson(ctx.res, 200, {
      ok: true,
      uploadId: uid,
      index,
      digest,
      offset: updated.offset,
      length: updated.length,
      complete: autoComplete,
      reused: false,
      ...(position ? { position } : {}),
    });
  });
}

/**
 * Explicit completion for clients that did not know the total length up
 * front (Content-Range used "*"). The body {"length": n} declares it now; the
 * server hash-verifies the full part and confirms the position.
 */
async function handleCompletePart(ctx: Ctx, locks: PositionLocks): Promise<void> {
  const { uid, idx: idxRaw } = ctx.params;
  const index = Number(idxRaw);
  const body = (await readJsonBody(ctx.req)) as { length?: unknown } | undefined;
  const length =
    body && typeof body.length === 'number' && Number.isInteger(body.length) && body.length >= 0
      ? body.length
      : null;

  await locks.withLock(uid, index, () => {
    const upload = ctx.store.requireUpload(uid);
    // Idempotent complete: a lost response after the confirming txn leaves the
    // position confirmed; replay the committed state instead of erroring.
    if (upload.positions[index]?.confirmed) {
      sendJson(ctx.res, 200, { ok: true, uploadId: uid, ...upload.positions[index] });
      return Promise.resolve();
    }
    const target = ctx.store.requireActivePosition(uid, index);
    if (length !== null) {
      ctx.store.declarePart(uid, index, target.digest, length);
    }
    const position = ctx.store.finalizePart(uid, index);
    if (ctx.faults.confirmCrash === `${uid}:${index}`) {
      forceKill(`complete ${uid} position ${index} committed`);
    }
    sendJson(ctx.res, 200, { ok: true, uploadId: uid, ...position });
    return Promise.resolve();
  });
}

/** Abandons the resumable half-finished part for one position. */
async function handleDiscardPart(ctx: Ctx, locks: PositionLocks): Promise<void> {
  const { uid, idx: idxRaw } = ctx.params;
  const index = Number(idxRaw);
  await locks.withLock(uid, index, () => {
    // 404/409 validation (unknown session/position, inactive upload).
    ctx.store.requireActivePosition(uid, index);
    const result = ctx.store.discardPart(uid, index);
    sendJson(ctx.res, 200, { ok: true, uploadId: uid, index, ...result });
    return Promise.resolve();
  });
}

/** Parses `Content-Range: bytes <start>-<end>/<total|*>` into numbers. */
function parseContentRange(req: IncomingMessage): { offset: number; end: number; total: number | null } | null {
  const raw = req.headers['content-range'];
  if (raw === undefined) return null;
  const value = Array.isArray(raw) ? raw[0] : raw;
  const m = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/.exec(value ?? '');
  if (!m) {
    throw new ApiError(400, 'BAD_CONTENT_RANGE', { header: String(value).slice(0, 60) });
  }
  const offset = Number(m[1]);
  const end = Number(m[2]);
  const total = m[3] === '*' ? null : Number(m[3]);
  // A zero-length body is conventionally sent as start == end (e.g. 0-0/0);
  // every non-empty range must satisfy start <= end.
  if (end < offset) {
    throw new ApiError(400, 'BAD_CONTENT_RANGE', { header: String(value).slice(0, 60) });
  }
  return { offset, end, total };
}

/** Collects a raw request body into one Buffer with a generous cap. */
async function readRawBody(req: IncomingMessage, maxBytes = 2 * 1024 * 1024 * 1024): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buf = chunk as Buffer;
    size += buf.length;
    if (size > maxBytes) {
      throw new ApiError(413, 'BODY_TOO_LARGE', { maxBytes });
    }
    chunks.push(buf);
  }
  return Buffer.concat(chunks);
}

async function handleGc(ctx: Ctx): Promise<void> {
  const dryRun = ['1', 'true', 'yes'].includes(ctx.url.searchParams.get('dryRun') ?? '');
  const result = await runGc(ctx.store, ctx.leases, ctx.faults, { dryRun });
  ctx.lastGc.current = result;
  sendJson(ctx.res, 200, result);
}

async function handleLastGc(ctx: Ctx): Promise<void> {
  sendJson(ctx.res, 200, { ok: true, lastGc: ctx.lastGc.current });
}

// --------------------------------------------------------------------- download

async function handleDownload(ctx: Ctx): Promise<void> {
  const vid = ctx.params.vid;
  const status = ctx.store.getVersionStatus(vid);
  if (status === 'missing') throw new ApiError(404, 'VERSION_NOT_FOUND', { versionId: vid });
  if (status === 'deleted') {
    throw new ApiError(410, 'VERSION_DELETED', {
      versionId: vid,
      hint: 'new downloads are rejected after deletion',
    });
  }
  const version: VersionDto = ctx.store.getLiveVersion(vid)!;
  const manifest = version.manifest;

  // Synchronous prefix (runs before the first await): register the lease and
  // prove every segment file is present. Together with the GC's synchronous
  // recheck+unlink block this closes the delete/GC/download race.
  const leaseId = ctx.leases.acquire(manifest);
  try {
    for (const digest of manifest) {
      if (!ctx.store.hasSegmentFile(digest)) {
        throw new ApiError(500, 'SEGMENT_CONTENT_MISSING', { versionId: vid, digest });
      }
    }

    // Success headers are sent only after the lease is held and content is
    // verified. Once these headers are flushed the client is entitled to the
    // full byte stream even if the version is deleted and GC runs meanwhile.
    ctx.res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'x-version-id': version.id,
      'x-upload-id': version.uploadId,
      'x-segment-count': String(manifest.length),
      'x-package-bytes': String(version.bytes),
      'content-disposition': `attachment; filename="${version.id}.bin"`,
      'cache-control': 'no-store',
    });

    for (const digest of manifest) {
      await pumpSegment(ctx.res, ctx.store.segmentPath(digest), ctx.faults.downloadThrottleMs);
    }
    ctx.res.end();
  } catch (err) {
    if (!ctx.res.headersSent) {
      sendError(ctx.res, err);
    } else {
      // Mid-stream failure (e.g. client gone): tear down; the lease is
      // released by the finally block.
      try {
        ctx.res.destroy();
      } catch {
        /* ignore */
      }
    }
  } finally {
    ctx.leases.release(leaseId);
  }
}

/**
 * Streams one segment file into the response with backpressure and an
 * optional per-chunk throttle (slow-download fixture). Always copies chunks
 * out of the reused read buffer so queued writes cannot be overwritten.
 */
async function pumpSegment(res: ServerResponse, filePath: string, throttleMs: number): Promise<void> {
  const fh = await open(filePath, 'r');
  const buffer = Buffer.alloc(64 * 1024);
  let offset = 0;
  try {
    for (;;) {
      if (res.destroyed || res.writableEnded) {
        throw new Error('download aborted: response closed');
      }
      const { bytesRead } = await fh.read(buffer, 0, buffer.length, offset);
      if (bytesRead === 0) break;
      offset += bytesRead;
      const chunk = Buffer.from(buffer.subarray(0, bytesRead));
      const needDrain = res.write(chunk);
      if (!needDrain) await onceDrain(res);
      if (throttleMs > 0) await sleep(throttleMs);
    }
  } finally {
    await fh.close();
  }
}

// ----------------------------------------------------------------------- upload IO

/**
 * Pipes a request body into `tmpPath` while hashing it. On hash mismatch the
 * temp file is removed and a DIGEST_MISMATCH ApiError is thrown (the expected
 * digest is supplied by the caller for context).
 */
async function streamVerified(
  req: IncomingMessage,
  tmpPath: string,
  expectedDigest: string,
): Promise<string> {
  const hash = createHash('sha256');
  const hasher = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      hash.update(chunk);
      callback(null, chunk);
    },
  });
  const writer = createWriteStream(tmpPath);
  try {
    await pipeline(req, hasher, writer);
  } catch (err) {
    await rm(tmpPath, { force: true }).catch(() => undefined);
    throw err;
  }
  const actual = hash.digest('hex');
  if (actual !== expectedDigest) {
    await rm(tmpPath, { force: true }).catch(() => undefined);
    throw new ApiError(422, 'DIGEST_MISMATCH', { expected: expectedDigest, actual });
  }
  return actual;
}

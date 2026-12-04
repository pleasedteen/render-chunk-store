/**
 * HTTP application: routing, request parsing and all object-store endpoints.
 * Pure Node.js `http` — no framework and no runtime dependencies.
 */

import type { IncomingMessage, ServerResponse } from 'node:http';
import { createHash } from 'node:crypto';
import { createWriteStream } from 'node:fs';
import { rm } from 'node:fs/promises';
import { open } from 'node:fs/promises';
import { join } from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';

import type { Store, VersionDto } from './store.ts';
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

export function createApp(deps: AppDeps): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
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

  if (ctx.faults.confirmCrash === `${uid}:${index}`) {
    forceKill(`confirm-reuse ${uid} position ${index} committed`);
  }
  sendJson(ctx.res, 200, { ok: true, uploadId: uid, ...pos });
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

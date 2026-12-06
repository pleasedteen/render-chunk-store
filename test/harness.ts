/**
 * Test harness: spawns the real TypeScript server as a child process on an
 * OS-assigned port with a private DATA_DIR, plus a small fetch API client and
 * content / filesystem helpers.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';

export const PROJECT_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
export const SERVER_ENTRY = join(PROJECT_ROOT, 'src', 'index.ts');

export interface StartOptions {
  dataDir?: string;
  env?: Record<string, string>;
  /** When true the temp data directory is kept after stop (default: removed). */
  keepData?: boolean;
}

export interface ServerHandle {
  child: ChildProcess;
  baseUrl: string;
  port: number;
  dataDir: string;
  stderrLog: string[];
  whenExited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  stop: () => Promise<void>;
  kill9: () => Promise<void>;
  cleanup: () => void;
}

export async function startServer(options: StartOptions = {}): Promise<ServerHandle> {
  const dataDir = options.dataDir ?? mkdtempSync(join(tmpdir(), 'objstore-test-'));
  const stderrLog: string[] = [];

  const child = spawn(process.execPath, [SERVER_ENTRY], {
    cwd: PROJECT_ROOT,
    env: {
      ...process.env,
      NODE_NO_WARNINGS: '1',
      DATA_DIR: dataDir,
      HOST: '127.0.0.1',
      PORT: '0',
      ...options.env,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  let stdoutBuffer = '';
  const whenExited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(
    (resolveExit) => {
      child.on('exit', (code, signal) => resolveExit({ code, signal }));
    },
  );

  const readyPort = await new Promise<number>((resolveReady, rejectReady) => {
    const timer = setTimeout(() => {
      rejectReady(
        new Error(`server start timeout (15s). stderr:\n${stderrLog.join('')}`),
      );
    }, 15_000);
    child.stdout!.on('data', (chunk: Buffer) => {
      stdoutBuffer += chunk.toString('utf8');
      const m = stdoutBuffer.match(/STORAGE_READY url=http:\/\/[^:]+:(\d+)/);
      if (m) {
        clearTimeout(timer);
        resolveReady(Number(m[1]));
      }
    });
    child.stderr!.on('data', (chunk: Buffer) => {
      stderrLog.push(chunk.toString('utf8'));
      if (stderrLog.reduce((n, l) => n + l.length, 0) > 20_000) stderrLog.shift();
    });
    child.on('exit', () => {
      clearTimeout(timer);
      rejectReady(new Error(`server exited before ready. stderr:\n${stderrLog.join('')}`));
    });
  });

  const baseUrl = `http://127.0.0.1:${readyPort}`;
  await waitForHealth(baseUrl);

  const handle: ServerHandle = {
    child,
    baseUrl,
    port: readyPort,
    dataDir,
    stderrLog,
    whenExited,
    async stop() {
      if (child.exitCode === null && !child.signalCode) {
        child.kill('SIGTERM');
      }
      await Promise.race([
        whenExited,
        new Promise((r) => setTimeout(r, 5000)).then(() => null),
      ]);
      if (child.exitCode === null && !child.signalCode) {
        child.kill('SIGKILL');
        await whenExited;
      }
    },
    async kill9() {
      if (child.exitCode === null && !child.signalCode) child.kill('SIGKILL');
      await whenExited;
    },
    cleanup() {
      if (!options.keepData && options.dataDir === undefined) {
        rmSync(dataDir, { recursive: true, force: true });
      }
    },
  };

  // Prevent orphaned servers if a test process exits unexpectedly.
  process.on('exit', () => {
    try {
      if (child.exitCode === null && !child.signalCode) child.kill('SIGKILL');
    } catch {
      /* ignore */
    }
  });

  return handle;
}

export async function waitForHealth(baseUrl: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${baseUrl}/health`);
      if (res.ok) return;
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`health check failed for ${baseUrl}: ${String(lastErr)}`);
}

// --------------------------------------------------------------------- API client

export interface ApiResponse<T = any> {
  status: number;
  json: T | null;
  text: string;
  headers: Headers;
}

export class Api {
  readonly baseUrl: string;

  constructor(baseUrl: string) {
    this.baseUrl = baseUrl;
  }

  async request<T = any>(
    method: string,
    path: string,
    init: { body?: unknown; raw?: Buffer; headers?: Record<string, string> } = {},
  ): Promise<ApiResponse<T>> {
    const headers: Record<string, string> = { ...(init.headers ?? {}) };
    let payload: string | Uint8Array | undefined;
    if (init.raw !== undefined) {
      payload = new Uint8Array(init.raw);
      headers['content-type'] ??= 'application/octet-stream';
    } else if (init.body !== undefined) {
      payload = JSON.stringify(init.body);
      headers['content-type'] = 'application/json';
    }
    const res = await fetch(`${this.baseUrl}${path}`, { method, headers, body: payload });
    const text = await res.text();
    let json: T | null = null;
    if (text) {
      try {
        json = JSON.parse(text) as T;
      } catch {
        json = null;
      }
    }
    return { status: res.status, json, text, headers: res.headers };
  }

  createUpload(manifest: string[], task = 'test-task') {
    return this.request('POST', '/uploads', { body: { manifest, task } });
  }
  getUpload(uid: string) {
    return this.request('GET', `/uploads/${encodeURIComponent(uid)}`);
  }
  abortUpload(uid: string) {
    return this.request('POST', `/uploads/${encodeURIComponent(uid)}/abort`);
  }
  confirmPosition(uid: string, index: number, digest?: string) {
    return this.request('POST', `/uploads/${encodeURIComponent(uid)}/positions/${index}/confirm`, {
      body: digest ? { digest } : {},
    });
  }
  putPosition(uid: string, index: number, blob: Buffer) {
    return this.request('PUT', `/uploads/${encodeURIComponent(uid)}/positions/${index}`, { raw: blob });
  }
  /**
   * Byte-offset resumable block upload. `total` null renders Content-Range
   * with "*" (length declared later via completePart); otherwise the declared
   * total lets the server auto-finalise the segment on the final block.
   */
  patchBlock(
    uid: string,
    index: number,
    block: Buffer,
    offset: number,
    total: number | null,
  ): Promise<ApiResponse> {
    const end = offset + block.length - 1;
    const totalPart = total === null ? '*' : String(total);
    return this.request(
      'PATCH',
      `/uploads/${encodeURIComponent(uid)}/positions/${index}/blocks`,
      { raw: block, headers: { 'content-range': `bytes ${offset}-${end}/${totalPart}` } },
    );
  }
  /** Block upload using the X-Upload-Offset / X-Upload-Length header variant. */
  patchBlockHeaders(
    uid: string,
    index: number,
    block: Buffer,
    offset: number,
    length: number | null,
  ): Promise<ApiResponse> {
    const headers: Record<string, string> = { 'x-upload-offset': String(offset) };
    if (length !== null) headers['x-upload-length'] = String(length);
    return this.request(
      'PATCH',
      `/uploads/${encodeURIComponent(uid)}/positions/${index}/blocks`,
      { raw: block, headers },
    );
  }
  completePart(uid: string, index: number, length?: number) {
    return this.request('POST', `/uploads/${encodeURIComponent(uid)}/positions/${index}/complete`, {
      body: length === undefined ? {} : { length },
    });
  }
  discardPart(uid: string, index: number) {
    return this.request('DELETE', `/uploads/${encodeURIComponent(uid)}/positions/${index}/part`);
  }
  putSegment(digest: string, blob: Buffer) {
    return this.request('PUT', `/segments/${digest}`, { raw: blob });
  }
  publish(uid: string) {
    return this.request('POST', `/uploads/${encodeURIComponent(uid)}/publish`);
  }
  listVersions() {
    return this.request('GET', '/versions');
  }
  getVersion(vid: string) {
    return this.request('GET', `/versions/${encodeURIComponent(vid)}`);
  }
  deleteVersion(vid: string) {
    return this.request('DELETE', `/versions/${encodeURIComponent(vid)}`);
  }
  gc(dryRun = false) {
    return this.request('POST', `/gc${dryRun ? '?dryRun=1' : ''}`);
  }
  stats() {
    return this.request('GET', '/stats');
  }

  /** Fetches a download and returns the full bytes. */
  async download(vid: string): Promise<{ status: number; buffer: Buffer; headers: Headers }> {
    const res = await fetch(`${this.baseUrl}/versions/${encodeURIComponent(vid)}/content`);
    const ab = await res.arrayBuffer();
    return { status: res.status, buffer: Buffer.from(ab), headers: res.headers };
  }

  /** Opens a download; the returned Response resolves once headers arrive. */
  openDownload(vid: string): Promise<Response> {
    return fetch(`${this.baseUrl}/versions/${encodeURIComponent(vid)}/content`);
  }
}

// ---------------------------------------------------------------- content helpers

export function digestOf(data: Buffer | Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

/** Deterministic, non-repeating-ish segment blob of `len` bytes. */
export function makeBlob(seed: number, len: number): Buffer {
  const buf = Buffer.allocUnsafe(len);
  for (let i = 0; i < len; i++) {
    buf[i] = (i * 31 + seed * 101 + ((i >> 8) & 0x1f)) & 0xff;
  }
  return buf;
}

export function concatBlobs(blobs: Buffer[]): Buffer {
  return Buffer.concat(blobs);
}

/** Lists digest-named segment files (the unique content store). */
export function listSegmentDigests(dataDir: string): string[] {
  const dir = join(dataDir, 'segments');
  try {
    return readdirSync(dir)
      .filter((name) => /^[0-9a-f]{64}$/.test(name))
      .sort();
  } catch {
    return [];
  }
}

export function segmentFilePath(dataDir: string, digest: string): string {
  return join(dataDir, 'segments', digest);
}

/** Lists resumable part file names (uploadId_idx) currently on disk. */
export function listPartFiles(dataDir: string): string[] {
  const dir = join(dataDir, 'parts');
  try {
    return readdirSync(dir)
      .filter((name) => /^[A-Za-z0-9_-]+_\d+$/.test(name))
      .sort();
  } catch {
    return [];
  }
}

export function partFilePath(dataDir: string, uploadId: string, index: number): string {
  return join(dataDir, 'parts', `${uploadId}_${index}`);
}

/** Splits a buffer into `n` roughly-equal contiguous blocks. */
export function splitBlocks(data: Buffer, n: number): Buffer[] {
  const out: Buffer[] = [];
  const base = Math.floor(data.length / n);
  const extra = data.length % n;
  let cursor = 0;
  for (let i = 0; i < n; i++) {
    const size = base + (i < extra ? 1 : 0);
    out.push(data.subarray(cursor, cursor + size));
    cursor += size;
  }
  return out;
}

/** White-box read of the upload's persisted version id after a crash. */
export function readUploadVersionId(dataDir: string, uploadId: string): string | null {
  const db = new DatabaseSync(join(dataDir, 'state.sqlite'));
  try {
    const row = db.prepare('SELECT version_id AS v FROM uploads WHERE id = ?').get(uploadId) as
      | { v: string | null }
      | undefined;
    return row?.v ?? null;
  } finally {
    db.close();
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** Runs `fn` and asserts it rejects (fetch-level crash/reset counts). */
export async function expectFetchFailure(fn: () => Promise<unknown>): Promise<void> {
  let failed = false;
  try {
    await fn();
  } catch {
    failed = true;
  }
  if (!failed) throw new Error('expected the request to fail after server SIGKILL, but it succeeded');
}

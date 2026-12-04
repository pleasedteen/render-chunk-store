/**
 * Minimal HTTP helpers (no framework dependency).
 */

import type { IncomingMessage, ServerResponse } from 'node:http';
import { ApiError } from './util.ts';

export function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(payload),
    'cache-control': 'no-store',
  });
  res.end(payload);
}

export function sendError(res: ServerResponse, err: unknown): void {
  if (res.headersSent || res.destroyed || res.writableEnded) {
    // Headers already went out (e.g. mid-download); tear the connection down.
    try {
      res.destroy();
    } catch {
      /* ignore */
    }
    return;
  }
  if (err instanceof ApiError) {
    sendJson(res, err.status, {
      error: { code: err.code, message: err.message, ...(Object.keys(err.details).length ? { details: err.details } : {}) },
    });
    return;
  }
  // eslint-disable-next-line no-console
  console.error('[server] unhandled error:', err);
  sendJson(res, 500, { error: { code: 'INTERNAL_ERROR', message: 'internal server error' } });
}

/** Collects a JSON request body, enforcing a maximum size. Empty -> undefined. */
export async function readJsonBody(req: IncomingMessage, maxBytes = 8 * 1024 * 1024): Promise<unknown> {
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
  if (chunks.length === 0) return undefined;
  const text = Buffer.concat(chunks).toString('utf8');
  if (text.trim() === '') return undefined;
  try {
    return JSON.parse(text);
  } catch {
    throw new ApiError(400, 'BAD_JSON', {});
  }
}

/** Promise that resolves when a response drain event fires (backpressure). */
export function onceDrain(res: ServerResponse): Promise<void> {
  return new Promise((resolve) => res.once('drain', () => resolve()));
}

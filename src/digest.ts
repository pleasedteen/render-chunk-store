/**
 * Digest / manifest helpers.
 *
 * Every segment is addressed by the lowercase hex SHA-256 of its exact bytes.
 * A package manifest is an *ordered* list of digests; the same digest may
 * appear several times (duplicate positions are preserved on download).
 */

import { createHash } from 'node:crypto';
import { ApiError } from './util.ts';

export const DIGEST_RE = /^[0-9a-f]{64}$/;

export function sha256Hex(data: Buffer | Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

export function isDigest(value: unknown): value is string {
  return typeof value === 'string' && DIGEST_RE.test(value);
}

/**
 * Validates a client-supplied ordered manifest and canonicalises digests to
 * lowercase. Throws an ApiError(400) on the first malformed entry.
 */
export function normalizeManifest(input: unknown): string[] {
  if (!Array.isArray(input)) {
    throw new ApiError(400, 'BAD_MANIFEST', { reason: 'manifest must be an array of sha256 hex strings' });
  }
  return input.map((entry, i) => {
    if (typeof entry !== 'string' || !/^[0-9a-fA-F]{64}$/.test(entry)) {
      throw new ApiError(400, 'BAD_MANIFEST_ENTRY', { index: i, value: String(entry).slice(0, 80) });
    }
    return entry.toLowerCase();
  });
}

/** SHA-256 over the concatenation of segment bytes in manifest order. */
export function packageDigest(blobs: Buffer[]): string {
  const h = createHash('sha256');
  for (const b of blobs) h.update(b);
  return h.digest('hex');
}

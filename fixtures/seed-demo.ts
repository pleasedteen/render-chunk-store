#!/usr/bin/env node
/**
 * Seed a local demo data directory for the render-cache object store.
 *
 * Usage:
 *   node fixtures/seed-demo.ts [dataDir]
 *   npm run seed -- [dataDir]
 *
 * Defaults to ./data (the server's default DATA_DIR). The seeded store contains
 * two published rounds (with a duplicated segment position and cross-version
 * reuse) plus one unfinished upload, so `npm start` immediately has data to
 * browse and `POST /gc` has shared roots to preserve.
 *
 * This is also the "local data fixture" used by the documented curl walkthrough.
 */

import { existsSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Store } from '../src/store.ts';
import { sha256Hex } from '../src/digest.ts';

const here = dirname(fileURLToPath(import.meta.url));
const projectRoot = resolve(here, '..');
const dataDir = resolve(process.argv[2] ?? process.env.DATA_DIR ?? join(projectRoot, 'data'));

/** Deterministic pseudo-content so the fixture is reproducible. */
function makeBlob(seed: number, len: number): Buffer {
  const buf = Buffer.allocUnsafe(len);
  for (let i = 0; i < len; i++) {
    buf[i] = (i * 31 + seed * 101 + ((i >> 8) & 0x1f)) & 0xff;
  }
  return buf;
}

const store = new Store(dataDir);
store.init();

function ensureSegment(blob: Buffer): string {
  const digest = sha256Hex(blob);
  const path = store.segmentPath(digest);
  if (!existsSync(path)) writeFileSync(path, blob);
  return digest;
}

function publishPackage(task: string, blobs: Buffer[], manifest?: string[]): string {
  const digests = manifest ?? blobs.map(ensureSegment);
  const uid = store.createUpload({ manifest: digests, task }).id;
  // Place any brand-new content and confirm every position as an upload.
  blobs.forEach((blob, i) => {
    const d = digests[i];
    if (!store.hasSegmentFile(d)) {
      writeFileSync(store.segmentPath(d), blob);
    }
    store.confirmPosition(uid, i, 'upload');
  });
  const { version } = store.publishUpload(uid);
  return version.id;
}

// Round 001: four positions, tile A appears twice (duplicate position).
const tileA = makeBlob(1, 128 * 1024);
const tileB = makeBlob(2, 192 * 1024);
const tileC = makeBlob(3, 96 * 1024);
const v1 = publishPackage('render-round-001', [tileA, tileB, tileA, tileC], [
  sha256Hex(tileA),
  sha256Hex(tileB),
  sha256Hex(tileA),
  sha256Hex(tileC),
]);

// Round 002: reuses B and C, adds tile D.
const tileD = makeBlob(4, 256 * 1024);
const v2 = publishPackage('render-round-002', [tileB, tileD, tileC]);

// An unfinished upload referencing the shared tile B plus a new tile E;
// only position 0 is confirmed so clients can query/progress/resume it.
const tileE = makeBlob(5, 64 * 1024);
const dE = ensureSegment(tileE);
const active = store.createUpload({
  manifest: [sha256Hex(tileB), dE, sha256Hex(tileC)],
  task: 'render-round-003-in-progress',
});
store.confirmPosition(active.id, 0, 'reuse');
// Position 1's content exists but is not confirmed yet (demonstrates progress).

const stats = store.stats(0);
store.close();

console.log(JSON.stringify({
  seededDataDir: dataDir,
  versions: [v1, v2],
  unfinishedUpload: active.id,
  stats,
  nextSteps: [
    `npm start            # serves ${dataDir} on http://127.0.0.1:8080`,
    'curl -s http://127.0.0.1:8080/versions | head',
    `curl -OJ http://127.0.0.1:8080/versions/${v1}/content`,
    'curl -s -X POST http://127.0.0.1:8080/gc',
  ],
}, null, 2));

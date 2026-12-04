#!/usr/bin/env node
/**
 * Create a "garbage" package in a data directory: `count` unique segments are
 * uploaded, published as a version and immediately deleted, so their segment
 * files remain on disk but have no GC roots. Used by fixtures/fault-demo.sh
 * and manual GC experiments.
 *
 * Usage: node fixtures/make-garbage.ts [dataDir] [count] [sizeKb]
 */

import { resolve } from 'node:path';
import { Store } from '../src/store.ts';
import { sha256Hex } from '../src/digest.ts';
import { writeFileSync } from 'node:fs';

const dataDir = resolve(process.argv[2] ?? './data');
const count = Number(process.argv[3] ?? 12);
const sizeKb = Number(process.argv[4] ?? 16);

function makeBlob(seed: number, len: number): Buffer {
  const buf = Buffer.allocUnsafe(len);
  for (let i = 0; i < len; i++) buf[i] = (i * 17 + seed * 131) & 0xff;
  return buf;
}

const store = new Store(dataDir);
store.init();

const blobs = Array.from({ length: count }, (_, i) => makeBlob(1000 + i, sizeKb * 1024));
const digests = blobs.map((b) => sha256Hex(b));
const uid = store.createUpload({ manifest: digests, task: 'fault-fixture-garbage' }).id;
blobs.forEach((blob, i) => {
  writeFileSync(store.segmentPath(digests[i]), blob);
  store.confirmPosition(uid, i, 'upload');
});
const { version } = store.publishUpload(uid);
const deletion = store.deleteVersion(version.id);
const stats = store.stats(0);
store.close();

console.log(JSON.stringify({
  dataDir,
  garbageVersion: version.id,
  deleted: deletion,
  segments: digests,
  segmentFilesOnDisk: stats.segments.files,
  note: 'version deleted; these segments are now GC garbage until reclaimed',
}, null, 2));

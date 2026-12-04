/**
 * Suite 3: publish idempotency (a lost publish response retried on the same
 * session returns the original version id, including under concurrent
 * retries), download aliases, and version deletion semantics.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Api, concatBlobs, digestOf, listSegmentDigests, makeBlob, startServer } from './harness.ts';

async function publishReadyUpload(api: Api, blobs: Buffer[], task = 'idem'): Promise<string> {
  const digests = blobs.map(digestOf);
  const uid = (await api.createUpload(digests, task)).json.uploadId as string;
  for (let i = 0; i < blobs.length; i++) {
    const r = await api.putPosition(uid, i, blobs[i]);
    assert.equal(r.status, 200, r.text);
  }
  return uid;
}

test('retrying publish on one session returns the original version id', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const blobs = [makeBlob(30, 1200), makeBlob(31, 2400)];
    const uid = await publishReadyUpload(api, blobs, 'lost-response');

    const first = await api.publish(uid);
    assert.equal(first.status, 201, first.text);
    const vid = first.json.versionId as string;

    // Simulate a lost response: client retries the same session.
    const retry = await api.publish(uid);
    assert.equal(retry.status, 200);
    assert.equal(retry.json.alreadyPublished, true);
    assert.equal(retry.json.versionId, vid, 'retry must return the original version identifier');
    assert.equal(retry.json.version.id, vid);

    // Further retries and the upload record stay consistent.
    const retry2 = await api.publish(uid);
    assert.equal(retry2.json.versionId, vid);
    const up = await api.getUpload(uid);
    assert.equal(up.json.upload.status, 'published');
    assert.equal(up.json.upload.versionId, vid);

    const versions = await api.listVersions();
    assert.equal(versions.json.versions.length, 1, 'only one version may exist for the session');

    // All download entry points serve the same ordered bytes.
    const expected = concatBlobs(blobs);
    const viaContent = await api.download(vid);
    assert.ok(viaContent.buffer.equals(expected));
    for (const alias of [`/versions/${vid}/download`, `/download/${vid}`]) {
      const res = await fetch(`${srv.baseUrl}${alias}`);
      assert.equal(res.status, 200, alias);
      const buf = Buffer.from(await res.arrayBuffer());
      assert.ok(buf.equals(expected), `alias ${alias} must serve identical bytes`);
    }
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('concurrent publish retries all resolve to the same version', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const uid = await publishReadyUpload(api, [makeBlob(40, 900), makeBlob(41, 900)], 'concurrent');

    const results = await Promise.all([api.publish(uid), api.publish(uid), api.publish(uid)]);
    const ids = new Set(results.map((r) => r.json.versionId));
    assert.equal(ids.size, 1, 'concurrent publishes must converge on one version id');
    assert.ok(results.every((r) => r.status === 200 || r.status === 201));

    const versions = await api.listVersions();
    assert.equal(versions.json.versions.length, 1);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('delete rejects new downloads; delete is idempotent and GC frees the segments', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const blobs = [makeBlob(50, 3000), makeBlob(51, 3000)];
    const digests = blobs.map(digestOf);
    const uid = await publishReadyUpload(api, blobs, 'to-delete');
    const vid = (await api.publish(uid)).json.versionId as string;

    // A second, live version sharing one segment must keep it alive.
    const shared = blobs[0];
    const keepBlob = makeBlob(52, 500);
    const dKeep = digestOf(keepBlob);
    const createKeeper = await api.createUpload([digests[0], dKeep], 'keeper');
    assert.equal(createKeeper.status, 201, createKeeper.text);
    const uid2 = createKeeper.json.uploadId as string;
    assert.equal((await api.putPosition(uid2, 0, shared)).status, 200);
    const putKeep = await api.putPosition(uid2, 1, keepBlob);
    assert.equal(putKeep.status, 200, putKeep.text);
    const vid2 = (await api.publish(uid2)).json.versionId as string;

    const del = await api.deleteVersion(vid);
    assert.equal(del.status, 200, del.text);
    assert.equal(del.json.deleted, true);
    assert.equal(del.json.already, false);

    // Repeat delete is idempotent.
    const del2 = await api.deleteVersion(vid);
    assert.equal(del2.status, 200);
    assert.equal(del2.json.already, true);

    // New metadata/download requests are rejected.
    const meta = await api.getVersion(vid);
    assert.equal(meta.status, 410);
    assert.equal(meta.json.error.code, 'VERSION_DELETED');
    const dl = await api.download(vid);
    assert.equal(dl.status, 410);

    // Unknown id is 404, not 410.
    assert.equal((await api.getVersion('ver_nope')).status, 404);

    // Live version is untouched.
    const dl2 = await api.download(vid2);
    assert.equal(dl2.status, 200);
    assert.ok(dl2.buffer.equals(concatBlobs([shared, keepBlob])));

    // GC reclaims the deleted version's unique second segment; the shared and
    // keeper segments remain.
    const gc = await api.gc();
    const removed = new Set(gc.json.removed.map((r: any) => r.digest));
    assert.ok(removed.has(digests[1]), 'deleted-only segment must be reclaimed');
    assert.ok(!removed.has(digests[0]), 'shared segment stays via live version');
    assert.ok(!removed.has(dKeep));

    const files = listSegmentDigests(srv.dataDir).sort();
    assert.deepEqual(files, [digests[0], dKeep].sort());
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('deleted version stays rejected after restart; live version stays readable', async () => {
  const dataDir = mkdtempSync(join(tmpdir(), 'objstore-delete-'));
  let srv = await startServer({ dataDir });
  let vid = '';
  let liveVid = '';
  const blobs = [makeBlob(60, 800)];
  const liveBlobs = [makeBlob(61, 800)];
  try {
    const api = new Api(srv.baseUrl);
    const uid = await publishReadyUpload(api, blobs, 'delete-restart');
    vid = (await api.publish(uid)).json.versionId as string;
    const uidLive = await publishReadyUpload(api, liveBlobs, 'keep-restart');
    liveVid = (await api.publish(uidLive)).json.versionId as string;
    assert.equal((await api.deleteVersion(vid)).status, 200);
    await srv.stop();
  } finally {
    // srv already stopped inside; ensure handle released.
    await srv.whenExited.catch(() => undefined);
  }

  srv = await startServer({ dataDir });
  try {
    const api = new Api(srv.baseUrl);
    assert.equal((await api.download(vid)).status, 410, 'tombstone survives restart');
    const dl = await api.download(liveVid);
    assert.equal(dl.status, 200);
    assert.ok(dl.buffer.equals(concatBlobs(liveBlobs)), 'live version readable after restart');
    const versions = await api.listVersions();
    assert.equal(versions.json.versions.length, 1);
    assert.equal(versions.json.versions[0].id, liveVid);
  } finally {
    await srv.stop();
    rmSync(dataDir, { recursive: true, force: true });
  }
});

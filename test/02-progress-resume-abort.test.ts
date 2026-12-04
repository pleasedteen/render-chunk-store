/**
 * Suite 2: confirmation progress is durable; a SIGKILL of the server process
 * lets a client resume the same session after restart. Covers abort and the
 * reclaim of segments that only an aborted upload referenced.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  Api,
  concatBlobs,
  digestOf,
  listSegmentDigests,
  makeBlob,
  startServer,
} from './harness.ts';

test('hard-kill resume: confirmed positions survive SIGKILL and the session completes', async () => {
  const dataDir = mkdtempSync(join(tmpdir(), 'objstore-resume-'));
  const blobs = [makeBlob(3, 400), makeBlob(4, 500), makeBlob(5, 600), makeBlob(6, 700)];
  const digests = blobs.map(digestOf);
  let uid = '';

  try {
    const srv = await startServer({ dataDir });
    try {
      const api = new Api(srv.baseUrl);

      uid = (await api.createUpload(digests, 'resume-round')).json.uploadId as string;

      // Confirm positions 0 and 2 in arbitrary order; each response means the
      // progress transaction is durable.
      assert.equal((await api.putPosition(uid, 0, blobs[0])).status, 200);
      assert.equal((await api.putPosition(uid, 2, blobs[2])).status, 200);

      const mid = await api.getUpload(uid);
      assert.deepEqual(
        mid.json.upload.positions.map((p: any) => [p.index, p.confirmed]),
        [
          [0, true],
          [1, false],
          [2, true],
          [3, false],
        ],
      );

      // Force-end the process exactly as the requirement's crash scenario.
      await srv.kill9();
    } finally {
      await srv.whenExited.catch(() => undefined);
    }

    // Restart against the SAME local data directory.
    const restarted = await startServer({ dataDir });
    let vid = '';
    try {
      const api = new Api(restarted.baseUrl);
      const after = await api.getUpload(uid);
      assert.equal(after.status, 200);
      assert.equal(after.json.upload.status, 'active');
      assert.deepEqual(
        after.json.upload.positions.map((p: any) => p.confirmed),
        [true, false, true, false],
        'confirmed progress must survive process death',
      );

      // Resume with the remaining positions (1 and 3), out of order.
      assert.equal((await api.putPosition(uid, 3, blobs[3])).status, 200);
      assert.equal((await api.putPosition(uid, 1, blobs[1])).status, 200);

      const pub = await api.publish(uid);
      assert.equal(pub.status, 201, pub.text);
      vid = pub.json.versionId as string;

      const dl = await api.download(vid);
      assert.equal(dl.status, 200);
      assert.ok(
        dl.buffer.equals(concatBlobs(blobs)),
        'resumed package must be complete and ordered',
      );
    } finally {
      await restarted.stop();
    }

    // Restart once more and re-read the published version.
    const again = await startServer({ dataDir });
    try {
      const api = new Api(again.baseUrl);
      const versions = await api.listVersions();
      assert.equal(versions.json.versions.length, 1);
      assert.equal(versions.json.versions[0].id, vid);
      const dl = await api.download(vid);
      assert.ok(dl.buffer.equals(concatBlobs(blobs)), 'undeleted version survives restart');
    } finally {
      await again.stop();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test('abort releases the upload claim; GC reclaims only its unique segments', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);

    // Shared segment used by a published version.
    const shared = makeBlob(7, 2000);
    const dShared = digestOf(shared);
    const live = (await api.createUpload([dShared], 'live-task')).json.uploadId as string;
    assert.equal((await api.putPosition(live, 0, shared)).status, 200);
    const vLive = (await api.publish(live)).json.versionId as string;

    // Aborted upload with two unique segments plus the shared one.
    const u0 = makeBlob(8, 1500);
    const u1 = makeBlob(9, 1500);
    const d0 = digestOf(u0);
    const d1 = digestOf(u1);
    const aborted = (await api.createUpload([d0, dShared, d1], 'doomed')).json.uploadId as string;
    assert.equal((await api.putPosition(aborted, 0, u0)).status, 200);
    assert.equal((await api.putPosition(aborted, 2, u1)).status, 200);
    // Position 1 (shared) is confirmed by reuse; the session is still active.
    assert.equal((await api.confirmPosition(aborted, 1)).status, 200);

    // Abort is idempotent and blocks later publish.
    const ab1 = await api.abortUpload(aborted);
    assert.equal(ab1.status, 200);
    assert.equal(ab1.json.already, false);
    const ab2 = await api.abortUpload(aborted);
    assert.equal(ab2.status, 200);
    assert.equal(ab2.json.already, true);
    const pubAfterAbort = await api.publish(aborted);
    assert.equal(pubAfterAbort.status, 409);
    assert.equal(pubAfterAbort.json.error.code, 'UPLOAD_ABORTED');

    // Before GC all three files are on disk.
    let files = listSegmentDigests(srv.dataDir);
    assert.ok(files.includes(d0) && files.includes(d1) && files.includes(dShared));

    const gc = await api.gc();
    assert.equal(gc.status, 200, gc.text);
    assert.equal(gc.json.removedCount, 2);
    const removedDigests = (gc.json.removed as Array<{ digest: string }>)
      .map((r) => r.digest)
      .sort();
    assert.deepEqual(removedDigests, [d0, d1]);
    assert.ok(gc.json.freedBytes >= u0.length + u1.length);

    files = listSegmentDigests(srv.dataDir);
    assert.deepEqual(files.sort(), [dShared], 'shared/published segment is retained');

    // The live version still downloads fully.
    const dl = await api.download(vLive);
    assert.equal(dl.status, 200);
    assert.ok(dl.buffer.equals(shared));

    // A second GC is a no-op.
    const gc2 = await api.gc();
    assert.equal(gc2.json.removedCount, 0);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

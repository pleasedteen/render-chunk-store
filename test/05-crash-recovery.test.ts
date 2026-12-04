/**
 * Suite 5: crash recovery with the project's fault fixtures.
 *
 * Each scenario arms a deterministic SIGKILL injection point (see
 * src/faults.ts), drives the operation, asserts the server dies by SIGKILL,
 * restarts against the same data directory, and proves the durable progress /
 * identity / remaining cleanup is recovered.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import {
  Api,
  concatBlobs,
  digestOf,
  expectFetchFailure,
  listSegmentDigests,
  makeBlob,
  readUploadVersionId,
  startServer,
} from './harness.ts';

function freshDataDir(prefix: string): string {
  return mkdtempSync(join(tmpdir(), `objstore-${prefix}-`));
}

test('SIGKILL during position confirmation: restart resumes from committed positions', async () => {
  const dataDir = freshDataDir('crash-confirm');
  const blobs = [makeBlob(700, 3000), makeBlob(701, 3000), makeBlob(702, 3000)];
  const digests = blobs.map(digestOf);
  let uid = '';

  try {
    // Seed a published version so the digests exist and are reusable.
    const seed = await startServer({ dataDir });
    try {
      const api = new Api(seed.baseUrl);
      const baseUid = (await api.createUpload(digests, 'seed-version')).json.uploadId as string;
      for (let i = 0; i < 3; i++) assert.equal((await api.putPosition(baseUid, i, blobs[i])).status, 200);
      assert.equal((await api.publish(baseUid)).status, 201);

      // A second session over the same manifest; position 0 confirmed before
      // the crash window.
      uid = (await api.createUpload(digests, 'crash-confirm-session')).json.uploadId as string;
      assert.equal((await api.confirmPosition(uid, 0)).status, 200);
    } finally {
      await seed.stop();
    }

    // Armed fault server: hard-kill right after position 1's commit.
    const fault = await startServer({
      dataDir,
      env: { FAULT_CRASH_ON_CONFIRM: `${uid}:1` },
    });
    try {
      const api = new Api(fault.baseUrl);
      await expectFetchFailure(() => api.confirmPosition(uid, 1));
      const exit = await fault.whenExited;
      assert.equal(exit.signal, 'SIGKILL', 'fault fixture must force-kill the process');
    } finally {
      await fault.whenExited.catch(() => undefined);
    }

    // Restart without faults: positions 0 and 1 are durably confirmed.
    const recovered = await startServer({ dataDir });
    try {
      const api = new Api(recovered.baseUrl);
      const up = await api.getUpload(uid);
      assert.deepEqual(
        up.json.upload.positions.map((p: any) => p.confirmed),
        [true, true, false],
        'confirmation committed before SIGKILL must survive',
      );

      assert.equal((await api.confirmPosition(uid, 2)).status, 200);
      const pub = await api.publish(uid);
      assert.equal(pub.status, 201, pub.text);
      const vid = pub.json.versionId as string;
      const dl = await api.download(vid);
      assert.ok(dl.buffer.equals(concatBlobs(blobs)), 'recovered session yields exact package');

      // The seed version is still intact too.
      const versions = await api.listVersions();
      assert.equal(versions.json.versions.length, 2);
    } finally {
      await recovered.stop();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test('SIGKILL during publish: retry on restart returns the original persisted version id', async () => {
  const dataDir = freshDataDir('crash-publish');
  const blobs = [makeBlob(800, 2500), makeBlob(801, 2500)];
  let uid = '';

  try {
    const seed = await startServer({ dataDir });
    try {
      const api = new Api(seed.baseUrl);
      uid = (await api.createUpload(blobs.map(digestOf), 'crash-publish-session')).json.uploadId as string;
      assert.equal((await api.putPosition(uid, 0, blobs[0])).status, 200);
      assert.equal((await api.putPosition(uid, 1, blobs[1])).status, 200);
    } finally {
      await seed.stop();
    }

    const fault = await startServer({
      dataDir,
      env: { FAULT_CRASH_ON_PUBLISH: uid },
    });
    try {
      const api = new Api(fault.baseUrl);
      await expectFetchFailure(() => api.publish(uid));
      const exit = await fault.whenExited;
      assert.equal(exit.signal, 'SIGKILL');
    } finally {
      await fault.whenExited.catch(() => undefined);
    }

    // The publish transaction committed before the kill: the original version
    // id is already durable in SQLite.
    const originalVid = readUploadVersionId(dataDir, uid);
    assert.ok(originalVid, 'version id must be persisted at publish commit');

    // Sanity: exactly one version row was committed.
    const db = new DatabaseSync(join(dataDir, 'state.sqlite'));
    try {
      const row = db.prepare('SELECT COUNT(*) AS n FROM versions').get() as { n: number };
      assert.equal(row.n, 1);
    } finally {
      db.close();
    }

    // Restart and retry the same session: same identifier, complete content.
    const recovered = await startServer({ dataDir });
    try {
      const api = new Api(recovered.baseUrl);
      const retry = await api.publish(uid);
      assert.equal(retry.status, 200, retry.text);
      assert.equal(retry.json.alreadyPublished, true);
      assert.equal(retry.json.versionId, originalVid, 'lost publish response must resolve to original id');

      const dl = await api.download(originalVid!);
      assert.equal(dl.status, 200);
      assert.ok(dl.buffer.equals(concatBlobs(blobs)));

      const versions = await api.listVersions();
      assert.equal(versions.json.versions.length, 1);
      assert.equal(versions.json.versions[0].id, originalVid);
    } finally {
      await recovered.stop();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test('SIGKILL during GC: re-triggering GC after restart completes the remaining cleanup', async () => {
  const dataDir = freshDataDir('crash-gc');
  const liveBlobs = [makeBlob(900, 2000), makeBlob(901, 2000)];
  const liveDigests = liveBlobs.map(digestOf);
  const garbageBlobs = Array.from({ length: 12 }, (_, i) => makeBlob(950 + i, 1500));
  const garbageDigests = garbageBlobs.map(digestOf);
  let liveVid = '';

  try {
    const seed = await startServer({ dataDir });
    try {
      const api = new Api(seed.baseUrl);
      const liveUid = (await api.createUpload(liveDigests, 'keep')).json.uploadId as string;
      for (let i = 0; i < 2; i++) assert.equal((await api.putPosition(liveUid, i, liveBlobs[i])).status, 200);
      liveVid = (await api.publish(liveUid)).json.versionId as string;

      const gUid = (await api.createUpload(garbageDigests, 'garbage')).json.uploadId as string;
      for (let i = 0; i < garbageBlobs.length; i++) {
        assert.equal((await api.putPosition(gUid, i, garbageBlobs[i])).status, 200);
      }
      const gVid = (await api.publish(gUid)).json.versionId as string;
      assert.equal((await api.deleteVersion(gVid)).status, 200);

      assert.equal(listSegmentDigests(dataDir).length, 14);
    } finally {
      await seed.stop();
    }

    // Crash after the sweep has unlinked exactly 5 garbage segments.
    const fault = await startServer({ dataDir, env: { FAULT_GC_CRASH_AFTER: '5' } });
    try {
      const api = new Api(fault.baseUrl);
      await expectFetchFailure(() => api.gc());
      const exit = await fault.whenExited;
      assert.equal(exit.signal, 'SIGKILL');
    } finally {
      await fault.whenExited.catch(() => undefined);
    }

    // Five deletions are durable; nine files remain (2 live + 7 garbage).
    const remaining = listSegmentDigests(dataDir);
    assert.equal(remaining.length, 9);
    for (const d of liveDigests) assert.ok(remaining.includes(d), 'live segments never touched');
    const remainingGarbage = garbageDigests.filter((d) => remaining.includes(d));
    assert.equal(remainingGarbage.length, 7);

    // Re-trigger GC on the restarted process: it finishes the rest.
    const recovered = await startServer({ dataDir });
    try {
      const api = new Api(recovered.baseUrl);
      const gc = await api.gc();
      assert.equal(gc.status, 200, gc.text);
      assert.equal(gc.json.removedCount, 7, 'second GC removes the leftover garbage');

      const after = listSegmentDigests(dataDir).sort();
      assert.deepEqual(after, [...liveDigests].sort());

      const again = await api.gc();
      assert.equal(again.json.removedCount, 0);

      const dl = await api.download(liveVid);
      assert.equal(dl.status, 200);
      assert.ok(dl.buffer.equals(concatBlobs(liveBlobs)), 'live version survives interrupted GC');
    } finally {
      await recovered.stop();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

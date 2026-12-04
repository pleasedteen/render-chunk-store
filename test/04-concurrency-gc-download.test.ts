/**
 * Suite 4: concurrency.
 *
 *  - A slow (throttled) download streams while an active GC run reclaims
 *    UNRELATED garbage segments; the slow download finishes byte-exact and
 *    its segments survive that GC.
 *  - Deleting a version while its download is streaming, then running GC,
 *    must keep the in-flight download's segments (download lease) and let the
 *    response complete; only after the download ends does the next GC reclaim.
 *  - A slow GC sweep interleaves with concurrent upload/publish/download
 *    traffic; unrelated objects stay readable and writable throughout.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  Api,
  concatBlobs,
  digestOf,
  listSegmentDigests,
  makeBlob,
  sleep,
  startServer,
} from './harness.ts';

test('GC reclaims unrelated segments during a slow download; delete+GC cannot break an in-flight download', async () => {
  const srv = await startServer({ env: { DOWNLOAD_THROTTLE_MS: '20' } });
  try {
    const api = new Api(srv.baseUrl);

    // ---- A large slow package: 8 segments x 800 KiB (~6.4 MiB) ----------
    const slowBlobs = Array.from({ length: 8 }, (_, i) => makeBlob(100 + i, 800 * 1024));
    const slowDigests = slowBlobs.map(digestOf);
    const slowUid = (await api.createUpload(slowDigests, 'slow-render-round')).json
      .uploadId as string;
    for (let i = 0; i < slowBlobs.length; i++) {
      const r = await api.putPosition(slowUid, i, slowBlobs[i]);
      assert.equal(r.status, 200, r.text);
    }
    const vSlow = (await api.publish(slowUid)).json.versionId as string;

    // ---- An unrelated garbage package that is then deleted ---------------
    const garbageBlobs = Array.from({ length: 10 }, (_, i) => makeBlob(200 + i, 200 * 1024));
    const garbageDigests = garbageBlobs.map(digestOf);
    const gUid = (await api.createUpload(garbageDigests, 'garbage-round')).json.uploadId as string;
    for (let i = 0; i < garbageBlobs.length; i++) {
      assert.equal((await api.putPosition(gUid, i, garbageBlobs[i])).status, 200);
    }
    const vGarbage = (await api.publish(gUid)).json.versionId as string;
    assert.equal((await api.deleteVersion(vGarbage)).status, 200);

    assert.equal(listSegmentDigests(srv.dataDir).length, 18);

    // ---- Phase 1: slow download + GC concurrently -----------------------
    const slowRes = await api.openDownload(vSlow);
    assert.equal(slowRes.status, 200);
    assert.equal(slowRes.headers.get('x-segment-count'), '8');
    const slowBody = slowRes.arrayBuffer(); // client starts draining

    const gcDuring = await api.gc();
    assert.equal(gcDuring.status, 200, gcDuring.text);
    const removedDuring = new Set((gcDuring.json.removed as Array<{ digest: string }>).map((r) => r.digest));
    assert.equal(gcDuring.json.removedCount, 10);
    for (const d of garbageDigests) assert.ok(removedDuring.has(d), `garbage ${d} reclaimed during download`);
    for (const d of slowDigests) assert.ok(!removedDuring.has(d), 'downloaded package segments are not garbage');

    // Slow segments are still physically present while the download streams.
    const filesMidGc = listSegmentDigests(srv.dataDir);
    for (const d of slowDigests) assert.ok(filesMidGc.includes(d));

    const slowBuf = Buffer.from(await slowBody);
    assert.ok(
      slowBuf.equals(concatBlobs(slowBlobs)),
      'slow download must complete byte-exact alongside GC',
    );

    // Garbage files are gone; slow files remain.
    assert.deepEqual(listSegmentDigests(srv.dataDir).sort(), [...slowDigests].sort());

    // ---- Phase 2: delete during another slow download + GC --------------
    const res2 = await api.openDownload(vSlow);
    assert.equal(res2.status, 200); // success headers already received
    const body2 = res2.arrayBuffer();

    const del = await api.deleteVersion(vSlow);
    assert.equal(del.status, 200, del.text);

    // GC while the download is still streaming: lease protects every segment.
    const gcLease = await api.gc();
    assert.equal(gcLease.status, 200, gcLease.text);
    assert.equal(
      gcLease.json.removedCount,
      0,
      'segments of an in-progress download must not be reclaimed',
    );
    assert.deepEqual(listSegmentDigests(srv.dataDir).sort(), [...slowDigests].sort());

    const buf2 = Buffer.from(await body2);
    assert.ok(
      buf2.equals(concatBlobs(slowBlobs)),
      'download that received headers must finish fully after delete+GC',
    );

    // Download finished -> lease released -> next GC reclaims the deleted v.
    const gcAfter = await api.gc();
    assert.equal(gcAfter.json.removedCount, 8);
    assert.deepEqual(listSegmentDigests(srv.dataDir), []);

    // New downloads of the deleted version are rejected.
    const rejected = await api.download(vSlow);
    assert.equal(rejected.status, 410);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('unrelated reads and writes succeed while a GC sweep is running', async () => {
  const srv = await startServer({ env: { GC_STEP_DELAY_MS: '25' } });
  try {
    const api = new Api(srv.baseUrl);

    // Live package that concurrent reads must keep serving.
    const liveBlobs = [makeBlob(300, 20 * 1024), makeBlob(301, 20 * 1024), makeBlob(302, 20 * 1024)];
    const liveDigests = liveBlobs.map(digestOf);
    const liveUid = (await api.createUpload(liveDigests, 'live-during-gc')).json.uploadId as string;
    for (let i = 0; i < liveBlobs.length; i++) {
      assert.equal((await api.putPosition(liveUid, i, liveBlobs[i])).status, 200);
    }
    const vLive = (await api.publish(liveUid)).json.versionId as string;

    // 40 unique garbage segments behind a deleted version (~1s sweep with
    // the per-file fixture delay).
    const garbageBlobs = Array.from({ length: 40 }, (_, i) => makeBlob(400 + i, 4 * 1024));
    const garbageDigests = garbageBlobs.map(digestOf);
    const gUid = (await api.createUpload(garbageDigests, 'gc-fodder')).json.uploadId as string;
    for (let i = 0; i < garbageBlobs.length; i++) {
      assert.equal((await api.putPosition(gUid, i, garbageBlobs[i])).status, 200);
    }
    const vG = (await api.publish(gUid)).json.versionId as string;
    assert.equal((await api.deleteVersion(vG)).status, 200);

    // Kick off the sweep without awaiting it.
    const gcPromise = api.gc();
    await sleep(350); // let the sweep get partway (≈14 files)

    // While reclaim is in progress: write a brand-new package, publish it,
    // and read both the new and the pre-existing live version.
    const freshBlobs = [makeBlob(500, 12 * 1024), makeBlob(501, 12 * 1024)];
    const freshDigests = freshBlobs.map(digestOf);
    const freshUid = (await api.createUpload(freshDigests, 'during-sweep')).json.uploadId as string;
    assert.equal((await api.putPosition(freshUid, 0, freshBlobs[0])).status, 200);
    assert.equal((await api.putPosition(freshUid, 1, freshBlobs[1])).status, 200);
    const freshPub = await api.publish(freshUid);
    assert.equal(freshPub.status, 201, freshPub.text);
    const vFresh = freshPub.json.versionId as string;

    const liveDl = await api.download(vLive);
    assert.equal(liveDl.status, 200);
    assert.ok(liveDl.buffer.equals(concatBlobs(liveBlobs)));

    const freshDl = await api.download(vFresh);
    assert.equal(freshDl.status, 200);
    assert.ok(freshDl.buffer.equals(concatBlobs(freshBlobs)));

    const stats = await api.stats();
    assert.equal(stats.status, 200);
    assert.ok(stats.json.stats.segments.files >= 2 + 3);

    // The sweep finishes and removes exactly the 40 garbage segments.
    const gc = await gcPromise;
    assert.equal(gc.status, 200, gc.text);
    assert.equal(gc.json.removedCount, 40, `gc removed ${gc.json.removedCount}`);
    const removed = new Set((gc.json.removed as Array<{ digest: string }>).map((r) => r.digest));
    for (const d of garbageDigests) assert.ok(removed.has(d));
    for (const d of [...liveDigests, ...freshDigests]) assert.ok(!removed.has(d));

    // Everything still readable/writable after the sweep.
    assert.ok((await api.download(vLive)).buffer.equals(concatBlobs(liveBlobs)));
    assert.ok((await api.download(vFresh)).buffer.equals(concatBlobs(freshBlobs)));

    // Dry run now reports nothing reclaimable.
    const dry = await api.gc(true);
    assert.equal(dry.json.dryRun, true);
    assert.equal(dry.json.removedCount, 0);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

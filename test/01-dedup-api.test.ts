/**
 * Suite 1: ordered manifests, arbitrary-order position confirmation,
 * content-hash verification, cross-session reuse/dedup, duplicate positions,
 * publish + ordered download.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  Api,
  concatBlobs,
  digestOf,
  listSegmentDigests,
  makeBlob,
  startServer,
} from './harness.ts';

test('manifest validation and health', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const health = await api.request('GET', '/health');
    assert.equal(health.status, 200);
    assert.equal(health.json.ok, true);

    const bad1 = await api.createUpload(['not-a-digest']);
    assert.equal(bad1.status, 400);
    assert.equal(bad1.json.error.code, 'BAD_MANIFEST_ENTRY');

    const bad2 = await api.request('POST', '/uploads', { body: { manifest: 'nope' } });
    assert.equal(bad2.status, 400);
    assert.equal(bad2.json.error.code, 'BAD_MANIFEST');

    const badJson = await api.request('POST', '/uploads', { body: { manifest: [1, 2] } });
    assert.equal(badJson.status, 400);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('upload positions in any order, hash is verified, progress is queryable', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const b0 = makeBlob(0, 1000);
    const b1 = makeBlob(1, 2000);
    const b2 = makeBlob(2, 3000);
    const [d0, d1, d2] = [digestOf(b0), digestOf(b1), digestOf(b2)];

    const created = await api.createUpload([d0, d1, d2], 'round-42');
    assert.equal(created.status, 201);
    const uid = created.json.uploadId as string;
    assert.match(uid, /^up_/);

    const before = await api.getUpload(uid);
    assert.equal(before.status, 200);
    assert.equal(before.json.upload.confirmedCount, 0);
    assert.deepEqual(before.json.upload.positions.map((p: any) => p.confirmed), [false, false, false]);
    // Nothing uploaded yet -> reuse is not possible.
    assert.deepEqual(before.json.upload.positions.map((p: any) => p.reusable), [false, false, false]);

    // Wrong content must be rejected and must never be stored under the digest.
    const wrong = await api.putPosition(uid, 0, makeBlob(99, 1000));
    assert.equal(wrong.status, 422);
    assert.equal(wrong.json.error.code, 'DIGEST_MISMATCH');
    assert.equal(
      listSegmentDigests(srv.dataDir).includes(d0),
      false,
      'mismatched content must not become a segment',
    );

    // Confirm positions in non-sequential order: 2, then 0, then 1.
    const r2 = await api.putPosition(uid, 2, b2);
    assert.equal(r2.status, 200, r2.text);
    assert.equal(r2.json.via, 'upload');
    assert.equal(r2.json.bytes, b2.length);

    const r0 = await api.putPosition(uid, 0, b0);
    assert.equal(r0.status, 200, r0.text);

    // Position 1 via the generic content endpoint + digest-only confirm.
    const putSeg = await api.putSegment(d1, b1);
    assert.equal(putSeg.status, 200, putSeg.text);
    assert.equal(putSeg.json.placed, true);
    const c1 = await api.confirmPosition(uid, 1);
    assert.equal(c1.status, 200, c1.text);
    assert.equal(c1.json.via, 'reuse');

    const progress = await api.getUpload(uid);
    assert.equal(progress.json.upload.confirmedCount, 3);
    assert.equal(progress.json.upload.total, 3);
    assert.deepEqual(
      progress.json.upload.positions.map((p: any) => p.confirmed),
      [true, true, true],
    );

    // Unknown position / session.
    assert.equal((await api.putPosition(uid, 9, b0)).status, 404);
    assert.equal((await api.getUpload('up_does_not_exist')).status, 404);

    // Publishing an incomplete session is refused.
    const partial = await api.createUpload([d0, d1]);
    const puid = partial.json.uploadId;
    await api.putPosition(puid, 0, b0);
    const pubBad = await api.publish(puid);
    assert.equal(pubBad.status, 409);
    assert.equal(pubBad.json.error.code, 'POSITIONS_UNCONFIRMED');
    assert.deepEqual(pubBad.json.error.details.missing, [1]);

    // Publish the complete session and download in manifest order.
    const pub = await api.publish(uid);
    assert.equal(pub.status, 201, pub.text);
    const vid = pub.json.versionId as string;
    assert.match(vid, /^ver_/);
    assert.equal(pub.json.version.bytes, b0.length + b1.length + b2.length);

    const dl = await api.download(vid);
    assert.equal(dl.status, 200);
    assert.equal(dl.headers.get('x-segment-count'), '3');
    assert.ok(dl.buffer.equals(concatBlobs([b0, b1, b2])), 'download must equal ordered concatenation');

    const meta = await api.getVersion(vid);
    assert.equal(meta.status, 200);
    assert.deepEqual(meta.json.version.manifest, [d0, d1, d2]);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('same digest at multiple positions occupies one file and reuse works across uploads', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const b0 = makeBlob(10, 5000);
    const b1 = makeBlob(11, 7000);
    const d0 = digestOf(b0);
    const d1 = digestOf(b1);

    // First upload owns d0,d1 and publishes; both become version roots.
    const u1 = (await api.createUpload([d0, d1], 'task-A')).json.uploadId as string;
    assert.equal((await api.putPosition(u1, 0, b0)).status, 200);
    assert.equal((await api.putPosition(u1, 1, b1)).status, 200);
    const v1 = (await api.publish(u1)).json.versionId as string;

    // Second upload references d1 at positions 0 and 2 and d0 at position 1:
    // duplicate positions, reversed order, all satisfied by digest reuse.
    const manifest2 = [d1, d0, d1];
    const u2 = (await api.createUpload(manifest2, 'task-B')).json.uploadId as string;
    const status2 = await api.getUpload(u2);
    assert.deepEqual(
      status2.json.upload.positions.map((p: any) => p.reusable),
      [true, true, true],
      'existing segments must be reusable by digest',
    );

    // Confirm in arbitrary order using the digest-only endpoint.
    assert.equal((await api.confirmPosition(u2, 2)).status, 200);
    assert.equal((await api.confirmPosition(u2, 0)).status, 200);
    assert.equal((await api.confirmPosition(u2, 1, d0)).status, 200);

    // A digest pin that disagrees with the manifest is rejected.
    const pinBad = await api.confirmPosition(u2, 0, d0);
    assert.equal(pinBad.status, 400);
    assert.equal(pinBad.json.error.code, 'DIGEST_PIN_MISMATCH');

    const v2 = (await api.publish(u2)).json.versionId as string;
    const dl2 = await api.download(v2);
    assert.equal(dl2.status, 200);
    const expected2 = concatBlobs([b1, b0, b1]);
    assert.equal(dl2.buffer.length, expected2.length);
    assert.ok(dl2.buffer.equals(expected2), 'duplicate positions must be preserved');

    // Third upload re-uploads the same bytes through PUT /segments and uses
    // them at two positions.
    const u3 = (await api.createUpload([d1, d1], 'task-C')).json.uploadId as string;
    const seg = await api.putSegment(d1, b1);
    assert.equal(seg.status, 200);
    assert.equal(seg.json.placed, false, 'identical segment already present -> no new content');
    assert.equal((await api.confirmPosition(u3, 1)).status, 200);
    assert.equal((await api.confirmPosition(u3, 0)).status, 200);
    const v3 = (await api.publish(u3)).json.versionId as string;
    const dl3 = await api.download(v3);
    assert.ok(dl3.buffer.equals(concatBlobs([b1, b1])));

    // The whole store has exactly two unique content files for four packages
    // / many positions / multiple tasks.
    const files = listSegmentDigests(srv.dataDir);
    assert.deepEqual(files, [d0, d1]);

    // Both versions remain independently readable.
    assert.ok((await api.download(v1)).buffer.equals(concatBlobs([b0, b1])));
    assert.ok((await api.download(v2)).buffer.equals(concatBlobs([b1, b0, b1])));
    assert.ok((await api.download(v3)).buffer.equals(concatBlobs([b1, b1])));

    const versions = await api.listVersions();
    assert.equal(versions.json.versions.length, 3);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('reuse confirmation fails for a digest with no content and accepts upload afterwards', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const b = makeBlob(20, 1234);
    const d = digestOf(b);
    const u = (await api.createUpload([d])).json.uploadId as string;

    const miss = await api.confirmPosition(u, 0);
    assert.equal(miss.status, 409);
    assert.equal(miss.json.error.code, 'SEGMENT_CONTENT_MISSING');
    assert.equal(miss.json.error.details.digest, d);

    // Uploading the bytes unlocks confirmation.
    assert.equal((await api.putPosition(u, 0, b)).status, 200);
    const pub = await api.publish(u);
    assert.equal(pub.status, 201, pub.text);
    const dl = await api.download(pub.json.versionId);
    assert.ok(dl.buffer.equals(b));
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

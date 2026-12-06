/**
 * Suite 6: byte-offset resumable position uploads.
 *
 * Covers the contract:
 *   - query the acknowledged offset and resume from it;
 *   - blocks append exactly at the offset, wrong offsets are rejected;
 *   - a lost response (same block retried, last block included) never
 *     duplicates or corrupts bytes;
 *   - concurrent submissions at the same offset append exactly once;
 *   - only the full, hash-verified segment is confirmed/published/reusable —
 *     half-finished parts are not;
 *   - whole-segment PUT and manifest-ordered publish/download still work.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { statSync } from 'node:fs';
import {
  Api,
  concatBlobs,
  digestOf,
  listPartFiles,
  makeBlob,
  partFilePath,
  splitBlocks,
  startServer,
} from './harness.ts';
test('block upload: progress query, ordered appends, auto-finalise on the last block', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(11, 5_000);
    const digest = digestOf(seg);
    const uid = (await api.createUpload([digest], 'block-basic')).json.uploadId as string;

    // Nothing uploaded yet: the part slot exists in the API but has no state.
    let up = await api.getUpload(uid);
    assert.equal(up.status, 200);
    assert.equal(up.json.upload.positions[0].part, null);
    assert.equal(up.json.upload.positions[0].confirmed, false);

    const blocks = splitBlocks(seg, 4);
    let offset = 0;
    for (let i = 0; i < blocks.length; i++) {
      const r = await api.patchBlock(uid, 0, blocks[i], offset, seg.length);
      assert.equal(r.status, 200, r.text);
      offset += blocks[i].length;
      assert.equal(r.json.offset, offset);
      assert.equal(r.json.length, seg.length);
      assert.equal(r.json.reused, false);
      assert.equal(r.json.complete, i === blocks.length - 1);

      // The acknowledged offset is queryable at every step.
      const progress = await api.getUpload(uid);
      const part = progress.json.upload.positions[0].part;
      if (i < blocks.length - 1) {
        assert.notEqual(part, null);
        assert.equal(part.offset, offset, 'client can query the received offset');
        assert.equal(part.complete, false);
      } else {
        // The final block hash-verifies and finalises: no part row remains.
        assert.equal(part, null);
        assert.equal(progress.json.upload.positions[0].confirmed, true);
      }
    }

    // Final block auto-confirmed the position; the part file is gone.
    up = await api.getUpload(uid);
    assert.equal(up.json.upload.positions[0].confirmed, true);
    assert.equal(up.json.upload.positions[0].part, null);
    assert.deepEqual(listPartFiles(srv.dataDir), []);

    // Publish + ordered download stays byte-exact.
    const pub = await api.publish(uid);
    assert.equal(pub.status, 201);
    const dl = await api.download(pub.json.versionId as string);
    assert.ok(dl.buffer.equals(seg), 'downloaded segment equals the uploaded bytes');
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('resume after a broken connection: query offset and continue; no duplication', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(12, 7_777);
    const digest = digestOf(seg);
    const uid = (await api.createUpload([digest], 'broken-conn')).json.uploadId as string;

    const blocks = splitBlocks(seg, 5);
    // First two blocks land.
    let offset = 0;
    for (let i = 0; i < 2; i++) {
      const r = await api.patchBlock(uid, 0, blocks[i], offset, seg.length);
      assert.equal(r.status, 200);
      offset += blocks[i].length;
    }

    // "Connection dropped": the client only knows to ask where to resume.
    const progress = await api.getUpload(uid);
    const resumeAt = progress.json.upload.positions[0].part.offset as number;
    assert.equal(resumeAt, offset);
    // The part file on disk is exactly the acknowledged prefix length.
    assert.equal(statSync(partFilePath(srv.dataDir, uid, 0)).size, resumeAt);

    // Retrying an already-acknowledged block is an idempotent no-op.
    const retry = await api.patchBlock(uid, 0, blocks[1], blocks[0].length, seg.length);
    assert.equal(retry.status, 200);
    assert.equal(retry.json.reused, true);
    assert.equal(retry.json.offset, resumeAt);
    assert.equal(statSync(partFilePath(srv.dataDir, uid, 0)).size, resumeAt, 'retry must not append');

    // Continue from the reported offset.
    let cursor = resumeAt;
    for (let i = 2; i < blocks.length; i++) {
      const r = await api.patchBlock(uid, 0, blocks[i], cursor, seg.length);
      assert.equal(r.status, 200, r.text);
      cursor += blocks[i].length;
    }

    const up = await api.getUpload(uid);
    assert.equal(up.json.upload.positions[0].confirmed, true);
    const pub = await api.publish(uid);
    const dl = await api.download(pub.json.versionId as string);
    assert.ok(dl.buffer.equals(seg));
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('wrong offset is rejected and cannot overwrite the acknowledged prefix', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(13, 4_000);
    const digest = digestOf(seg);
    const uid = (await api.createUpload([digest], 'bad-offset')).json.uploadId as string;

    const first = seg.subarray(0, 1_000);
    const r1 = await api.patchBlock(uid, 0, first, 0, seg.length);
    assert.equal(r1.status, 200);

    // A block starting at a stale offset is a 409 with the expected offset.
    const stale = seg.subarray(500, 1_500);
    const bad = await api.patchBlock(uid, 0, stale, 500, seg.length);
    assert.equal(bad.status, 409);
    assert.equal(bad.json.error.code, 'OFFSET_MISMATCH');
    assert.equal(bad.json.error.details.expected, 1_000);
    assert.equal(bad.json.error.details.received, 500);

    // Prefix on disk is untouched.
    assert.equal(statSync(partFilePath(srv.dataDir, uid, 0)).size, 1_000);

    // A block appended at the valid resume offset that runs past the declared
    // segment length is rejected with 413 and writes nothing.
    const over = await api.patchBlock(
      uid,
      0,
      Buffer.alloc(seg.length), // offset 1000 + 4000 bytes > 4000
      1_000,
      seg.length,
    );
    assert.equal(over.status, 413);
    assert.equal(over.json.error.code, 'BLOCK_EXCEEDS_LENGTH');
    assert.equal(over.json.error.details.length, seg.length);
    assert.equal(statSync(partFilePath(srv.dataDir, uid, 0)).size, 1_000, 'overflow writes nothing');

    // Correct resume still completes.
    const rest = await api.patchBlock(uid, 0, seg.subarray(1_000), 1_000, seg.length);
    assert.equal(rest.status, 200);
    assert.equal(rest.json.complete, true);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('last-block retry after a lost response is idempotent (including explicit complete)', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(14, 3_333);
    const digest = digestOf(seg);
    const uid = (await api.createUpload([digest], 'last-retry')).json.uploadId as string;

    // Length unknown up front: upload with "*", then explicit complete.
    const blocks = splitBlocks(seg, 3);
    let offset = 0;
    for (const b of blocks) {
      const r = await api.patchBlock(uid, 0, b, offset, null);
      assert.equal(r.status, 200);
      assert.equal(r.json.length, null);
      offset += b.length;
    }
    // Cannot publish before completion: half-finished parts are not confirmed.
    const earlyPub = await api.publish(uid);
    assert.equal(earlyPub.status, 409);
    assert.equal(earlyPub.json.error.code, 'POSITIONS_UNCONFIRMED');

    const comp = await api.completePart(uid, 0, seg.length);
    assert.equal(comp.status, 200, comp.text);
    assert.equal(comp.json.confirmed, true);

    // Re-send the last block even though the position is now confirmed: the
    // server recognises the committed segment boundary and does not append.
    const lastBlock = blocks[blocks.length - 1];
    const lastStart = offset - lastBlock.length;
    const retry = await api.patchBlock(uid, 0, lastBlock, lastStart, null);
    assert.equal(retry.status, 200, retry.text);
    assert.equal(retry.json.reused, true);
    assert.equal(retry.json.complete, true);

    // Re-calling complete is idempotent as well.
    const compRetry = await api.completePart(uid, 0, seg.length);
    assert.equal(compRetry.status, 200);
    assert.equal(compRetry.json.confirmed, true);

    // A genuinely new write against the confirmed position is a conflict.
    const conflict = await api.patchBlock(uid, 0, Buffer.alloc(1), 0, null);
    assert.equal(conflict.status, 409);
    assert.equal(conflict.json.error.code, 'POSITION_ALREADY_CONFIRMED');

    const pub = await api.publish(uid);
    const dl = await api.download(pub.json.versionId as string);
    assert.ok(dl.buffer.equals(seg));
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('concurrent same-offset submissions append exactly once and never interleave', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(15, 6_000);
    const digest = digestOf(seg);
    const uid = (await api.createUpload([digest], 'concurrent')).json.uploadId as string;

    // Seed an acknowledged prefix first.
    const head = seg.subarray(0, 2_000);
    assert.equal((await api.patchBlock(uid, 0, head, 0, seg.length)).status, 200);

    const sameBlock = seg.subarray(2_000, 4_000);
    // Five identical PATCHes at the SAME offset race each other.
    const attempts = await Promise.all(
      Array.from({ length: 5 }, () => api.patchBlock(uid, 0, sameBlock, 2_000, seg.length)),
    );
    const ok = attempts.filter((a) => a.status === 200);
    assert.equal(ok.length, 5, 'all racing requests get a success response');
    const appenders = ok.filter((a) => a.json.reused === false);
    assert.equal(appenders.length, 1, 'exactly one request actually appends');
    assert.equal(ok[0].json.offset, 4_000);

    // The part file holds the prefix + one block only — no duplication.
    assert.equal(statSync(partFilePath(srv.dataDir, uid, 0)).size, 4_000);

    // Finish; hash verification proves the bytes were never interleaved.
    const tail = await api.patchBlock(uid, 0, seg.subarray(4_000), 4_000, seg.length);
    assert.equal(tail.status, 200);
    assert.equal(tail.json.complete, true);

    const pub = await api.publish(uid);
    const dl = await api.download(pub.json.versionId as string);
    assert.ok(dl.buffer.equals(seg), 'hash check + byte equality after racing writes');
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('hash mismatch keeps the half-finished part unconfirmed and unpublished', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(16, 2_500);
    const digest = digestOf(seg);
    // Wrong pin: same length, different content digest.
    const other = makeBlob(17, 2_500);
    const wrongDigest = digestOf(other);
    const uid = (await api.createUpload([digest], 'hash-fail')).json.uploadId as string;

    // Upload the wrong bytes in blocks; bytes are only hash-checked at finish.
    const blocks = splitBlocks(other, 3);
    let offset = 0;
    for (let i = 0; i < blocks.length - 1; i++) {
      const r = await api.patchBlock(uid, 0, blocks[i], offset, other.length);
      assert.equal(r.status, 200);
      offset += blocks[i].length;
    }
    // The final block triggers hash verification against the pinned digest.
    const finalBlock = await api.patchBlock(
      uid,
      0,
      blocks[blocks.length - 1],
      offset,
      other.length,
    );
    assert.equal(finalBlock.status, 422);
    assert.equal(finalBlock.json.error.code, 'DIGEST_MISMATCH');

    // The mismatched part stays unconfirmed but its bytes remain on disk so
    // the client can inspect/discard and re-upload.
    const last = await api.getUpload(uid);
    assert.equal(last.json.upload.positions[0].confirmed, false, 'mismatched part stays unconfirmed');
    assert.notEqual(last.json.upload.positions[0].part, null);
    assert.equal(listPartFiles(srv.dataDir).length, 1);
    const pub = await api.publish(uid);
    assert.equal(pub.status, 409, 'a half-finished / mismatched part cannot be published');

    // Discard and upload the correct bytes.
    assert.equal((await api.discardPart(uid, 0)).status, 200);
    assert.deepEqual(listPartFiles(srv.dataDir), []);
    const good = await api.patchBlock(uid, 0, seg, 0, seg.length);
    assert.equal(good.status, 200);
    assert.equal(good.json.complete, true);
    const pub2 = await api.publish(uid);
    const dl = await api.download(pub2.json.versionId as string);
    assert.ok(dl.buffer.equals(seg));
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('resumable upload coexists with whole-segment PUT and cross-session digest reuse', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const a = makeBlob(21, 1_200);
    const b = makeBlob(22, 900);
    const c = makeBlob(23, 700);
    const [da, db, dc] = [a, b, c].map(digestOf);

    // Session 1: position 0 via blocks, position 1 via whole-segment PUT.
    const uid = (await api.createUpload([da, db], 'mixed')).json.uploadId as string;
    const blocks = splitBlocks(a, 3);
    let off = 0;
    for (const blk of blocks) {
      const r = await api.patchBlock(uid, 0, blk, off, a.length);
      assert.equal(r.status, 200);
      off += blk.length;
    }
    assert.equal((await api.putPosition(uid, 1, b)).status, 200);
    const v1 = (await api.publish(uid)).json.versionId as string;

    // Session 2 reuses the digests (no bytes re-sent), including a duplicate
    // position; plus one genuinely new segment uploaded by blocks.
    const uid2 = (await api.createUpload([db, da, db, dc], 'reuse')).json.uploadId as string;
    for (const i of [0, 1, 2]) {
      const r = await api.confirmPosition(uid2, i);
      assert.equal(r.status, 200, r.text);
    }
    const cBlocks = splitBlocks(c, 2);
    let cOff = 0;
    for (const blk of cBlocks) {
      const r = await api.patchBlock(uid2, 3, blk, cOff, c.length);
      assert.equal(r.status, 200);
      cOff += blk.length;
    }
    const v2 = (await api.publish(uid2)).json.versionId as string;

    const dl1 = await api.download(v1);
    assert.ok(dl1.buffer.equals(concatBlobs([a, b])));
    const dl2 = await api.download(v2);
    assert.ok(
      dl2.buffer.equals(concatBlobs([b, a, b, c])),
      'manifest order and duplicate positions preserved across reuse',
    );

    // Half-finished parts are never reusable: start a blocked upload, then a
    // second session must fail to confirm that digest until bytes are complete.
    const secret = makeBlob(24, 333);
    const dSecret = digestOf(secret);
    const u3 = (await api.createUpload([dSecret], 'half')).json.uploadId as string;
    assert.equal((await api.patchBlock(u3, 0, secret.subarray(0, 100), 0, null)).status, 200);
    const u4 = (await api.createUpload([dSecret], 'wants-reuse')).json.uploadId as string;
    const reuseFail = await api.confirmPosition(u4, 0);
    assert.equal(reuseFail.status, 409);
    assert.equal(reuseFail.json.error.code, 'SEGMENT_CONTENT_MISSING');
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('X-Upload-Offset header variant works the same as Content-Range', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(25, 2_048);
    const digest = digestOf(seg);
    const uid = (await api.createUpload([digest], 'headers')).json.uploadId as string;
    const half = seg.subarray(0, 1_024);
    const r1 = await api.patchBlockHeaders(uid, 0, half, 0, seg.length);
    assert.equal(r1.status, 200, r1.text);
    assert.equal(r1.json.offset, 1_024);
    const r2 = await api.patchBlockHeaders(uid, 0, seg.subarray(1_024), 1_024, seg.length);
    assert.equal(r2.status, 200);
    assert.equal(r2.json.complete, true);
    const pub = await api.publish(uid);
    const dl = await api.download(pub.json.versionId as string);
    assert.ok(dl.buffer.equals(seg));
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

const { test } = require('node:test');
const assert = require('node:assert');
const { rtpSeqGapLoss } = require('../lib/rtp-seq');

test('rtpSeqGapLoss: sequential packets', () => {
  let last = null;
  for (let i = 0; i < 5; i++) {
    const g = rtpSeqGapLoss(last, i & 0xffff);
    assert.strictEqual(g.lost, 0);
    last = g.nextLast;
  }
});

test('rtpSeqGapLoss: one lost packet', () => {
  const a = rtpSeqGapLoss(100, 102);
  assert.strictEqual(a.lost, 1);
  assert.strictEqual(a.nextLast, 102);
});

test('rtpSeqGapLoss: wrap 0xffff → 0', () => {
  const g = rtpSeqGapLoss(0xffff, 0);
  assert.strictEqual(g.lost, 0);
});

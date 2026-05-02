const { test } = require('node:test');
const assert = require('node:assert');
const { createSimpleNoiseSuppressorState, simpleNoiseSuppressFrame } = require('../lib/simple-ns');

test('simpleNoiseSuppressFrame runs without throw', () => {
  const st = createSimpleNoiseSuppressorState();
  const pcm = new Int16Array(160);
  for (let i = 0; i < pcm.length; i++) pcm[i] = Math.round(800 * Math.sin(i / 12));
  simpleNoiseSuppressFrame(st, pcm);
  assert.strictEqual(pcm.length, 160);
});

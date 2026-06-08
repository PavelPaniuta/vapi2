'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert');
const { InboundRmsVad } = require('../lib/inbound-rms-vad');

function loudFrame() {
  const a = new Int16Array(320);
  for (let i = 0; i < a.length; i++) a[i] = 2000;
  return a;
}

function silentFrame() {
  return new Int16Array(320);
}

describe('InboundRmsVad', () => {
  it('debounced speech_start when AI not audible', () => {
    const vad = new InboundRmsVad({ rmsThreshold: 100, debounceMs: 200, silenceMs: 700 });
    let t = 1000;
    let started = false;
    for (let i = 0; i < 5; i++) {
      const { events } = vad.processFrame(loudFrame(), t, false);
      if (events.some((e) => e.type === 'speech_start')) started = true;
      t += 20;
    }
    assert.strictEqual(started, false);
    t += 200;
    const { events } = vad.processFrame(loudFrame(), t, false);
    assert.ok(events.some((e) => e.type === 'speech_start'));
  });

  it('hard barge on first loud frame while AI audible', () => {
    const vad = new InboundRmsVad({ rmsThreshold: 100, hardMinFrames: 1 });
    const { events } = vad.processFrame(loudFrame(), 5000, true);
    assert.ok(events.some((e) => e.type === 'barge_hard'));
    const again = vad.processFrame(loudFrame(), 5020, true);
    assert.strictEqual(again.events.some((e) => e.type === 'barge_hard'), false);
  });

  it('speech_stop after silence', () => {
    const vad = new InboundRmsVad({ rmsThreshold: 100, debounceMs: 150, silenceMs: 200 });
    let t = 0;
    vad.processFrame(loudFrame(), t, false);
    t += 200;
    vad.processFrame(loudFrame(), t, false);
    t += 20;
    vad.processFrame(silentFrame(), t, false);
    t += 220;
    const { events } = vad.processFrame(silentFrame(), t, false);
    assert.ok(events.some((e) => e.type === 'speech_stop'));
  });
});

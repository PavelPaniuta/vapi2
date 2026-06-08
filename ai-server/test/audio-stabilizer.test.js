'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert');
const { AudioStabilizer, rmsPcm16 } = require('../lib/audio-stabilizer');

function toneFrame(amp) {
  const a = new Int16Array(320);
  for (let i = 0; i < a.length; i++) a[i] = amp;
  return a;
}

describe('AudioStabilizer', () => {
  it('noise gate zeros quiet uplink', () => {
    const s = new AudioStabilizer({ enabled: true, gateOpenRms: 500 });
    const quiet = new Int16Array(320);
    quiet.fill(10);
    const r = s.processUplink(quiet);
    assert.strictEqual(r.gated, true);
    assert.strictEqual(quiet[0], 0);
  });

  it('AGC raises quiet speech above gate', () => {
    const s = new AudioStabilizer({ enabled: true, gateOpenRms: 200, targetRms: 3000 });
    const speech = toneFrame(400);
    s.processUplink(speech);
    assert.ok(rmsPcm16(speech) > 400);
  });

  it('softRepeat640 attenuates', () => {
    const s = new AudioStabilizer({ plcGain: 0.5 });
    const buf = Buffer.alloc(640);
    for (let i = 0; i < 320; i++) buf.writeInt16LE(1000, i * 2);
    const out = s.softRepeat640(buf);
    assert.strictEqual(out.readInt16LE(0), 500);
  });
});

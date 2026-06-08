'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert');
const { UplinkAudit, logUplinkAuditReport } = require('../lib/uplink-audit');

describe('UplinkAudit', () => {
  it('tracks RTP and WS append in window', () => {
    const a = new UplinkAudit();
    const pcm = new Int16Array(320);
    for (let i = 0; i < pcm.length; i++) pcm[i] = 1500;
    a.noteRtpIn(pcm, 1000);
    a.noteAfterStab(pcm, false);
    const buf = Buffer.alloc(960);
    for (let i = 0; i < 480; i++) buf.writeInt16LE(1200, i * 2);
    a.noteResample24(buf);
    a.noteWsAppendSent(960, buf.subarray(0, 960));
    a.noteCommitted();
    const r = a.buildReport(2, { bytesSinceClear: 960, openaiReady: true, wsOpen: true });
    assert.ok(r.rtpPps >= 0);
    assert.ok(r.rtpRmsAvg > 1000);
    assert.ok(r.wsAppendBytes === 960);
    assert.strictEqual(r.oaiCommitted, 1);
    assert.ok(logUplinkAuditReport(r).includes('[uplink-audit]'));
  });
});

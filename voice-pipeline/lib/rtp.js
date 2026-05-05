'use strict';

/** RTP v2 parse / build for fixed 20 ms PCM16 mono frames @ SAMPLE_RATE. */

function parseRtp(buf) {
  if (buf.length < 12) return null;
  const v = buf[0] >> 6;
  if (v !== 2) return null;
  const cc = buf[0] & 0x0f;
  const pt = buf[1] & 0x7f;
  const seq = buf.readUInt16BE(2);
  const ts = buf.readUInt32BE(4);
  const ssrc = buf.readUInt32BE(8);
  const off = 12 + cc * 4;
  if (buf.length <= off) return null;
  const payload = buf.subarray(off);
  return { pt, seq, ts, ssrc, payload };
}

function buildRtpPacket(payload, seq, ts, ssrc, payloadType) {
  const header = Buffer.alloc(12);
  header[0] = 0x80;
  header[1] = payloadType & 0x7f;
  header.writeUInt16BE(seq & 0xffff, 2);
  header.writeUInt32BE(ts >>> 0, 4);
  header.writeUInt32BE(ssrc >>> 0, 8);
  return Buffer.concat([header, payload]);
}

module.exports = { parseRtp, buildRtpPacket };

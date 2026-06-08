'use strict';

const SILENT_RMS_16K = Number(process.env.UPLINK_AUDIT_SILENT_RMS || 80);
const SILENT_RMS_24K = Number(process.env.UPLINK_AUDIT_SILENT_RMS_24K || 100);

function rmsPcm16(pcm) {
  if (!pcm || !pcm.length) return 0;
  let sum = 0;
  for (let i = 0; i < pcm.length; i++) sum += pcm[i] * pcm[i];
  return Math.sqrt(sum / pcm.length);
}

function peakPcm16(pcm) {
  if (!pcm || !pcm.length) return 0;
  let p = 0;
  for (let i = 0; i < pcm.length; i++) {
    const a = Math.abs(pcm[i]);
    if (a > p) p = a;
  }
  return p;
}

function bufferLeToInt16(buf) {
  const n = Math.floor(buf.length / 2);
  const out = new Int16Array(n);
  for (let i = 0; i < n; i++) out[i] = buf.readInt16LE(i * 2);
  return out;
}

class UplinkAudit {
  constructor() {
    this._silenceRunMs = 0;
    this._lastFrameAt = 0;
    this.resetWindow();
  }

  resetWindow() {
    this._w = {
      rtpFrames: 0,
      rtpRmsSum: 0,
      rtpRmsMax: 0,
      rtpPeakMax: 0,
      rtpSilentFrames: 0,
      maxSilenceRunMs: 0,
      stabGatedFrames: 0,
      postStabRmsSum: 0,
      postStabRmsMax: 0,
      postStabPeakMax: 0,
      resampleInFrames: 0,
      resample24RmsSum: 0,
      resample24RmsMax: 0,
      resample24PeakMax: 0,
      resample24SilentFrames: 0,
      wsAppendBytes: 0,
      wsAppendFrames: 0,
      wsSilentFrames: 0,
      prebufPushBytes: 0,
      oaiCommitted: 0,
      oaiCommitSent: 0,
      oaiClearSent: 0,
      oaiSpeechStarted: 0,
      oaiSpeechStopped: 0,
      oaiCommitEmpty: 0,
      oaiAppendErrors: 0
    };
    this._silenceRunMs = 0;
  }

  /**
   * @param {Int16Array} pcm16 raw from RTP decode (before stabilizer)
   * @param {number} nowMs
   */
  noteRtpIn(pcm16, nowMs) {
    if (!pcm16 || !pcm16.length) return;
    const w = this._w;
    w.rtpFrames++;
    const rms = rmsPcm16(pcm16);
    const peak = peakPcm16(pcm16);
    w.rtpRmsSum += rms;
    if (rms > w.rtpRmsMax) w.rtpRmsMax = rms;
    if (peak > w.rtpPeakMax) w.rtpPeakMax = peak;

    const silent = rms < SILENT_RMS_16K;
    if (silent) {
      w.rtpSilentFrames++;
      if (this._lastFrameAt > 0) this._silenceRunMs += Math.min(40, nowMs - this._lastFrameAt);
    } else {
      if (this._silenceRunMs > w.maxSilenceRunMs) w.maxSilenceRunMs = this._silenceRunMs;
      this._silenceRunMs = 0;
    }
    this._lastFrameAt = nowMs;
  }

  /** @param {Int16Array} pcm16 after stabilizer */
  noteAfterStab(pcm16, gated) {
    const w = this._w;
    if (gated) {
      w.stabGatedFrames++;
      return;
    }
    const rms = rmsPcm16(pcm16);
    const peak = peakPcm16(pcm16);
    w.postStabRmsSum += rms;
    if (rms > w.postStabRmsMax) w.postStabRmsMax = rms;
    if (peak > w.postStabPeakMax) w.postStabPeakMax = peak;
  }

  /** @param {Buffer} buf960 pcm16 @ 24 kHz LE */
  noteResample24(buf960) {
    const w = this._w;
    w.resampleInFrames++;
    const pcm = bufferLeToInt16(buf960);
    const rms = rmsPcm16(pcm);
    const peak = peakPcm16(pcm);
    w.resample24RmsSum += rms;
    if (rms > w.resample24RmsMax) w.resample24RmsMax = rms;
    if (peak > w.resample24PeakMax) w.resample24PeakMax = peak;
    if (rms < SILENT_RMS_24K) w.resample24SilentFrames++;
  }

  noteWsAppendSent(byteLen, buf960) {
    const w = this._w;
    w.wsAppendBytes += byteLen;
    w.wsAppendFrames++;
    if (buf960 && buf960.length >= 960) {
      const pcm = bufferLeToInt16(buf960);
      if (rmsPcm16(pcm) < SILENT_RMS_24K) w.wsSilentFrames++;
    }
  }

  notePrebufPush(bytes) {
    this._w.prebufPushBytes += bytes;
  }

  noteCommitSent() {
    this._w.oaiCommitSent++;
  }

  noteClearSent() {
    this._w.oaiClearSent++;
  }

  noteCommitted() {
    this._w.oaiCommitted++;
  }

  noteSpeechStarted() {
    this._w.oaiSpeechStarted++;
  }

  noteSpeechStopped() {
    this._w.oaiSpeechStopped++;
  }

  noteCommitEmpty() {
    this._w.oaiCommitEmpty++;
  }

  noteAppendError() {
    this._w.oaiAppendErrors++;
  }

  /**
   * @param {number} dtSec window seconds
   * @param {object} snap live OpenAI session fields
   */
  buildReport(dtSec, snap = {}) {
    const w = this._w;
    const dt = Math.max(0.001, dtSec);
    const rtpPps = Math.round(w.rtpFrames / dt);
    const rtpRmsAvg = w.rtpFrames > 0 ? Math.round(w.rtpRmsSum / w.rtpFrames) : 0;
    const postStabRmsAvg =
      w.rtpFrames - w.stabGatedFrames > 0
        ? Math.round(w.postStabRmsSum / Math.max(1, w.rtpFrames - w.stabGatedFrames))
        : 0;
    const resample24RmsAvg =
      w.resampleInFrames > 0 ? Math.round(w.resample24RmsSum / w.resampleInFrames) : 0;
    const wsSilentPct =
      w.wsAppendFrames > 0 ? Math.round((w.wsSilentFrames / w.wsAppendFrames) * 1000) / 10 : 0;
    const rtpSilentPct =
      w.rtpFrames > 0 ? Math.round((w.rtpSilentFrames / w.rtpFrames) * 1000) / 10 : 0;
    const convRatio =
      postStabRmsAvg > 0 && resample24RmsAvg > 0
        ? Math.round((resample24RmsAvg / postStabRmsAvg) * 100) / 100
        : null;

    return {
      rtpPps,
      rtpFrames: w.rtpFrames,
      rtpRmsAvg,
      rtpRmsMax: Math.round(w.rtpRmsMax),
      rtpPeakMax: w.rtpPeakMax,
      rtpSilentPct,
      silenceRunMs: this._silenceRunMs,
      maxSilenceRunMs: Math.max(w.maxSilenceRunMs, this._silenceRunMs),
      stabGatedFrames: w.stabGatedFrames,
      postStabRmsAvg,
      postStabRmsMax: Math.round(w.postStabRmsMax),
      postStabPeakMax: w.postStabPeakMax,
      resampleFrames: w.resampleInFrames,
      resample24RmsAvg,
      resample24RmsMax: Math.round(w.resample24RmsMax),
      resample24PeakMax: w.resample24PeakMax,
      resample24SilentPct:
        w.resampleInFrames > 0
          ? Math.round((w.resample24SilentFrames / w.resampleInFrames) * 1000) / 10
          : 0,
      convRmsRatio16kTo24k: convRatio,
      wsAppendBytes: w.wsAppendBytes,
      wsAppendFrames: w.wsAppendFrames,
      wsSilentPct,
      prebufPushBytes: w.prebufPushBytes,
      bytesSinceClear: snap.bytesSinceClear ?? null,
      pendingIn24k: snap.pendingIn24k ?? null,
      oaiCommitted: w.oaiCommitted,
      oaiCommitSent: w.oaiCommitSent,
      oaiClearSent: w.oaiClearSent,
      oaiSpeechStarted: w.oaiSpeechStarted,
      oaiSpeechStopped: w.oaiSpeechStopped,
      oaiCommitEmpty: w.oaiCommitEmpty,
      oaiAppendErrors: w.oaiAppendErrors,
      openaiReady: snap.openaiReady ?? null,
      wsOpen: snap.wsOpen ?? null
    };
  }
}

function uplinkAuditEnabled() {
  return process.env.UPLINK_AUDIT === '1' || String(process.env.AUDIO_DEBUG || '').trim() === '1';
}

function createUplinkAudit() {
  return uplinkAuditEnabled() ? new UplinkAudit() : null;
}

function logUplinkAuditReport(report) {
  const r = report;
  const lines = [
    '[uplink-audit]',
    'rtp_pps=' + r.rtpPps,
    'rtp_frames=' + r.rtpFrames,
    'rtp_rms_avg=' + r.rtpRmsAvg,
    'rtp_rms_max=' + r.rtpRmsMax,
    'rtp_peak=' + r.rtpPeakMax,
    'rtp_silent_pct=' + r.rtpSilentPct + '%',
    'silence_run_ms=' + r.silenceRunMs,
    'max_silence_run_ms=' + r.maxSilenceRunMs,
    '| stab_gated=' + r.stabGatedFrames,
    'post_stab_rms_avg=' + r.postStabRmsAvg,
    'post_stab_peak=' + r.postStabPeakMax,
    '| resample_frames=' + r.resampleFrames,
    'rms24_avg=' + r.resample24RmsAvg,
    'rms24_max=' + r.resample24RmsMax,
    'peak24=' + r.resample24PeakMax,
    'silent24_pct=' + r.resample24SilentPct + '%',
    'conv_rms_ratio=' + (r.convRmsRatio16kTo24k != null ? r.convRmsRatio16kTo24k : '-'),
    '| ws_append_bytes=' + r.wsAppendBytes,
    'ws_frames=' + r.wsAppendFrames,
    'ws_silent_pct=' + r.wsSilentPct + '%',
    'prebuf_bytes=' + r.prebufPushBytes,
    'bytes_since_clear=' + r.bytesSinceClear,
    'pending24=' + r.pendingIn24k,
    '| oai_committed=' + r.oaiCommitted,
    'commit_sent=' + r.oaiCommitSent,
    'clear_sent=' + r.oaiClearSent,
    'speech_started=' + r.oaiSpeechStarted,
    'speech_stopped=' + r.oaiSpeechStopped,
    'commit_empty=' + r.oaiCommitEmpty,
    'append_err=' + r.oaiAppendErrors,
    'ready=' + (r.openaiReady ? '1' : '0'),
    'ws=' + (r.wsOpen ? '1' : '0')
  ];
  return lines.join(' ');
}

module.exports = {
  UplinkAudit,
  createUplinkAudit,
  uplinkAuditEnabled,
  logUplinkAuditReport,
  rmsPcm16,
  peakPcm16
};

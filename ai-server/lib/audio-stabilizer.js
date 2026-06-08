'use strict';

const RTP_FRAME_BYTES_16K = 640;

function rmsPcm16(pcm) {
  if (!pcm || !pcm.length) return 0;
  let sum = 0;
  for (let i = 0; i < pcm.length; i++) sum += pcm[i] * pcm[i];
  return Math.sqrt(sum / pcm.length);
}

function isNearClipSample(s) {
  return s >= 32000 || s <= -32000;
}

function clamp(v, lo, hi) {
  return v < lo ? lo : v > hi ? hi : v;
}

/**
 * Uplink/downlink PCM16 stabilizer: AGC, energy noise gate, clipping + silence metrics.
 */
class AudioStabilizer {
  constructor(opts = {}) {
    this.enabled = opts.enabled !== false;
    this.targetRms = Number(opts.targetRms ?? process.env.AUDIO_STAB_TARGET_RMS ?? 3200);
    this.gateOpenRms = Number(opts.gateOpenRms ?? process.env.AUDIO_STAB_GATE_RMS ?? 120);
    this.gateCloseRatio = Number(opts.gateCloseRatio ?? process.env.AUDIO_STAB_GATE_HYST ?? 0.55);
    this.agcMin = Number(opts.agcMin ?? 0.35);
    this.agcMax = Number(opts.agcMax ?? 3.5);
    this.agcSmooth = Number(opts.agcSmooth ?? 0.88);
    this.plcGain = Number(opts.plcGain ?? process.env.AUDIO_STAB_PLC_GAIN ?? 0.55);

    this._gateOpen = false;
    this._agcUp = 1;
    this._agcDown = 1;
    this._envUp = 0;
    this._envDown = 0;

    this._win = {
      ulFrames: 0,
      ulSilent: 0,
      dlFrames: 0,
      dlSilent: 0,
      clipIn: 0,
      clipOut: 0,
      plcRepeats: 0,
      dropouts: 0
    };
  }

  _countClipIn(pcm) {
    let n = 0;
    for (let i = 0; i < pcm.length; i++) {
      if (isNearClipSample(pcm[i])) n++;
    }
    return n;
  }

  _applyAgc(pcm, envKey, gainKey, clipMetric) {
    const rms = rmsPcm16(pcm);
    this[envKey] = this[envKey] * 0.96 + rms * 0.04;
    let g = this.targetRms / (this[envKey] + 180);
    g = clamp(g, this.agcMin, this.agcMax);
    this[gainKey] = this[gainKey] * this.agcSmooth + g * (1 - this.agcSmooth);
    for (let i = 0; i < pcm.length; i++) {
      let s = Math.round(pcm[i] * this[gainKey]);
      if (s > 32767) {
        s = 32767;
        this._win[clipMetric]++;
      } else if (s < -32768) {
        s = -32768;
        this._win[clipMetric]++;
      }
      pcm[i] = s;
    }
    return rms;
  }

  /** @param {Int16Array} pcm 16 kHz frame */
  processUplink(pcm) {
    if (!this.enabled || !pcm || !pcm.length) return { gated: false, rms: 0 };

    this._win.ulFrames++;
    this._win.clipIn += this._countClipIn(pcm);

    const rmsIn = rmsPcm16(pcm);
    const closeThr = this.gateOpenRms * this.gateCloseRatio;
    if (this._gateOpen) {
      if (rmsIn < closeThr) this._gateOpen = false;
    } else if (rmsIn >= this.gateOpenRms) {
      this._gateOpen = true;
    }

    if (!this._gateOpen) {
      pcm.fill(0);
      this._win.ulSilent++;
      return { gated: true, rms: 0 };
    }

    const rms = this._applyAgc(pcm, '_envUp', '_agcUp', 'clipIn');
    return { gated: false, rms };
  }

  /** @param {Int16Array} pcm 16 kHz downlink frame before RTP */
  processDownlink(pcm) {
    if (!this.enabled || !pcm || !pcm.length) return { silent: true, rms: 0 };

    this._win.dlFrames++;
    this._win.clipOut += this._countClipIn(pcm);

    const rmsBefore = rmsPcm16(pcm);
    if (rmsBefore < this.gateOpenRms * 0.35) {
      this._win.dlSilent++;
      return { silent: true, rms: rmsBefore };
    }

    const rms = this._applyAgc(pcm, '_envDown', '_agcDown', 'clipOut');
    return { silent: false, rms };
  }

  /** Soft PLC: attenuated repeat of last voice frame (640 B slin16). */
  softRepeat640(frame640) {
    if (!frame640 || frame640.length !== RTP_FRAME_BYTES_16K) {
      return Buffer.alloc(RTP_FRAME_BYTES_16K, 0);
    }
    const g = clamp(this.plcGain, 0.2, 0.85);
    const out = Buffer.allocUnsafe(RTP_FRAME_BYTES_16K);
    for (let i = 0; i < 320; i++) {
      const s = Math.round(frame640.readInt16LE(i * 2) * g);
      out.writeInt16LE(clamp(s, -32768, 32767), i * 2);
    }
    this._win.plcRepeats++;
    return out;
  }

  noteDropout() {
    this._win.dropouts++;
  }

  getMetrics() {
    const w = this._win;
    const ulRatio = w.ulFrames > 0 ? w.ulSilent / w.ulFrames : 0;
    const dlRatio = w.dlFrames > 0 ? w.dlSilent / w.dlFrames : 0;
    return {
      ulFrames: w.ulFrames,
      ulSilenceRatio: Math.round(ulRatio * 1000) / 1000,
      dlFrames: w.dlFrames,
      dlSilenceRatio: Math.round(dlRatio * 1000) / 1000,
      clipIn: w.clipIn,
      clipOut: w.clipOut,
      plcRepeats: w.plcRepeats,
      dropouts: w.dropouts
    };
  }

  resetMetricsWindow() {
    this._win.ulFrames = 0;
    this._win.ulSilent = 0;
    this._win.dlFrames = 0;
    this._win.dlSilent = 0;
    this._win.clipIn = 0;
    this._win.clipOut = 0;
    this._win.plcRepeats = 0;
    this._win.dropouts = 0;
  }
}

function createAudioStabilizer(opts) {
  const enabled = process.env.AUDIO_STAB !== '0';
  return new AudioStabilizer({ ...opts, enabled });
}

module.exports = {
  AudioStabilizer,
  createAudioStabilizer,
  RTP_FRAME_BYTES_16K,
  rmsPcm16
};

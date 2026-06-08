'use strict';

/**
 * Deterministic OpenAI realtime audio pipe:
 * RTP slin16 16k (640B/20ms) ↔ WS pcm16 24k (960B/20ms) with bounded jitter only.
 */

const { FfmpegPcmResampler } = require('./ffmpeg-resample');

const FRAME_MS = 20;
const RTP_FRAME_BYTES_16K = 640;
const WS_FRAME_BYTES_24K = 960;

class BoundedByteQueue {
  constructor(maxBytes) {
    this.maxBytes = Math.max(1, maxBytes);
    this.buf = Buffer.alloc(0);
  }

  size() {
    return this.buf.length;
  }

  clear() {
    this.buf = Buffer.alloc(0);
  }

  push(chunk) {
    if (!chunk || !chunk.length) return;
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : Buffer.from(chunk);
    if (this.buf.length > this.maxBytes) {
      this.buf = Buffer.from(this.buf.subarray(this.buf.length - this.maxBytes));
    }
  }

  shift(n) {
    if (this.buf.length < n) return null;
    const out = Buffer.from(this.buf.subarray(0, n));
    this.buf = Buffer.from(this.buf.subarray(n));
    return out;
  }
}

class SmallJitterFrames {
  constructor(maxFrames) {
    this.maxFrames = Math.max(1, Math.min(3, maxFrames));
    this.frames = [];
    this.dropped = 0;
  }

  sizeFrames() {
    return this.frames.length;
  }

  clear() {
    this.frames = [];
  }

  pushFrame(frame640) {
    if (!frame640 || frame640.length !== RTP_FRAME_BYTES_16K) return;
    if (this.frames.length >= this.maxFrames) {
      this.frames.shift();
      this.dropped++;
    }
    this.frames.push(Buffer.from(frame640));
  }

  popFrame() {
    if (!this.frames.length) return null;
    return this.frames.shift();
  }
}

class DeterministicOpenAiPipe {
  /**
   * @param {object} opts
   * @param {(buf960: Buffer) => void} opts.onWsAppend960
   * @param {(which: string, info?: object) => void} [opts.onFatal]
   * @param {boolean} [opts.useFfmpeg]
   * @param {(payload640: Buffer) => Buffer} [opts.resample16to24Js]
   * @param {(frame960: Buffer) => Buffer} [opts.resample24to16Js]
   * @param {number} [opts.jitterMaxFrames]
   */
  constructor(opts) {
    this.onWsAppend960 = opts.onWsAppend960;
    this.onFatal = typeof opts.onFatal === 'function' ? opts.onFatal : () => {};
    this.jitter = new SmallJitterFrames(opts.jitterMaxFrames ?? 3);
    this.acc24 = new BoundedByteQueue(WS_FRAME_BYTES_24K * 3);

    this._playoutRunning = false;
    this._playTimer = null;
    this._sendFrame = null;
    this._t0 = 0;
    this._n = 0;

    this._metrics = {
      inPkts: 0,
      outPkts: 0,
      lastInAt: 0,
      lastOutAt: 0,
      windowInPkts: 0,
      windowOutPkts: 0,
      plcTicks: 0,
      dropoutTicks: 0
    };

    this._useFfmpeg = opts.useFfmpeg === true;
    this._resample16to24Js = opts.resample16to24Js;
    this._resample24to16Js = opts.resample24to16Js;

    this._ffUp = null;
    this._ffDown = null;
    this._upAccum = Buffer.alloc(0);
    this._downAccum = Buffer.alloc(0);

    this._plcMinFrames = Math.max(1, Number(opts.plcMinFrames ?? process.env.AUDIO_STAB_PLC_MIN_FRAMES ?? 2));
    this._lastVoice640 = null;
    this._voiceTailTicks = 0;
    this._plcGain = Number(opts.plcGain ?? process.env.AUDIO_STAB_PLC_GAIN ?? 0.55);
    /** @type {null | ((buf640: Buffer) => Buffer)} */
    this._softRepeat640 = typeof opts.softRepeat640 === 'function' ? opts.softRepeat640 : null;
    this._metrics.plcTicks = 0;
    this._metrics.dropoutTicks = 0;

    if (this._useFfmpeg) this._initFfmpeg();
  }

  _initFfmpeg() {
    this._destroyFfmpeg();
    this._upAccum = Buffer.alloc(0);
    this._downAccum = Buffer.alloc(0);
    this._ffUp = new FfmpegPcmResampler(
      16000,
      24000,
      (d) => {
        this._upAccum = Buffer.concat([this._upAccum, d]);
        while (this._upAccum.length >= WS_FRAME_BYTES_24K) {
          const chunk = this._upAccum.subarray(0, WS_FRAME_BYTES_24K);
          this._upAccum = Buffer.from(this._upAccum.subarray(WS_FRAME_BYTES_24K));
          this.onWsAppend960(Buffer.from(chunk));
        }
      },
      { onFatal: (info) => this._onFfmpegFatal('up', info) }
    );
    this._ffDown = new FfmpegPcmResampler(
      24000,
      16000,
      (d) => {
        this._downAccum = Buffer.concat([this._downAccum, d]);
        while (this._downAccum.length >= RTP_FRAME_BYTES_16K) {
          const chunk = this._downAccum.subarray(0, RTP_FRAME_BYTES_16K);
          this._downAccum = Buffer.from(this._downAccum.subarray(RTP_FRAME_BYTES_16K));
          this.jitter.pushFrame(chunk);
        }
      },
      { onFatal: (info) => this._onFfmpegFatal('down', info) }
    );
  }

  _onFfmpegFatal(which, info) {
    this._useFfmpeg = false;
    this._destroyFfmpeg();
    this.onFatal(which, info);
  }

  _destroyFfmpeg() {
    if (this._ffUp) {
      try {
        this._ffUp.destroy();
      } catch (_) {}
      this._ffUp = null;
    }
    if (this._ffDown) {
      try {
        this._ffDown.destroy();
      } catch (_) {}
      this._ffDown = null;
    }
    this._upAccum = Buffer.alloc(0);
    this._downAccum = Buffer.alloc(0);
  }

  /** @param {Buffer} payload640 slin16 20ms @ 16kHz */
  pushRtpSlin16(payload640) {
    if (!payload640 || payload640.length !== RTP_FRAME_BYTES_16K) return;
    this._metrics.inPkts++;
    this._metrics.windowInPkts++;
    this._metrics.lastInAt = performance.now();

    if (this._ffUp) {
      this._ffUp.write(payload640);
      return;
    }
    if (this._resample16to24Js) {
      const out960 = this._resample16to24Js(payload640);
      if (out960 && out960.length === WS_FRAME_BYTES_24K) this.onWsAppend960(out960);
    }
  }

  /** @param {Buffer} pcm24Chunk arbitrary WS delta */
  pushWsDelta(pcm24Chunk) {
    if (!pcm24Chunk || !pcm24Chunk.length) return;
    this.acc24.push(pcm24Chunk);
    for (;;) {
      const frame960 = this.acc24.shift(WS_FRAME_BYTES_24K);
      if (!frame960) break;
      if (this._ffDown) {
        this._ffDown.write(frame960);
      } else if (this._resample24to16Js) {
        const out640 = this._resample24to16Js(frame960);
        if (out640 && out640.length === RTP_FRAME_BYTES_16K) this.jitter.pushFrame(out640);
      }
    }
  }

  startPlayout(sendFrame640) {
    if (this._playoutRunning) return;
    this._sendFrame = sendFrame640;
    this._playoutRunning = true;
    this._t0 = performance.now();
    this._n = 0;
    this._schedulePlayoutTick();
  }

  _softRepeatLocal(frame640) {
    if (this._softRepeat640) return this._softRepeat640(frame640);
    const g = Math.max(0.2, Math.min(0.85, this._plcGain));
    const out = Buffer.allocUnsafe(RTP_FRAME_BYTES_16K);
    for (let i = 0; i < 320; i++) {
      let s = Math.round(frame640.readInt16LE(i * 2) * g);
      if (s > 32767) s = 32767;
      if (s < -32768) s = -32768;
      out.writeInt16LE(s, i * 2);
    }
    return out;
  }

  _expectMoreDownlink() {
    return this.acc24.size() > 0 || this._downAccum.length > 0;
  }

  _schedulePlayoutTick() {
    if (!this._playoutRunning) return;
    const jbBefore = this.jitter.sizeFrames();
    const frame = this.jitter.popFrame();
    let payload;
    let wasSilence = false;
    let wasPlc = false;

    if (frame) {
      this._lastVoice640 = Buffer.from(frame);
      this._voiceTailTicks = 0;
      payload = frame;
    } else if (
      jbBefore < this._plcMinFrames &&
      this._lastVoice640 &&
      (this._expectMoreDownlink() || this._voiceTailTicks < 30)
    ) {
      payload = this._softRepeatLocal(this._lastVoice640);
      wasPlc = true;
      this._voiceTailTicks++;
      this._metrics.plcTicks++;
    } else {
      payload = Buffer.alloc(RTP_FRAME_BYTES_16K, 0);
      wasSilence = true;
      if (jbBefore < this._plcMinFrames && this._lastVoice640 && this._expectMoreDownlink()) {
        this._metrics.dropoutTicks++;
      }
      this._voiceTailTicks = 0;
    }

    if (this._sendFrame) this._sendFrame(payload, wasSilence, wasPlc);
    this._metrics.outPkts++;
    this._metrics.windowOutPkts++;
    if (!wasSilence) this._metrics.lastOutAt = performance.now();

    this._n++;
    const nextTarget = this._t0 + this._n * FRAME_MS;
    const delay = Math.max(0, nextTarget - performance.now());
    this._playTimer = setTimeout(() => this._schedulePlayoutTick(), delay);
  }

  stopPlayout() {
    this._playoutRunning = false;
    if (this._playTimer) {
      clearTimeout(this._playTimer);
      this._playTimer = null;
    }
  }

  clearJitter() {
    this.jitter.clear();
    this.acc24.clear();
    this._downAccum = Buffer.alloc(0);
    this._lastVoice640 = null;
    this._voiceTailTicks = 0;
  }

  getMetrics() {
    const m = this._metrics;
    const latencyMsEst =
      m.lastInAt && m.lastOutAt ? Math.max(0, Math.round(m.lastOutAt - m.lastInAt)) : null;
    return {
      inPkts: m.windowInPkts,
      outPkts: m.windowOutPkts,
      jbFrames: this.jitter.sizeFrames(),
      acc24Bytes: this.acc24.size(),
      downAccumBytes: this._downAccum.length,
      latencyMsEst,
      jitterDropped: this.jitter.dropped,
      plcTicks: this._metrics.plcTicks,
      dropoutTicks: this._metrics.dropoutTicks
    };
  }

  resetMetricsWindow() {
    this._metrics.windowInPkts = 0;
    this._metrics.windowOutPkts = 0;
    this._metrics.plcTicks = 0;
    this._metrics.dropoutTicks = 0;
  }

  destroy() {
    this.stopPlayout();
    this._destroyFfmpeg();
    this.clearJitter();
  }
}

module.exports = {
  DeterministicOpenAiPipe,
  RTP_FRAME_BYTES_16K,
  WS_FRAME_BYTES_24K
};

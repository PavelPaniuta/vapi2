'use strict';

/**
 * RTP (PCM16 / slin16) → denoise (optional) → STT (Deepgram live или OpenAI Whisper) →
 * LLM + TTS (OpenAI) → RTP обратно на адрес Asterisk UnicastRTP.
 *
 * Не заменяет ai-server (Realtime): отдельный порт и контекст в dialplan для поэтапного внедрения.
 */

require('dotenv').config({ path: require('path').join(__dirname, '..', '.env') });

const dgram = require('dgram');
const OpenAI = require('openai');
const { toFile } = require('openai');
const { parseRtp, buildRtpPacket } = require('./lib/rtp');
const { UtteranceAssembler } = require('./lib/utterance');
const { createDenoiseEngine } = require('./lib/denoise');
const { createOpenAiPipeline } = require('./lib/openai-pipeline');
const { createDeepgramLive } = require('./lib/deepgram-live');
const { pcm16ToWav } = require('./lib/wav');

const SAMPLE_RATE = Number(process.env.PIPELINE_SAMPLE_RATE || 16000);
const FRAME_MS = 20;
const FRAME_SAMPLES = (SAMPLE_RATE * FRAME_MS) / 1000;
const FRAME_BYTES = FRAME_SAMPLES * 2;
const UDP_PORT = Number(process.env.PIPELINE_RTP_PORT || 4000);

const SILENCE_MS = Number(process.env.PIPELINE_UTTERANCE_SILENCE_MS || 450);
const MAX_UTTER_MS = Number(process.env.PIPELINE_UTTERANCE_MAX_MS || 12000);
const RMS_TH = Number(process.env.PIPELINE_UTTERANCE_RMS || 280);

function log(...a) {
  console.log(new Date().toISOString(), ...a);
}

if (!process.env.OPENAI_API_KEY) {
  console.error('OPENAI_API_KEY is required');
  process.exit(1);
}

const openaiPipeline = createOpenAiPipeline();
const whisperClient = process.env.DEEPGRAM_API_KEY ? null : new OpenAI({ apiKey: process.env.OPENAI_API_KEY });

class CallSession {
  constructor(rinfo, payloadType, socket) {
    this.socket = socket;
    this.remote = { address: rinfo.address, port: rinfo.port };
    this.rxPt = payloadType;
    this.txPt = payloadType;
    this.peerSsrc = null;
    this.rtpSeq = Math.floor(Math.random() * 0xffff);
    this.rtpTs = Math.floor(Math.random() * 0xffffffff);
    this.rtpSsrc = Math.floor(Math.random() * 0xffffffff) >>> 0;
    this.denoise = createDenoiseEngine();
    this.assembler = new UtteranceAssembler({
      frameBytes: FRAME_BYTES,
      silenceMs: SILENCE_MS,
      maxMs: MAX_UTTER_MS,
      rmsThreshold: RMS_TH
    });
    this.deepgram = null;
    this.lastFinalText = '';
    this.llmBusy = false;
    this.sttBusy = false;
    this.playout = Buffer.alloc(0);
    this.rtTimer = null;
    /** Первый полезный RTP payload от Asterisk (подтверждение медиапути). */
    this._loggedFirstAudio = false;

    if (process.env.DEEPGRAM_API_KEY) {
      this.deepgram = createDeepgramLive((text, isFinal) => {
        if (isFinal && text.trim()) {
          this.lastFinalText = text.trim();
          void this.onUserFinalText(this.lastFinalText);
        }
      });
    }
  }

  async onUserFinalText(text) {
    if (this.llmBusy || !text) return;
    this.llmBusy = true;
    try {
      log('[pipeline] user:', text.slice(0, 200));
      const { replyText, pcm } = await openaiPipeline.generateReplyPcm16k(text);
      log('[pipeline] assistant:', replyText.slice(0, 200), 'pcmBytes=', pcm.length);
      if (pcm.length) {
        this.playout = Buffer.concat([this.playout, pcm]);
        this.ensurePlayoutTimer();
      }
    } catch (e) {
      log('[pipeline] error', e.message);
    } finally {
      this.llmBusy = false;
    }
  }

  async onUtterancePcm(pcm) {
    if (this.sttBusy || this.llmBusy || this.deepgram || !whisperClient) return;
    this.sttBusy = true;
    let text = '';
    try {
      const wav = pcm16ToWav(pcm, SAMPLE_RATE);
      const file = await toFile(wav, 'utt.wav');
      const tr = await whisperClient.audio.transcriptions.create({
        file,
        model: process.env.PIPELINE_WHISPER_MODEL || 'whisper-1',
        language: process.env.PIPELINE_STT_LANG || 'ru'
      });
      text = ((tr && tr.text) || '').trim();
    } catch (e) {
      log('[pipeline] whisper', e.message);
    } finally {
      this.sttBusy = false;
    }
    if (text) await this.onUserFinalText(text);
  }

  ensurePlayoutTimer() {
    if (this.rtTimer) return;
    const tick = () => {
      if (!this.playout.length) {
        clearInterval(this.rtTimer);
        this.rtTimer = null;
        return;
      }
      const take = Math.min(FRAME_BYTES, this.playout.length);
      const frame = this.playout.subarray(0, take);
      this.playout = Buffer.from(this.playout.subarray(take));
      let payload = frame;
      if (payload.length < FRAME_BYTES) {
        const pad = Buffer.alloc(FRAME_BYTES - payload.length);
        payload = Buffer.concat([payload, pad]);
      }
      const pkt = buildRtpPacket(payload, this.rtpSeq, this.rtpTs, this.rtpSsrc, this.txPt);
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + FRAME_SAMPLES) >>> 0;
      try {
        this.socket.send(pkt, this.remote.port, this.remote.address);
      } catch (_) {}
    };
    this.rtTimer = setInterval(tick, FRAME_MS);
  }

  async handleRtpPayload(payload) {
    if (!this._loggedFirstAudio && payload && payload.length > 0) {
      this._loggedFirstAudio = true;
      log(
        '[pipeline] first RTP audio from Asterisk',
        payload.length,
        'B payload PT',
        this.rxPt,
        'peer',
        this.remote.address + ':' + this.remote.port
      );
    }
    let pcm = Buffer.from(payload);
    if (this.denoise && this.denoise.name !== 'none') {
      pcm = await this.denoise.process(pcm);
    }
    if (this.deepgram) {
      this.deepgram.send(pcm);
      return;
    }
    const utt = this.assembler.push(pcm);
    if (utt && utt.length >= FRAME_BYTES) {
      void this.onUtterancePcm(utt);
    }
  }
}

const sessions = new Map();

function sessionKey(rinfo) {
  return `${rinfo.address}:${rinfo.port}`;
}

function main() {
  const sock = dgram.createSocket('udp4');

  sock.on('message', async (msg, rinfo) => {
    const rtp = parseRtp(msg);
    if (!rtp || rtp.payload.length === 0) return;
    const key = sessionKey(rinfo);
    let sess = sessions.get(key);
    if (!sess) {
      sess = new CallSession(rinfo, rtp.pt, sock);
      sessions.set(key, sess);
      log('[rtp] new session', key, 'pt=', rtp.pt);
    }
    if (sess.peerSsrc == null) sess.peerSsrc = rtp.ssrc;

    await sess.handleRtpPayload(rtp.payload);
  });

  sock.on('listening', () => {
    const a = sock.address();
    log('[pipeline] UDP', a.address, a.port, 'sr=', SAMPLE_RATE, 'frame=', FRAME_BYTES, 'B');
    log('[pipeline] STT:', process.env.DEEPGRAM_API_KEY ? 'Deepgram live' : 'OpenAI Whisper (batch)');
    log('[pipeline] denoise:', (process.env.DENOISE_ENGINE || 'none').toLowerCase());
  });

  sock.bind({ address: '0.0.0.0', port: UDP_PORT, reuseAddr: true });
}

main();

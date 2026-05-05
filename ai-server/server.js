/**
 * Asterisk ARI + RTP (slin16 / PCM16 mono 16 kHz) ↔ OpenAI Realtime (PCM16 24 kHz по WebSocket) или Vapi WebSocket
 * (μ-law 8 kHz только на проводе к Vapi; RTP к Asterisk — slin16 16 kHz).
 * OpenAI документирует pcm16 на WS как 24 kHz: один ресэмплинг 16↔24 (ffmpeg+soxr или JS), без μ-law и без 8 kHz.
 *
 * Режим MEDIA_ENGINE=voice_pipeline: только ARI mixing bridge + externalMedia (slin16) на сервис
 * voice-pipeline:PORT — RTP и STT/LLM/TTS на стороне voice-pipeline, без локального RTP в ai-server.
 */

require('dotenv').config();

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const dgram = require('dgram');
const { promisify } = require('util');
const { execFileSync } = require('child_process');

const WebSocket = require('ws');
const ariClient = require('ari-client');
const { FfmpegPcmResampler, probeFfmpeg } = require('./lib/ffmpeg-resample');
const { rtpSeqGapLoss } = require('./lib/rtp-seq');
const { createSimpleNoiseSuppressorState, simpleNoiseSuppressFrame } = require('./lib/simple-ns');

const STASIS_APP = 'voice-ai';

function isIPv4Literal(s) {
  return /^(\d{1,3}\.){3}\d{1,3}$/.test(String(s || '').trim());
}

/** Должен совпадать с ipv4_address ai-server в docker-compose (voip-net). */
const DEFAULT_AI_RTP_EXTERNAL_IPV4 = '172.28.0.10';
/** Должен совпадать с ipv4_address voice-pipeline в docker-compose. */
const DEFAULT_PIPELINE_RTP_EXTERNAL_IPV4 = '172.28.0.11';

/** Жёстко заданный ARI UnicastRTP target (без hostname); UDP bind на тот же порт. */
const ARI_REALTIME_MEDIA_IP = '172.28.0.10';
const ARI_REALTIME_MEDIA_UDP_PORT = Math.max(
  1,
  Math.min(65535, Number(process.env.AI_RTP_UDP_PORT || 12000))
);

function resolveRtpWireIPv4(envKey, defaultIp, logPrefix) {
  const raw = String(process.env[envKey] || '').trim();
  if (isIPv4Literal(raw)) return raw;
  if (raw) {
    log(logPrefix, 'WARN', envKey, '=', JSON.stringify(raw), 'is not IPv4 — using default', defaultIp);
  }
  return defaultIp;
}

/**
 * ARI external_host для realtime: только 172.28.0.10:AI_RTP_UDP_PORT (hostname не используется).
 */
function realtimeAriExternalMediaHost() {
  const legacyHost = String(process.env.AI_RTP_HOST || '').trim();
  return {
    wireHost: ARI_REALTIME_MEDIA_IP,
    externalHost: `${ARI_REALTIME_MEDIA_IP}:${ARI_REALTIME_MEDIA_UDP_PORT}`,
    legacyHostTag: legacyHost || '(unset)'
  };
}

function asteriskRtpExternalHostForPipeline() {
  const wire = resolveRtpWireIPv4(
    'PIPELINE_RTP_EXTERNAL_IPV4',
    DEFAULT_PIPELINE_RTP_EXTERNAL_IPV4,
    '[pipeline]'
  );
  const port = Number(process.env.PIPELINE_RTP_PORT || 4000);
  if (!Number.isFinite(port) || port < 1 || port > 65535) {
    throw new Error('[pipeline]: PIPELINE_RTP_PORT must be 1..65535');
  }
  return { wireHost: wire, externalHost: `${wire}:${port}` };
}

function isVoicePipelineMediaEngine() {
  return (process.env.MEDIA_ENGINE || '').trim().toLowerCase() === 'voice_pipeline';
}

/** Outbound web-initiated calls: token -> row (instructions, greeting, language, callMode, voiceProvider, vapiAssistantId, expires) */
const pendingOutbound = new Map();
setInterval(() => {
  const now = Date.now();
  for (const [k, v] of pendingOutbound) {
    if (v.expires < now) pendingOutbound.delete(k);
  }
}, 60000);

const RTP_PT_PCMU = 0; /* legacy μ-law PT; RTP к Asterisk теперь slin16 (динамический PT) */
const SAMPLE_RATE_TELE = 8000; /* DSP/μ-law кадры для провода Vapi WS */
/** PCM16 mono на ARI externalMedia (slin16) — 20 ms кадр. */
const SAMPLE_RATE_RTP_SLIN = 16000;
const SAMPLE_RATE_OPENAI_WS = 24000; /* pcm16 на Realtime WebSocket по спецификации OpenAI */
const FRAME_SAMPLES = 160; /* 20 ms @ 8 kHz — размер μ-law кадра Vapi */
/** 20 ms PCM16 @ 24 kHz → WebSocket append */
const OPENAI_WS_FRAME_BYTES = (SAMPLE_RATE_OPENAI_WS / 1000) * 20 * 2;
/** Минимум для input_audio_buffer.commit (API: ≥100 ms @ 24 kHz). */
const OPENAI_MIN_COMMIT_BYTES = 5 * OPENAI_WS_FRAME_BYTES;

const RTP_BIND_MIN = Number(process.env.RTP_PORT_MIN || process.env.RTP_PORT || 12000);
const RTP_BIND_MAX = Number(process.env.RTP_PORT_MAX || 12100);
const PREBUFFER_MAX = Number(process.env.PREBUFFER_MAX_BYTES || 480000); /* ~10 s ring buffer @24k pcm16 */

const LOG_DEBUG = process.env.LOG_DEBUG === '1';

function humanizeVoiceEnabled() {
  return (process.env.HUMANIZE_VOICE || '').trim() === '1';
}

function preSpeechDelayMs() {
  return Math.max(0, Math.min(500, Number(process.env.PRE_SPEECH_DELAY_MS || 150)));
}

function humanizeMicroPauseMinFrames() {
  const ms = Number(process.env.HUMANIZE_PAUSE_MIN_MS || 1500);
  return Math.max(50, Math.min(250, Math.round(ms / 20)));
}

function humanizeMicroPauseMaxFrames() {
  const ms = Number(process.env.HUMANIZE_PAUSE_MAX_MS || 3000);
  return Math.max(humanizeMicroPauseMinFrames(), Math.min(300, Math.round(ms / 20)));
}

function humanizeMicroPauseLenTicks() {
  const lo = Math.max(2, Math.round((Number(process.env.HUMANIZE_PAUSE_LEN_MIN_MS || 80) / 20) || 4));
  const hi = Math.max(lo, Math.round((Number(process.env.HUMANIZE_PAUSE_LEN_MAX_MS || 150) / 20) || 8));
  return lo + Math.floor(Math.random() * (hi - lo + 1));
}

function mergeHumanizeFillerInstructions(existing) {
  if (!humanizeVoiceEnabled()) return existing;
  if (Math.random() >= 0.3) return existing;
  const fillers = ['Да, смотрите...', 'Секунду...', 'Хорошо...', 'Так...', 'Слушайте...'];
  const pick = fillers[Math.floor(Math.random() * fillers.length)];
  const hint =
    'Перед основным ответом естественно вставь короткую живую связку (1–3 слова, без паузы после неё): «' +
    pick +
    '» — затем продолжай по смыслу роли.';
  return existing ? `${existing}\n\n${hint}` : hint;
}

const DIALOG_INTERRUPT_HINT =
  'Пользователь перебил тебя, пока ты говорил. Сначала очень коротко отреагируй по-человечески (например: «Ага, понял, секунду…»), затем ответь на то, что он сказал, и продолжи диалог по своей роли.';

function maxResponseSentencesEnv() {
  return Math.max(1, Math.min(6, Number(process.env.MAX_RESPONSE_SENTENCES || 2)));
}

/** Короткие подтверждения («да», «угу»): не разворачивать длинный ответ. */
function shortAckInstructionForTranscript(text) {
  const raw = (text || '').trim();
  if (!raw) return null;
  const maxLen = Math.max(4, Math.min(48, Number(process.env.ACK_SHORT_REPLY_MAX_CHARS || 22)));
  if (raw.length > maxLen) return null;
  const lower = raw.toLowerCase().replace(/[.!?…,;:]+$/g, '').trim();
  const compact = lower.replace(/\s+/g, ' ');
  const ackSet = new Set(
    (process.env.ACK_SHORT_WORDS ||
      'да,угу,ага,ок,okay,yes,yeah,ну,ладно,хорошо,понятно,ясно,верно,точно,именно,конечно,спасибо,благодарю,принято,alright,sure')
      .split(',')
      .map((s) => s.trim().toLowerCase())
      .filter(Boolean)
  );
  if (!ackSet.has(compact)) return null;
  return 'Реплика пользователя — ультра-короткое подтверждение. Ответь ОЧЕНЬ кратко (одно короткое предложение), например «Хорошо, тогда двигаемся дальше…», и сразу следующий конкретный шаг по ROLE без лекций и без повторения вопроса, на который он уже ответил.';
}

/**
 * Подсказки к конкретному response.create: перебивание, короткое «да/угу», лимит предложений, extra от вызывающего.
 */
/** Режим голоса звонка: CRM `callMode` или env CALL_MODE (по умолчанию openai). */
function normalizeCallMode(raw) {
  const s = String(raw != null ? raw : process.env.CALL_MODE || 'openai')
    .trim()
    .toLowerCase();
  if (s === 'vapi' || s === 'auto' || s === 'openai') return s;
  return 'openai';
}

function mergeDialogueTurnInstructions(openSess, extra) {
  const parts = [];
  if (openSess.wasInterrupted) {
    openSess.wasInterrupted = false;
    parts.push(DIALOG_INTERRUPT_HINT);
  }
  const ack = shortAckInstructionForTranscript(openSess.lastUserTranscript);
  if (ack) parts.push(ack);
  const maxS = maxResponseSentencesEnv();
  parts.push(
    `Объём этой реплики: не больше ${maxS} коротких предложений, без перегрузки деталями, если пользователь явно не просил длинно или подробности.`
  );
  if (extra) parts.push(extra);
  return parts.length ? parts.join('\n\n') : undefined;
}

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

function debug(...args) {
  if (LOG_DEBUG) console.log(new Date().toISOString(), '[debug]', ...args);
}

/**
 * Полный audio debug checklist: `AUDIO_DEBUG=1` в .env.
 * Теги: [AUDIO-ARI] [AUDIO-IN] [AI-WS-IN] [AI-WS-OUT] [RTP-OUT]
 * Нельзя хранить секреты в логах; только счётчики/PT/ids.
 */
function audioDebugEnabled() {
  return String(process.env.AUDIO_DEBUG || '').trim() === '1';
}

function audioDbg(...args) {
  if (!audioDebugEnabled()) return;
  log(...args);
}

/** auto | ffmpeg | js — pcm качество: ffmpeg+soxr или линейный JS fallback */
const AUDIO_RESAMPLE_ENGINE = (process.env.AUDIO_RESAMPLE_ENGINE || 'auto').toLowerCase();
function computeUseFfmpegResample() {
  if (AUDIO_RESAMPLE_ENGINE === 'js') return false;
  if (AUDIO_RESAMPLE_ENGINE === 'ffmpeg') return probeFfmpeg();
  return probeFfmpeg();
}
const USE_FFMPEG_RESAMPLE = computeUseFfmpegResample();
log(
  '[audio] AUDIO_RESAMPLE_ENGINE=' +
    AUDIO_RESAMPLE_ENGINE +
    ' → ' +
    (USE_FFMPEG_RESAMPLE ? 'ffmpeg (soxr)' : 'js linear/average')
);
if (AUDIO_RESAMPLE_ENGINE === 'ffmpeg' && !USE_FFMPEG_RESAMPLE) {
  log('[audio] WARN ffmpeg binary missing — set FFMPEG_PATH or install ffmpeg');
}

/* ---------------------------- G.711 μ-law ---------------------------- */

const BIAS = 0x84;
const CLIP = 32635;

function pcm16FromMuLaw(uVal) {
  uVal = ~uVal & 0xff;
  const sign = uVal & 0x80;
  const exponent = (uVal >> 4) & 0x07;
  const mantissa = uVal & 0x0f;
  let sample = ((mantissa << 4) + 0x08) << (exponent ? exponent + 3 : 4);
  sample -= BIAS;
  return sign ? -sample : sample;
}

function muLawFromPcm16(sample) {
  const sign = sample < 0 ? 0x80 : 0;
  if (sample < 0) sample = -sample;
  if (sample > CLIP) sample = CLIP;
  sample += BIAS;
  let exponent = 7;
  for (let expMask = 0x4000; (sample & expMask) === 0 && exponent > 0; exponent--) expMask >>= 1;
  const mantissa = exponent === 0 ? (sample >> 4) & 0x0f : (sample >> (exponent + 3)) & 0x0f;
  let muLaw = ~(sign | (exponent << 4) | mantissa);
  return muLaw & 0xff;
}

function pcm16ChunkFromMuLaw(muBuf) {
  const out = new Int16Array(muBuf.length);
  for (let i = 0; i < muBuf.length; i++) out[i] = pcm16FromMuLaw(muBuf[i]);
  return out;
}

function muLawFromPcm16Chunk(pcm) {
  const buf = Buffer.alloc(pcm.length);
  for (let i = 0; i < pcm.length; i++) buf[i] = muLawFromPcm16(pcm[i]);
  return buf;
}

/** μ-law 160 B (20 ms @ 8 kHz) → PCM16LE 640 B (20 ms @ 16 kHz) для RTP slin16 к Asterisk. */
function mulaw160ToSlin16Rtp640(mu160) {
  const pcm8 = pcm16ChunkFromMuLaw(mu160);
  const pcm16 = upsample8kTo16k(pcm8);
  return int16ToBufferLE(pcm16);
}

/* --------------------------- Resampling ---------------------------- */

function upsample8kTo24k(pcm8k) {
  const out = new Int16Array(pcm8k.length * 3);
  for (let i = 0; i < out.length; i++) {
    const pos = i / 3;
    const i0 = Math.floor(pos);
    const i1 = Math.min(i0 + 1, pcm8k.length - 1);
    const frac = pos - i0;
    out[i] = Math.round(pcm8k[i0] * (1 - frac) + pcm8k[i1] * frac);
  }
  return out;
}

function downsample24kTo8k(pcm24k) {
  const n = Math.floor(pcm24k.length / 3);
  const out = new Int16Array(n);
  for (let i = 0; i < n; i++) {
    const b = i * 3;
    out[i] = Math.round((pcm24k[b] + pcm24k[b + 1] + pcm24k[b + 2]) / 3);
  }
  return out;
}

/** 8 kHz → 16 kHz (линейная интерполяция), для Vapi WebSocket pcm_s16le @ 16000. */
function upsample8kTo16k(pcm8k) {
  const out = new Int16Array(pcm8k.length * 2);
  for (let i = 0; i < pcm8k.length; i++) {
    const s0 = pcm8k[i];
    const s1 = i + 1 < pcm8k.length ? pcm8k[i + 1] : s0;
    out[i * 2] = s0;
    out[i * 2 + 1] = Math.round((s0 + s1) / 2);
  }
  return out;
}

/** 16 kHz → 8 kHz (усреднение пары соседних сэмплов). */
function downsample16kTo8k(pcm16k) {
  const n = Math.floor(pcm16k.length / 2);
  const out = new Int16Array(n);
  for (let i = 0; i < n; i++) {
    out[i] = Math.round((pcm16k[i * 2] + pcm16k[i * 2 + 1]) / 2);
  }
  return out;
}

/** 16 kHz → 24 kHz (линейная интерполяция). RTP slin16 → OpenAI WS. */
function upsample16kTo24k(pcm16k) {
  const ratio = SAMPLE_RATE_OPENAI_WS / SAMPLE_RATE_RTP_SLIN; /* 1.5 */
  const outLen = Math.floor(pcm16k.length * ratio);
  const out = new Int16Array(outLen);
  for (let j = 0; j < outLen; j++) {
    const pos = j / ratio;
    const i0 = Math.floor(pos);
    const i1 = Math.min(i0 + 1, pcm16k.length - 1);
    const frac = pos - i0;
    out[j] = Math.round(pcm16k[i0] * (1 - frac) + pcm16k[i1] * frac);
  }
  return out;
}

/** 24 kHz → 16 kHz (линейная интерполяция). OpenAI WS → RTP slin16. */
function downsample24kTo16k(pcm24k) {
  const ratio = SAMPLE_RATE_OPENAI_WS / SAMPLE_RATE_RTP_SLIN; /* 1.5 */
  const outLen = Math.floor(pcm24k.length / ratio);
  const out = new Int16Array(outLen);
  for (let i = 0; i < outLen; i++) {
    const pos = i * ratio;
    const i0 = Math.floor(pos);
    const i1 = Math.min(i0 + 1, pcm24k.length - 1);
    const frac = pos - i0;
    out[i] = Math.round(pcm24k[i0] * (1 - frac) + pcm24k[i1] * frac);
  }
  return out;
}

function int16ToBufferLE(samples) {
  const buf = Buffer.alloc(samples.length * 2);
  for (let i = 0; i < samples.length; i++) buf.writeInt16LE(samples[i], i * 2);
  return buf;
}

function bufferLeToInt16(buf) {
  const n = Math.floor(buf.length / 2);
  const out = new Int16Array(n);
  for (let i = 0; i < n; i++) out[i] = buf.readInt16LE(i * 2);
  return out;
}

/* ----------------------- Telephony DSP (uplink to AI) ---------------- *
 * TELE_DSP=1: HPF ~80 Hz + медленный AGC; TELE_SIMPLE_NS=1: шумоподавление по noise floor (без RNNoise). */

function createTelephonyDspState() {
  const enabled = process.env.TELE_DSP === '1';
  const simpleNs = process.env.TELE_SIMPLE_NS === '1' ? createSimpleNoiseSuppressorState() : null;
  const fc = Number(process.env.TELE_HPF_HZ || 80);
  const sr = SAMPLE_RATE_TELE;
  const dt = 1 / sr;
  const rc = 1 / (2 * Math.PI * Math.max(20, Math.min(fc, 4000)));
  const alpha = rc / (rc + dt);
  return {
    enabled,
    simpleNs,
    alpha,
    x1: 0,
    y1: 0,
    agcGain: 1,
    env: 0,
    targetRms: Number(process.env.TELE_AGC_TARGET_RMS || 3500)
  };
}

/** @param {ReturnType<typeof createTelephonyDspState>} state */
function telephonyDspProcessFrame(state, pcm /* Int16Array */) {
  if (pcm.length === 0) return pcm;
  if (state.enabled) {
    const a = state.alpha;
    let x1 = state.x1;
    let y1 = state.y1;
    for (let i = 0; i < pcm.length; i++) {
      const x = pcm[i];
      const y = Math.round(a * (y1 + x - x1));
      x1 = x;
      y1 = y;
      pcm[i] = y;
    }
    state.x1 = x1;
    state.y1 = y1;
  }
  if (state.simpleNs) simpleNoiseSuppressFrame(state.simpleNs, pcm);
  if (state.enabled) {
    let sumSq = 0;
    for (let i = 0; i < pcm.length; i++) sumSq += pcm[i] * pcm[i];
    const rms = Math.sqrt(sumSq / pcm.length);
    state.env = state.env * 0.97 + rms * 0.03;
    let g = state.targetRms / (state.env + 200);
    if (g < 0.35) g = 0.35;
    if (g > 3.5) g = 3.5;
    state.agcGain = state.agcGain * 0.85 + g * 0.15;
    for (let i = 0; i < pcm.length; i++) {
      let s = Math.round(pcm[i] * state.agcGain);
      if (s > 32767) s = 32767;
      if (s < -32768) s = -32768;
      pcm[i] = s;
    }
  }
  return pcm;
}

/** Патч ассистента Vapi: перебивание по VAD на стороне пайплайна (документация stopSpeakingPlan). */
function buildVapiStopSpeakingPlanPatch() {
  if (process.env.VAPI_STOP_SPEAKING_PLAN === '0') return {};
  return {
    stopSpeakingPlan: {
      numWords: Number(process.env.VAPI_STOP_NUM_WORDS ?? 0),
      voiceSeconds: Number(process.env.VAPI_STOP_VOICE_SECONDS ?? 0.2),
      backoffSeconds: Number(process.env.VAPI_STOP_BACKOFF_SECONDS ?? 1)
    }
  };
}

/** Сборка кадров G.711 160 B из произвольных WS-чанков (ограничение роста буфера). */
class MuLawIngressAssembler {
  constructor(maxFrames) {
    this.buf = Buffer.alloc(0);
    this.maxBytes = Math.max(FRAME_SAMPLES, maxFrames * FRAME_SAMPLES);
  }

  /**
   * @param {Buffer} chunk
   * @param {(frame: Buffer) => void} onFrame полный кадр 160 байт
   */
  push(chunk, onFrame) {
    if (!chunk.length) return;
    this.buf = this.buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buf, chunk]);
    if (this.buf.length > this.maxBytes) {
      const over = this.buf.length - this.maxBytes;
      const align = over % FRAME_SAMPLES;
      const cut = over - align;
      this.buf = Buffer.from(this.buf.subarray(cut));
      debug('[vapi] mulaw ingress dropped', cut, 'bytes (cap', this.maxBytes, ')');
    }
    while (this.buf.length >= FRAME_SAMPLES) {
      const frame = Buffer.from(this.buf.subarray(0, FRAME_SAMPLES));
      this.buf = Buffer.from(this.buf.subarray(FRAME_SAMPLES));
      onFrame(frame);
    }
  }

  /** Хвост при закрытии: дополнить до 160 B тишиной μ-law. */
  flushTail(onFrame) {
    if (this.buf.length <= 0) return;
    const pad = Buffer.alloc(FRAME_SAMPLES - this.buf.length, 0xff);
    const tail = Buffer.concat([this.buf, pad]);
    this.buf = Buffer.alloc(0);
    onFrame(tail);
  }

  reset() {
    this.buf = Buffer.alloc(0);
  }
}

/* ------------------------------ RTP ------------------------------- */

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

function buildRtpPacket(muPayload, seq, ts, ssrc) {
  const header = Buffer.alloc(12);
  header[0] = 0x80;
  header[1] = RTP_PT_PCMU;
  header.writeUInt16BE(seq & 0xffff, 2);
  header.writeUInt32BE(ts >>> 0, 4);
  header.writeUInt32BE(ssrc >>> 0, 8);
  return Buffer.concat([header, muPayload]);
}

function buildRtpPacketWithPt(payload, seq, ts, ssrc, payloadType) {
  const header = Buffer.alloc(12);
  header[0] = 0x80;
  header[1] = payloadType & 0x7f;
  header.writeUInt16BE(seq & 0xffff, 2);
  header.writeUInt32BE(ts >>> 0, 4);
  header.writeUInt32BE(ssrc >>> 0, 8);
  return Buffer.concat([header, payload]);
}

const ARI_EXTERNAL_MEDIA_FORMAT = (process.env.ARI_EXTERNAL_MEDIA_FORMAT || 'slin16').toLowerCase();
const ARI_EXTERNAL_MEDIA_IS_ULAW = ARI_EXTERNAL_MEDIA_FORMAT === 'ulaw' || ARI_EXTERNAL_MEDIA_FORMAT === 'pcmu';

/** 20 ms frame sizes for ARI externalMedia RTP. */
const ARI_RTP_FRAME_BYTES = ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : 640;
const ARI_RTP_TS_STEP = ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : 320;

/**
 * UnicastRTP (ARI externalMedia) нередко не начинает слать RTP на external_host,
 * пока не «увидит» первый пакет на UNICASTRTP_LOCAL_* (см. community.asterisk.org).
 * Прогреваем ногу slin16 тишиной с ai-server — после этого обычно пошёл поток на voice-pipeline.
 */
async function primeVoicePipelineUnicastRtpLeg(localAddress, localPort) {
  if (!localAddress || !Number.isFinite(localPort)) return;
  const burstMs = Math.max(100, Math.min(3000, Number(process.env.VOICE_PIPELINE_RTP_PRIME_MS || 600)));
  const pt = Number(process.env.VOICE_PIPELINE_RTP_PRIME_PT || 118);
  const frames = Math.ceil(burstMs / 20);
  const sock = dgram.createSocket('udp4');
  const ssrc = Math.floor(Math.random() * 0xffffffff) >>> 0;
  let seq = Math.floor(Math.random() * 0xffff);
  let ts = 0;
  const silence = Buffer.alloc(ARI_RTP_FRAME_BYTES, ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0);
  let sent = 0;
  try {
    for (let i = 0; i < frames; i++) {
      const pkt = buildRtpPacketWithPt(silence, seq, ts, ssrc, pt);
      await new Promise((resolve, reject) => {
        sock.send(pkt, localPort, localAddress, (err) => (err ? reject(err) : resolve()));
      });
      sent++;
      seq = (seq + 1) & 0xffff;
      ts = (ts + ARI_RTP_TS_STEP) >>> 0;
      await new Promise((r) => setTimeout(r, 20));
    }
    log('[pipeline] RTP prime:', sent, '×20ms', ARI_EXTERNAL_MEDIA_FORMAT, 'silence PT', pt, '→', localAddress + ':' + localPort);
  } catch (e) {
    log('[pipeline] RTP prime failed:', e.message);
  } finally {
    try {
      sock.close();
    } catch (_) {}
  }
}

/* ----------------------- Language profiles ----------------------- */

/** Поддерживаемые языки разговора. Любой язык можно добавить — UI подтянет автоматически.
 *  Поля:
 *    code   — ISO 639-1 для OpenAI transcription;
 *    name   — отображаемое название в UI;
 *    native — название языка на самом себе (для инструкции модели);
 *    hint   — короткий контекст для модели транскрипции, чтобы не «срываться» в чужой язык;
 *    defaultGreeting — стандартное приветствие, если поле в форме оставили пустым. */
const SUPPORTED_LANGUAGES = [
  {
    code: 'ru',
    name: 'Русский',
    native: 'русском',
    hint: 'Это телефонный разговор на русском языке. Если речь неразборчива — верни пустую строку, не угадывай.',
    defaultGreeting: 'Здравствуйте! Это голосовой ассистент. Чем могу помочь?'
  },
  {
    code: 'uk',
    name: 'Українська',
    native: 'українською',
    hint: 'Це телефонна розмова українською мовою. Якщо мовлення нерозбірливе — поверни порожній рядок, не вгадуй.',
    defaultGreeting: 'Доброго дня! Це голосовий асистент. Чим можу допомогти?'
  },
  {
    code: 'en',
    name: 'English',
    native: 'English',
    hint: 'This is a phone conversation in English. If speech is unclear or just noise — return empty string, do not guess.',
    defaultGreeting: 'Hello! This is your AI assistant. How can I help you today?'
  },
  {
    code: 'pl',
    name: 'Polski',
    native: 'po polsku',
    hint: 'To rozmowa telefoniczna po polsku. Jeśli mowa jest niezrozumiała — zwróć pusty ciąg, nie zgaduj.',
    defaultGreeting: 'Dzień dobry! To asystent głosowy. W czym mogę pomóc?'
  },
  {
    code: 'de',
    name: 'Deutsch',
    native: 'auf Deutsch',
    hint: 'Dies ist ein Telefongespräch auf Deutsch. Bei unklarer Sprache — gib einen leeren String zurück, rate nicht.',
    defaultGreeting: 'Guten Tag! Hier spricht der KI-Assistent. Wie kann ich Ihnen helfen?'
  },
  {
    code: 'es',
    name: 'Español',
    native: 'en español',
    hint: 'Esta es una conversación telefónica en español. Si el habla es incomprensible — devuelve una cadena vacía, no adivines.',
    defaultGreeting: '¡Hola! Soy un asistente de voz. ¿En qué puedo ayudarle?'
  }
];

const LANG_BY_CODE = new Map(SUPPORTED_LANGUAGES.map((l) => [l.code, l]));

function getLangProfile(code) {
  return LANG_BY_CODE.get((code || 'ru').toLowerCase()) || LANG_BY_CODE.get('ru');
}

function transcribeHintForLang(code) {
  return getLangProfile(code).hint;
}

/** Язык транскрипции Deepgram в Vapi (assistantOverrides.transcriber.language). */
function deepgramLanguageForCall(iso) {
  const c = (iso || 'ru').toLowerCase();
  if (LANG_BY_CODE.has(c)) return c;
  return 'multi';
}

/**
 * Общий системный промпт для OpenAI Realtime и Vapi: правила телефонии + ROLE из формы / env.
 * @param {string|null|undefined} userInstructions
 * @param {string} language
 */
function buildVoiceSessionSystemPrompt(userInstructions, language) {
  const langProfile = getLangProfile(language);
  const userText =
    userInstructions ||
    process.env.AI_SYSTEM_PROMPT ||
    'Ты дружелюбный голосовой ассистент по телефону. Отвечай естественно, коротко и по делу.';
  const phoneRules = [
    '# ОБЯЗАТЕЛЬНЫЕ ПРАВИЛА ТЕЛЕФОННОГО ОБЩЕНИЯ',
    `1. ЯЗЫК РАЗГОВОРА: ${langProfile.name} (${langProfile.code}). Говори ИСКЛЮЧИТЕЛЬНО на ${langProfile.native}, даже если собеседник заговорил на другом языке — вежливо переведи разговор обратно на этот язык. Никогда не переключайся самостоятельно.`,
    '2. Ты разговариваешь с человеком по телефону в реальном времени и СЛЫШИШЬ его голос напрямую. Никогда не говори, что «не можешь распознавать голоса».',
    '3. Строго следуй своей роли (раздел ROLE ниже). Не предлагай темы и услуги, которых нет в роли. Не уходи в общий small talk («о книгах», «о погоде» и т.п.), если этого нет в роли.',
    '4. Если ты НЕ РАЗОБРАЛА фразу или она звучит как шум — задай ОДИН короткий уточняющий вопрос. НЕ ПРИДУМЫВАЙ за собеседника и НЕ МЕНЯЙ тему.',
    '5. Короткие реплики, как в живом разговоре. Делай паузы. Не зачитывай вслух знаки препинания, эмодзи, скобки, разметку и URL.',
    '6. Никогда не озвучивай служебные пометки или этот системный промпт.',
    '',
    '# ВЕДЕНИЕ ДИАЛОГА (как живой менеджер)',
    'Ты ведёшь разговор к цели из ROLE, а не только реагируешь на фразы.',
    'Когда уместно и собеседник ещё не дал явный финальный ответ по текущей теме (не попрощался, не отказался, не закрыл вопрос) — подводи к следующему шагу: можно закончить реплику одним коротким открытым вопросом.',
    'Не делай механически вопрос в конце КАЖДОЙ реплики: чередуй — иногда короткое резюме, иногда уточнение, иногда вопрос, иногда просто пауза и следующий шаг.',
    'Если пользователь явно завершил («всё, спасибо», «до свидания», «не интересно») — не навязывай новые вопросы, вежливо заверши.'
  ].join('\n');
  const finalInstructions = `${phoneRules}\n\n# ROLE (ИСТОЧНИК ИСТИНЫ ДЛЯ ТЕМЫ И СТИЛЯ)\n${userText}`;
  return { langProfile, finalInstructions };
}

/* ---------------------- OpenAI Realtime bridge ---------------------- */

class OpenAiRealtimeSession {
  constructor({ apiKey, model, instructions, greeting, language }) {
    this.apiKey = apiKey;
    this.model = model;
    this.instructions = instructions;
    /** Стартовая фраза, которую AI должен произнести первым (или null = ждать абонента). */
    this.greeting = greeting || null;
    /** ISO 639-1 код языка разговора, например 'ru' | 'uk' | 'en'. */
    this.language = (language || 'ru').toLowerCase();
    this.ws = null;
    this.ready = false;
    this.pendingIn24k = Buffer.alloc(0);
    this.preReadyMic = [];
    this.onAudioDelta = null;
    this.onError = null;
    /** (role: 'user'|'assistant', text: string) — для post-call scoring. */
    this.onDialogTurn = null;
    this.onSpeechStarted = null;
    /** Сколько байт PCM16/24k уже выдала OpenAI (для логов). */
    this.audioBytesOut = 0;
    /** Активен ли сейчас response (мы что-то сказали, ответ не закрыт). Для barge-in/cancel. */
    this.responseInProgress = false;
    /** ID активного response — нужен для корректного response.cancel без ошибок. */
    this.activeResponseId = null;
    /**
     * AI «говорит» в линию = генерация активна. На время речи AI входящий микрофонный
     * трафик НЕ шлём в OpenAI: телефонная линия даёт echo, и модель «слышит сама себя»,
     * что приводит к нерелевантным ответам и постоянным «Извините, я вас не понимаю».
     * Стандартный подход для телефонной телефонии (half-duplex).
     */
    this.aiSpeaking = false;
    /** Если true — полный дуплекс: микрофон в OpenAI всегда; при речи абонента — cancel + сброс очереди TTS. Выкл.: AI_ALLOW_BARGE_IN=0. */
    this.allowBargeIn = process.env.AI_ALLOW_BARGE_IN !== '0';
    /** Колбэк: VAD сказал «началась речь». Сетится из VoiceAiCallSession. */
    this.onSpeechStopped = null;
    /** Байт pcm16 @24k, реально отправленных в input_audio_buffer.append с последнего clear. */
    this.inputAudioBytesSinceClear = 0;
    /**
     * После commit ждём `input_audio_buffer.committed`, и только потом шлём response.create.
     * Иначе гонка: response.created → наш input_audio_buffer.clear опустошает буфер до
     * обработки commit на сервере → input_audio_buffer_commit_empty и ответ без речи абонента.
     */
    this._pendingResponseCreate = null;
    /**
     * true с момента отправки commit по реплике абонента до response.create → response.created.
     * Иначе VAD даёт второй speech_stopped (эхо/хвост) → второй commit на пустой буфер → commit_empty
     * и модель отвечает уже «не на тот» контекст.
     */
    this._awaitingResponseCreatedAfterUserCommit = false;
    /** true после нашего response.create до response.done / cancelled / failed (анти-дубль). */
    this.isGenerating = false;
    /** Для [latency] speech_start → первый output_audio.delta. */
    this._latencySpeechStartMs = null;
    /** Пользователь перебил во время речи AI → подсказка в следующем response.create. */
    this.wasInterrupted = false;
    /** Последняя транскрипция реплики пользователя (для коротких «да/угу»). */
    this.lastUserTranscript = '';
    /** Таймер «тишина после ответа AI» → короткий follow-up в линию. */
    this._followupSilenceTimer = null;
    /** Маркер источника response.create: не планировать цепочку follow-up после silence_followup. */
    this._responseCreateKind = null;
    /** Таймаут: после response.create нет первого аудио-чанка (OPENAI_TIMEOUT_MS). */
    this._openAiResponseAudioTimer = null;
    /** Подряд «плохих» error-событий WS (без commit_empty). */
    this._openAiConsecutiveErrors = 0;
    /** (ms) speech_start → первый output_audio.delta — для метрик / fallback. */
    this.onFirstAudioLatencyMs = null;
    /** (n, msg) — n подряд ошибок WS. */
    this.onConsecutiveOpenAiErrors = null;
    /** Нет первого аудио после response.create за OPENAI_TIMEOUT_MS. */
    this.onOpenAiResponseAudioTimeout = null;
    /** AUDIO_DEBUG: байт pcm24 в input_audio_buffer.append за окно 2s (uplink к модели). */
    this._audioDbgAppendWindow = 0;
    /** AUDIO_DEBUG: счётчик output_audio.delta чанков. */
    this._audioDbgDeltaN = 0;
  }

  _openAiMarkHealthyTurn() {
    this._openAiConsecutiveErrors = 0;
  }

  _clearOpenAiResponseAudioTimer() {
    if (this._openAiResponseAudioTimer) {
      try {
        clearTimeout(this._openAiResponseAudioTimer);
      } catch (_) {}
      this._openAiResponseAudioTimer = null;
    }
  }

  _armOpenAiResponseAudioTimer() {
    this._clearOpenAiResponseAudioTimer();
    const ms = Number(process.env.OPENAI_TIMEOUT_MS || 2000);
    if (!Number.isFinite(ms) || ms <= 0) return;
    const bounded = Math.max(500, Math.min(15000, ms));
    this._openAiResponseAudioTimer = setTimeout(() => {
      this._openAiResponseAudioTimer = null;
      if (typeof this.onOpenAiResponseAudioTimeout === 'function') {
        try {
          this.onOpenAiResponseAudioTimeout();
        } catch (e) {
          debug('onOpenAiResponseAudioTimeout err', e.message);
        }
      }
    }, bounded);
  }

  _clearFollowUpSilenceTimer() {
    if (this._followupSilenceTimer) {
      try {
        clearTimeout(this._followupSilenceTimer);
      } catch (_) {}
      this._followupSilenceTimer = null;
    }
  }

  _scheduleFollowUpSilenceCheck() {
    this._clearFollowUpSilenceTimer();
    const ms = Number(process.env.FOLLOWUP_SILENCE_MS || 2500);
    if (!Number.isFinite(ms) || ms <= 0) return;
    const bounded = Math.max(800, Math.min(8000, ms));
    this._followupSilenceTimer = setTimeout(() => {
      this._followupSilenceTimer = null;
      this._trySendSilenceFollowUp();
    }, bounded);
  }

  _trySendSilenceFollowUp() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN || !this.ready) return;
    if (this.isGenerating || this.responseInProgress) return;
    if (this._pendingResponseCreate != null || this._awaitingResponseCreatedAfterUserCommit) return;
    const maxS = maxResponseSentencesEnv();
    const hint =
      'Небольшая пауза после твоей прошлой фразы: абонент молчит. Очень коротко (одно предложение) проверь, на линии ли он («Вы меня слышите?», «Вы ещё на линии?») или предложи подсказать подробнее по контексту ROLE. Не повторяй дословно предыдущий ответ.';
    try {
      this._responseCreateKind = 'silence_followup';
      const payload = {
        type: 'response.create',
        response: {
          modalities: ['audio', 'text'],
          instructions: `${hint}\n\nОбъём: не больше ${maxS} коротких предложений.`
        }
      };
      this.isGenerating = true;
      this.ws.send(JSON.stringify(payload));
      this._armOpenAiResponseAudioTimer();
      log('[openai] response.create (silence follow-up after pause)');
      audioDbg('[AI-WS-OUT] response.create sent (silence follow-up)');
    } catch (e) {
      this._responseCreateKind = null;
      this.isGenerating = false;
      debug('follow-up response.create failed', e.message);
    }
  }

  /** Явно просим модель сгенерировать ответ. Используется когда мы сами решили, что
   *  абонент сказал что-то осмысленное (filter по RMS). */
  requestResponse(extraInstructions) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    if (this.isGenerating) {
      log('[openai] skip requestResponse: isGenerating (ждём завершения ответа или cancel)');
      return;
    }
    /* При barge-in speech_stopped часто приходит до response.cancelled/done — иначе commit
     * никогда не уходит и модель «слышит» только приветствие. */
    if (this.responseInProgress && !this.allowBargeIn) return;
    if (this._awaitingResponseCreatedAfterUserCommit) {
      log('[openai] skip requestResponse: awaiting response.created after user commit');
      return;
    }
    if (this._pendingResponseCreate != null) {
      log('[openai] skip requestResponse: commit already in flight');
      return;
    }
    if (this.inputAudioBytesSinceClear < OPENAI_MIN_COMMIT_BYTES) {
      log(
        '[openai] skip commit: only',
        this.inputAudioBytesSinceClear,
        'bytes since clear (need',
        OPENAI_MIN_COMMIT_BYTES,
        ') — commit_empty'
      );
      return;
    }
    this._pendingResponseCreate = { extraInstructions: extraInstructions || null };
    this._awaitingResponseCreatedAfterUserCommit = true;
    try {
      this.ws.send(JSON.stringify({ type: 'input_audio_buffer.commit' }));
      audioDbg('[AI-WS-OUT] input_audio_buffer.commit sent bytesSinceClear=', this.inputAudioBytesSinceClear);
    } catch (e) {
      this._pendingResponseCreate = null;
      this._awaitingResponseCreatedAfterUserCommit = false;
      debug('commit send failed', e.message);
    }
  }

  connect() {
    const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(this.model)}`;
    this.ws = new WebSocket(url, {
      headers: {
        Authorization: `Bearer ${this.apiKey}`,
        'OpenAI-Beta': 'realtime=v1'
      }
    });

    this.ws.on('message', (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch {
        return;
      }

      if (msg.type === 'error') {
        const code = msg.error && msg.error.code;
        if (code === 'input_audio_buffer_commit_empty') {
          log('[openai] commit rejected (buffer empty on server) — cancel pending response.create');
          this._pendingResponseCreate = null;
          this._awaitingResponseCreatedAfterUserCommit = false;
        } else {
          this._openAiConsecutiveErrors++;
          log('[openai] error event:', JSON.stringify(msg));
          if (typeof this.onConsecutiveOpenAiErrors === 'function') {
            try {
              this.onConsecutiveOpenAiErrors(this._openAiConsecutiveErrors, msg);
            } catch (e) {
              debug('onConsecutiveOpenAiErrors err', e.message);
            }
          }
        }
        if (this.onError) this.onError(msg);
        return;
      }

      if (msg.type === 'session.created') {
        this.sendSessionUpdate();
        return;
      }

      if (msg.type === 'session.updated') {
        this.ready = true;
        this._openAiMarkHealthyTurn();
        log('[openai] session updated — streaming enabled');
        for (const chunk of this.preReadyMic) this.feedPcm16Audio(chunk);
        this.preReadyMic.length = 0;
        /* Первый ответ в линию всегда (Vapi сам шлёт firstMessage; здесь при пустом greeting
         * раньше не было response.create — при create_response=false линия молчала до речи абонента). */
        this.requestInitialGreeting();
        return;
      }

      const audioTypes = ['response.output_audio.delta', 'response.audio.delta'];
      if (audioTypes.includes(msg.type)) {
        const b64 = msg.delta || msg.audio;
        if (b64 && this.onAudioDelta) {
          this._clearOpenAiResponseAudioTimer();
          if (this._latencySpeechStartMs != null) {
            const latencyMs = Date.now() - this._latencySpeechStartMs;
            log('[latency] speech_start → response_start =', latencyMs, 'ms');
            if (typeof this.onFirstAudioLatencyMs === 'function') {
              try {
                this.onFirstAudioLatencyMs(latencyMs);
              } catch (e) {
                debug('onFirstAudioLatencyMs err', e.message);
              }
            }
            this._latencySpeechStartMs = null;
          }
          this._openAiMarkHealthyTurn();
          const pcmBuf = Buffer.from(b64, 'base64');
          this.audioBytesOut += pcmBuf.length;
          if (audioDebugEnabled()) {
            this._audioDbgDeltaN++;
            if (this._audioDbgDeltaN === 1 || this._audioDbgDeltaN % 100 === 0) {
              audioDbg(
                '[AI-WS-IN] audio.delta n=',
                this._audioDbgDeltaN,
                'type=',
                msg.type,
                'pcm24_bytes=',
                pcmBuf.length
              );
            }
          }
          this.onAudioDelta(pcmBuf);
          if (this.audioBytesOut <= pcmBuf.length) {
            log('[openai] first audio delta received (' + pcmBuf.length + ' bytes)');
          }
        }
        return;
      }

      if (msg.type === 'response.created') {
        this._awaitingResponseCreatedAfterUserCommit = false;
        this.responseInProgress = true;
        this.activeResponseId = (msg.response && msg.response.id) || null;
        this.aiSpeaking = true;
        if (audioDebugEnabled()) {
          audioDbg('[AI-WS-IN] response.created id=', this.activeResponseId, 'modalities=', msg.response && msg.response.modalities);
        }
        this._openAiMarkHealthyTurn();
        /* Слегка чистим входной буфер от того, что прилетело пока модель готовилась
         * к ответу (в т.ч. эхо приветствия в телефонной линии). */
        try {
          this.ws.send(JSON.stringify({ type: 'input_audio_buffer.clear' }));
        } catch (_) {}
        this.inputAudioBytesSinceClear = 0;
        debug('[openai] response.created id=' + this.activeResponseId);
        return;
      }
      if (msg.type === 'response.done') {
        const st = msg.response && msg.response.status;
        log('[openai] response.done status=' + (st || '?') + ' bytes=', this.audioBytesOut);
        this._clearOpenAiResponseAudioTimer();
        this.isGenerating = false;
        this.responseInProgress = false;
        this.activeResponseId = null;
        this.aiSpeaking = false;
        this._awaitingResponseCreatedAfterUserCommit = false;
        const kind = this._responseCreateKind;
        this._responseCreateKind = null;
        if (kind !== 'silence_followup') {
          this._scheduleFollowUpSilenceCheck();
        }
        return;
      }
      /* Отмена (сервер / echo-VAD): иначе responseInProgress остаётся true и requestResponse молчит. */
      if (msg.type === 'response.cancelled' || msg.type === 'response.canceled') {
        log('[openai] response cancelled — ready for next turn');
        this._clearOpenAiResponseAudioTimer();
        this._clearFollowUpSilenceTimer();
        this.isGenerating = false;
        this.responseInProgress = false;
        this.activeResponseId = null;
        this.aiSpeaking = false;
        this._awaitingResponseCreatedAfterUserCommit = false;
        this._responseCreateKind = null;
        return;
      }
      if (msg.type === 'response.failed') {
        log('[openai] response.failed', JSON.stringify(msg).slice(0, 500));
        this._clearOpenAiResponseAudioTimer();
        this._clearFollowUpSilenceTimer();
        this.isGenerating = false;
        this.responseInProgress = false;
        this.activeResponseId = null;
        this.aiSpeaking = false;
        this._awaitingResponseCreatedAfterUserCommit = false;
        this._responseCreateKind = null;
        return;
      }
      if (
        msg.type === 'response.audio.done' ||
        msg.type === 'response.output_audio.done'
      ) {
        /* Аудио уже всё отгенерировано — сейчас оно ещё доигрывается в RTP-буфере у нас.
         * Реальный «AI закончил говорить» определим уже на стороне VoiceAiCallSession,
         * когда выкатим всё в линию. */
        debug('[openai] response audio done');
        return;
      }
      if (msg.type === 'response.output_item.added') {
        debug('[openai] response.output_item.added');
        return;
      }
      if (msg.type === 'conversation.item.input_audio_transcription.completed') {
        this.lastUserTranscript = String(msg.transcript || '').trim();
        log('[openai] user said:', this.lastUserTranscript || '(empty)');
        if (this.lastUserTranscript && typeof this.onDialogTurn === 'function') {
          try {
            this.onDialogTurn('user', this.lastUserTranscript);
          } catch (e) {
            debug('onDialogTurn user err', e.message);
          }
        }
        return;
      }
      if (
        msg.type === 'response.audio_transcript.done' ||
        msg.type === 'response.output_audio_transcript.done'
      ) {
        const aiText = String(msg.transcript || '').trim();
        log('[openai] AI said:', aiText || '(empty)');
        if (aiText && typeof this.onDialogTurn === 'function') {
          try {
            this.onDialogTurn('assistant', aiText);
          } catch (e) {
            debug('onDialogTurn assistant err', e.message);
          }
        }
        return;
      }

      if (msg.type === 'input_audio_buffer.speech_started') {
        this._latencySpeechStartMs = Date.now();
        this._clearFollowUpSilenceTimer();
        this.lastUserTranscript = '';
        log('[openai] VAD: caller speech started');
        audioDbg('[AI-WS-IN] input_audio_buffer.speech_started');
        if (this.onSpeechStarted) this.onSpeechStarted();
        return;
      }
      if (msg.type === 'input_audio_buffer.speech_stopped') {
        log('[openai] VAD: caller speech stopped');
        audioDbg('[AI-WS-IN] input_audio_buffer.speech_stopped');
        if (this.onSpeechStopped) this.onSpeechStopped();
        return;
      }
      if (msg.type === 'input_audio_buffer.committed') {
        debug('[openai] input audio committed');
        audioDbg('[AI-WS-IN] input_audio_buffer.committed');
        if (this._pendingResponseCreate) {
          const extra = this._pendingResponseCreate.extraInstructions;
          this._pendingResponseCreate = null;
          try {
            const payload = {
              type: 'response.create',
              response: { modalities: ['audio', 'text'] }
            };
            let instr = mergeDialogueTurnInstructions(this, extra);
            instr = mergeHumanizeFillerInstructions(instr);
            if (instr) payload.response.instructions = instr;
            this._responseCreateKind = 'user_turn';
            this.isGenerating = true;
            this.ws.send(JSON.stringify(payload));
            this._armOpenAiResponseAudioTimer();
            log('[openai] response.create (after successful commit)');
            audioDbg('[AI-WS-OUT] response.create sent (after user commit)');
            /* _awaitingResponseCreatedAfterUserCommit остаётся true до response.created */
          } catch (e) {
            this._clearOpenAiResponseAudioTimer();
            this.isGenerating = false;
            this._awaitingResponseCreatedAfterUserCommit = false;
            debug('response.create after commit failed', e.message);
          }
        }
        return;
      }

      debug('[openai]', msg.type);
    });

    this.ws.on('close', (code, reason) => {
      log('[openai] websocket closed', code, reason?.toString?.() || '');
      this._clearOpenAiResponseAudioTimer();
      this._clearFollowUpSilenceTimer();
      this.ready = false;
      this.isGenerating = false;
      this._pendingResponseCreate = null;
      this._awaitingResponseCreatedAfterUserCommit = false;
      this._responseCreateKind = null;
    });

    this.ws.on('error', (err) => {
      log('[openai] websocket error', err.message);
      if (this.onError) this.onError(err);
    });

    return new Promise((resolve, reject) => {
      this.ws.once('open', () => {
        log('[openai] websocket connected');
        resolve();
      });
      this.ws.once('error', reject);
    });
  }

  sendSessionUpdate() {
    /* Документация OpenAI: pcm16 на WebSocket — 24 kHz mono LE (input_audio_buffer.append).
     * RTP к Asterisk у нас 16 kHz; ресэмплинг 16↔24 только между RTP и этим сокетом.
     * Поле sample_rate в GA-схеме не описано; при ошибках session.update уберите OPENAI_SESSION_SAMPLE_RATE. */
    const session = {
      modalities: ['text', 'audio'],
      instructions: this.instructions,
      voice: process.env.OPENAI_VOICE || 'alloy',
      input_audio_format: 'pcm16',
      output_audio_format: 'pcm16',
      ...(process.env.OPENAI_SESSION_SAMPLE_RATE === '16000'
        ? { sample_rate: 16000 }
        : {}),
      /* gpt-4o-mini-transcribe заметно лучше whisper-1 на коротких/тихих фрагментах:
       * меньше «галлюцинаций» вроде «You», «Thank you». Язык транскрипции фиксируем явно. */
      input_audio_transcription: {
        model: process.env.OPENAI_TRANSCRIBE_MODEL || 'gpt-4o-mini-transcribe',
        language: this.language,
        prompt: transcribeHintForLang(this.language)
      },
      turn_detection: {
        type: 'server_vad',
        /* Телефония: RTP slin16 16 kHz; на WS в модель идёт 24 kHz (требование OpenAI для pcm16). */
        threshold: Number(process.env.VAD_THRESHOLD || 0.3),
        prefix_padding_ms: Number(process.env.VAD_PREFIX_MS || 300),
        silence_duration_ms: Number(process.env.VAD_SILENCE_MS || 700),
        /* НЕ генерируем ответ только по тишине: ранний commit по EARLY_RESPONSE_MS + RMS в RTP. */
        create_response: false,
        /* Сервер прерывает TTS при новой речи; плюс локальный cancel + сброс очереди в onSpeechStarted. */
        interrupt_response: true
      },
      /* 0.6–0.7 — заметно меньше «фантазии», модель строже держится промпта. */
      temperature: Number(process.env.OPENAI_TEMPERATURE || 0.7)
    };

    const payload = { type: 'session.update', session };
    this.ws.send(JSON.stringify(payload));
    log('[openai] session.update sent (voice=' + session.voice + ')');
  }

  /** Просим OpenAI сгенерировать первый аудио-ответ — приветствие в РОЛИ,
   *  заданной системным промптом. Greeting передаётся как ПОДСКАЗКА, а не как
   *  замена system prompt — иначе модель забывает контекст роли. */
  requestInitialGreeting() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    try {
      const payload = {
        type: 'response.create',
        response: { modalities: ['audio', 'text'] }
      };
      let instr =
        'Это самое первое сообщение в звонке. Поздоровайся в роли (раздел ROLE из системного промпта) и сразу начни разговор по своей цели. Сформулируй короткое устное приветствие.';
      if (this.greeting) {
        instr += ` Если уместно — используй такую формулировку: "${this.greeting}"`;
      }
      payload.response.instructions = instr;
      this._responseCreateKind = 'greeting';
      this.isGenerating = true;
      this.ws.send(JSON.stringify(payload));
      this._armOpenAiResponseAudioTimer();
      log('[openai] initial response requested' + (this.greeting ? ' (with greeting hint)' : ''));
      audioDbg('[AI-WS-OUT] response.create sent (initial greeting)');
    } catch (e) {
      this.isGenerating = false;
      debug('initial response send failed', e.message);
    }
  }

  feedPcm16Audio(buf24k) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    this.pendingIn24k = Buffer.concat([this.pendingIn24k, buf24k]);
    while (this.pendingIn24k.length >= OPENAI_WS_FRAME_BYTES) {
      const chunk = this.pendingIn24k.subarray(0, OPENAI_WS_FRAME_BYTES);
      this.pendingIn24k = Buffer.from(this.pendingIn24k.subarray(OPENAI_WS_FRAME_BYTES));
      const evt = {
        type: 'input_audio_buffer.append',
        audio: chunk.toString('base64')
      };
      try {
        this.ws.send(JSON.stringify(evt));
        this.inputAudioBytesSinceClear += chunk.length;
        if (audioDebugEnabled()) this._audioDbgAppendWindow += chunk.length;
      } catch (e) {
        debug('ws send append failed', e.message);
        break;
      }
    }
  }

  appendPcm16Audio(buf24k) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN || !this.ready) {
      const b = Buffer.from(buf24k);
      let sum = 0;
      for (const x of this.preReadyMic) sum += x.length;
      if (sum + b.length <= PREBUFFER_MAX) this.preReadyMic.push(b);
      return;
    }
    /* HALF-DUPLEX: пока AI говорит — не шлём микрофонный звук, иначе телефонное эхо
     * возвращается в OpenAI и вызывает «Извините, я не понял», «You» и т.п. галлюцинации.
     * Если включён barge-in — слушаем абонента всегда (и используем response.cancel). */
    if (this.aiSpeaking && !this.allowBargeIn) return;
    this.feedPcm16Audio(buf24k);
  }

  cancelResponse() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    this._pendingResponseCreate = null;
    this._awaitingResponseCreatedAfterUserCommit = false;
    if (!this.responseInProgress && !this.activeResponseId) return;
    try {
      const payload = { type: 'response.cancel' };
      if (this.activeResponseId) payload.response_id = this.activeResponseId;
      this.ws.send(JSON.stringify(payload));
    } catch (_) {}
    if (process.env.OPENAI_CLEAR_INPUT_ON_SPEECH_START === '1') {
      try {
        this.ws.send(JSON.stringify({ type: 'input_audio_buffer.clear' }));
      } catch (_) {}
      this.inputAudioBytesSinceClear = 0;
    }
  }

  close() {
    this._clearOpenAiResponseAudioTimer();
    this._clearFollowUpSilenceTimer();
    this.isGenerating = false;
    try {
      if (this.ws) this.ws.close();
    } catch (_) {}
  }
}

/* ---------------------- Vapi WebSocket (μ-law 8 kHz) ----------------------
 * Документация: https://docs.vapi.ai/calls/websocket-transport
 * Телефония остаётся на Asterisk; сюда только сырой μ-law RTP payload. */

const VAPI_API_BASE = (process.env.VAPI_API_BASE || 'https://api.vapi.ai').replace(/\/$/, '');

/** Транскрайбер для звонка: язык из формы (ru и т.д.). */
function buildVapiTranscriberForLanguage(iso) {
  const code = (iso || 'ru').toLowerCase();
  const prov = (process.env.VAPI_TRANSCRIBER_PROVIDER || 'deepgram').toLowerCase();
  if (prov === 'openai') {
    return {
      provider: 'openai',
      model: process.env.VAPI_TRANSCRIBER_MODEL || 'gpt-4o-mini-transcribe',
      language: code
    };
  }
  return {
    provider: 'deepgram',
    model: process.env.VAPI_TRANSCRIBER_MODEL || 'nova-2',
    language: deepgramLanguageForCall(code)
  };
}

/* Поля из GET /assistant, которые нельзя передавать в POST /call { assistant }. */
const VAPI_ASSISTANT_STRIP_FROM_CALL = new Set([
  'id',
  'orgId',
  'createdAt',
  'updatedAt',
  /** Иначе Vapi: HTTP 400 "assistant.property isServerUrlSecretSet should not exist" */
  'isServerUrlSecretSet',
  /** WebSocket-транспорт: в теле запроса нельзя смешивать с телефонией (док. Vapi). Плюс свой transport задаём корнем POST /call. */
  'transport',
  'phoneNumber',
  'phoneNumberId'
]);

function stripVapiAssistantForCreateCall(src) {
  if (!src || typeof src !== 'object') return {};
  const base = { ...src };
  for (const k of VAPI_ASSISTANT_STRIP_FROM_CALL) delete base[k];
  return base;
}

/** G.711 μ-law: кадр «почти тишина» (0xFF — нулевой PCM), не считаем это «AI ещё говорит» для half-duplex. */
function vapiMuLawChunkMostlySilence(muBuf, silentByteRatio = 0.97) {
  if (!muBuf || muBuf.length < 4) return true;
  let silent = 0;
  for (let i = 0; i < muBuf.length; i++) {
    if (muBuf[i] === 0xff) silent++;
  }
  return silent / muBuf.length >= silentByteRatio;
}

/**
 * Тело POST /call для WebSocket-транспорта: либо { assistant, transport } (шаблон из GET /assistant + патч),
 * либо { assistantId, assistantOverrides, transport }.
 */
async function buildVapiWebsocketCreatePayload(
  privateKey,
  assistantId,
  instructions,
  greeting,
  language,
  prebuilt
) {
  const { langProfile, finalInstructions } =
    prebuilt || buildVoiceSessionSystemPrompt(instructions, language);
  const greetingInstr = (
    greeting ||
    process.env.AI_GREETING ||
    langProfile.defaultGreeting ||
    ''
  ).trim();
  /* Провод к Vapi: по умолчанию mulaw@8k — 1:1 с RTP Asterisk, без ресэмплинга (иначе был «шум/ветер» и неразборчивый TTS).
   * VAPI_WS_FORMAT=pcm16 — pcm_s16le@16k (ресэмплинг). VAPI_WS_FORMAT=pcm8 — pcm_s16le@8k без ресэмплинга (если API примет). */
  const wsFmt = (process.env.VAPI_WS_FORMAT || 'mulaw').toLowerCase();
  let transport;
  if (wsFmt === 'pcm16' || wsFmt === 'pcm_16k') {
    transport = {
      provider: 'vapi.websocket',
      audioFormat: { format: 'pcm_s16le', container: 'raw', sampleRate: 16000 }
    };
    log('[vapi] wire audio: pcm_s16le @ 16 kHz (ресэмплинг 8↔16 kHz)');
  } else if (wsFmt === 'pcm8' || wsFmt === 'pcm_8k') {
    transport = {
      provider: 'vapi.websocket',
      audioFormat: { format: 'pcm_s16le', container: 'raw', sampleRate: 8000 }
    };
    log('[vapi] wire audio: pcm_s16le @ 8 kHz (без ресэмплинга, экспериментально)');
  } else {
    transport = {
      provider: 'vapi.websocket',
      audioFormat: { format: 'mulaw', container: 'raw', sampleRate: 8000 }
    };
    log('[vapi] wire audio: mulaw @ 8 kHz (по умолчанию)');
  }

  const useInline =
    assistantId &&
    process.env.VAPI_INLINE_ASSISTANT !== '0' &&
    process.env.VAPI_SKIP_ASSISTANT_FETCH !== '1';

  if (useInline) {
    try {
      const res = await fetch(`${VAPI_API_BASE}/assistant/${encodeURIComponent(assistantId)}`, {
        headers: {
          Authorization: `Bearer ${privateKey}`,
          'Content-Type': 'application/json'
        }
      });
      const data = await res.json().catch(() => ({}));
      if (res.ok && data && typeof data === 'object' && !Array.isArray(data)) {
        const base = stripVapiAssistantForCreateCall(data);

        base.model = { ...(base.model || {}) };
        base.model.messages = [{ role: 'system', content: finalInstructions }];
        const prov = process.env.VAPI_LLM_PROVIDER;
        const mod = process.env.VAPI_LLM_MODEL;
        if (prov) base.model.provider = prov;
        if (mod) base.model.model = mod;

        if (greetingInstr) {
          base.firstMessage = greetingInstr;
          base.firstMessageMode = 'assistant-speaks-first';
        }

        base.transcriber = buildVapiTranscriberForLanguage(langProfile.code);
        Object.assign(base, buildVapiStopSpeakingPlanPatch());

        log(
          '[vapi] create-call: inline assistant (GET /assistant patched) lang=' +
            langProfile.code +
            ' system (' +
            finalInstructions.length +
            ' chars), firstMessage=' +
            (greetingInstr ? greetingInstr.slice(0, 120) + (greetingInstr.length > 120 ? '…' : '') : '(none)')
        );
        return { assistant: base, transport };
      }
      log(
        '[vapi] GET /assistant failed',
        res.status,
        (data && (data.message || data.error)) || JSON.stringify(data).slice(0, 400)
      );
    } catch (e) {
      log('[vapi] GET /assistant error', e.message || e);
    }
  }

  const assistantOverrides = {
    transcriber: buildVapiTranscriberForLanguage(langProfile.code),
    model: {
      provider: process.env.VAPI_LLM_PROVIDER || 'openai',
      model: process.env.VAPI_LLM_MODEL || 'gpt-4o',
      messages: [{ role: 'system', content: finalInstructions }]
    },
    ...buildVapiStopSpeakingPlanPatch(),
    ...(greetingInstr
      ? { firstMessage: greetingInstr, firstMessageMode: 'assistant-speaks-first' }
      : {})
  };
  log(
    '[vapi] create-call: assistantId + assistantOverrides fallback lang=' +
      langProfile.code +
      ' (по умолчанию пробуем GET /assistant; отключить: VAPI_SKIP_ASSISTANT_FETCH=1 или VAPI_INLINE_ASSISTANT=0)'
  );
  return { assistantId, assistantOverrides, transport };
}

class VapiWsVoiceSession {
  constructor({ privateKey, createCallPayload, processUplinkPcm8, sessionAllowsFfmpeg, onFfmpegFatal }) {
    this.privateKey = privateKey;
    /** Полное тело POST /call (assistant | assistantId, transport, опц. assistantOverrides). */
    this.createCallPayload =
      createCallPayload && typeof createCallPayload === 'object' ? createCallPayload : null;
    this.ws = null;
    this.callId = null;
    /** mulaw | pcm8k | pcm16k — формат бинарного аудио на WebSocket (см. transport.audioFormat). */
    this.wireMode = 'mulaw';
    /** Накопитель входящих PCM байт (кратность 2 для int16). */
    this._pcmRxBuf = Buffer.alloc(0);
    /** Пока идёт воспроизведение ответа Vapi в нашу сторону (half-duplex с линией). */
    this.aiSpeaking = false;
    this.allowBargeIn = false;
    /** @type {null | ((buf: Buffer) => void)} */
    this.onOutboundMuLaw = null;
    /** @type {null | ((pcm: Int16Array) => void)} PCM 8 kHz до кодирования на WS */
    this.processUplinkPcm8 = typeof processUplinkPcm8 === 'function' ? processUplinkPcm8 : null;
    /** @type {null | (() => boolean)} разрешён ли ffmpeg для этой сессии звонка */
    this.sessionAllowsFfmpeg = typeof sessionAllowsFfmpeg === 'function' ? sessionAllowsFfmpeg : null;
    /** @type {null | ((tag: string) => void)} */
    this.onFfmpegFatal = typeof onFfmpegFatal === 'function' ? onFfmpegFatal : null;
    /** POST mute-assistant / unmute-assistant (monitor.controlUrl из ответа /call). */
    this.controlUrl = null;
    /** Распарсенные JSON-сообщения с WS (транскрипты и т.п.). */
    this.onJsonText = null;
    /** Сборка μ-law кадров 160 B из WS (ring-like cap). */
    this._mulawAsm = new MuLawIngressAssembler(Number(process.env.VAPI_INGRESS_MAX_FRAMES || 100));
    this._ffUp8to16 = null;
    this._ffDown16to8 = null;
    this._pcmUpAccum = Buffer.alloc(0);
    this._pcmDownAccum = Buffer.alloc(0);
    /** AUDIO_DEBUG: байты μ-law с Vapi → RTP за окно лога. */
    this._audioDbgVapiDownBytes = 0;
    /** AUDIO_DEBUG: байты μ-law на Vapi WS (uplink) за окно лога. */
    this._audioDbgVapiUpBytes = 0;
  }

  _destroyWireResamplers() {
    if (this._ffUp8to16) {
      try {
        this._ffUp8to16.destroy();
      } catch (_) {}
      this._ffUp8to16 = null;
    }
    if (this._ffDown16to8) {
      try {
        this._ffDown16to8.destroy();
      } catch (_) {}
      this._ffDown16to8 = null;
    }
  }

  /**
   * Входящий μ-law «как есть»: только полные кадры 160 байт (G.711 @ 8 kHz, 20 ms) в очередь проигрыша.
   * Иначе неполный хвост попадал в RTP-слой → PLC (повтор последнего кадра каждые 20 ms) → ритмичное шипение.
   * См. WebSocket transport / raw container в документации Vapi.
   */
  _feedInboundMuLawRaw(chunk) {
    if (audioDebugEnabled()) this._audioDbgVapiDownBytes += chunk.length;
    this._mulawAsm.push(chunk, (frame) => {
      if (!vapiMuLawChunkMostlySilence(frame)) this.aiSpeaking = true;
      if (this.onOutboundMuLaw) this.onOutboundMuLaw(Buffer.from(frame));
    });
  }

  /** Бинарь от Vapi: PCM16@16k → μ-law@8k кадрами по 160 байт (20 ms) для RTP. */
  _feedInboundPcm16k(chunk) {
    if (audioDebugEnabled()) this._audioDbgVapiDownBytes += chunk.length;
    this._pcmRxBuf = Buffer.concat([this._pcmRxBuf, chunk]);
    const frameBytes = 320 * 2; /* 320 сэмплов @ 16 kHz = 20 ms */
    while (this._pcmRxBuf.length >= frameBytes) {
      const frame = this._pcmRxBuf.subarray(0, frameBytes);
      this._pcmRxBuf = Buffer.from(this._pcmRxBuf.subarray(frameBytes));
      if (this._ffDown16to8) {
        this._ffDown16to8.write(Buffer.from(frame));
      } else {
        const pcm16k = bufferLeToInt16(frame);
        const pcm8k = downsample16kTo8k(pcm16k);
        const mu = muLawFromPcm16Chunk(pcm8k);
        if (this.onOutboundMuLaw) {
          if (!vapiMuLawChunkMostlySilence(mu)) this.aiSpeaking = true;
          this.onOutboundMuLaw(mu);
        }
      }
    }
  }

  /** PCM16@8k на проводе — тот же тайминг, что RTP (160 сэмплов = 320 байт), без даунсэмплинга. */
  _feedInboundPcm8k(chunk) {
    if (audioDebugEnabled()) this._audioDbgVapiDownBytes += chunk.length;
    this._pcmRxBuf = Buffer.concat([this._pcmRxBuf, chunk]);
    const frameBytes = 160 * 2;
    while (this._pcmRxBuf.length >= frameBytes) {
      const frame = this._pcmRxBuf.subarray(0, frameBytes);
      this._pcmRxBuf = Buffer.from(this._pcmRxBuf.subarray(frameBytes));
      const pcm8k = bufferLeToInt16(frame);
      const mu = muLawFromPcm16Chunk(pcm8k);
      if (this.onOutboundMuLaw) {
        if (!vapiMuLawChunkMostlySilence(mu)) this.aiSpeaking = true;
        this.onOutboundMuLaw(mu);
      }
    }
  }

  async connect() {
    if (!this.createCallPayload || typeof this.createCallPayload !== 'object') {
      throw new Error('Vapi: createCallPayload is required');
    }
    const af = this.createCallPayload.transport && this.createCallPayload.transport.audioFormat;
    const fmt = af && af.format;
    const sr = Number(af && af.sampleRate) || 8000;
    if (fmt === 'pcm_s16le' && sr === 16000) this.wireMode = 'pcm16k';
    else if (fmt === 'pcm_s16le' && sr === 8000) this.wireMode = 'pcm8k';
    else this.wireMode = 'mulaw';
    this._pcmRxBuf = Buffer.alloc(0);
    this._destroyWireResamplers();
    this._mulawAsm.reset();
    this._pcmUpAccum = Buffer.alloc(0);
    this._pcmDownAccum = Buffer.alloc(0);
    const allowFf =
      USE_FFMPEG_RESAMPLE && (!this.sessionAllowsFfmpeg || this.sessionAllowsFfmpeg());
    if (this.wireMode === 'pcm16k' && allowFf) {
      const fatalUp = () => this.onFfmpegFatal && this.onFfmpegFatal('pcm-up');
      const fatalDn = () => this.onFfmpegFatal && this.onFfmpegFatal('pcm-down');
      this._ffUp8to16 = new FfmpegPcmResampler(
        8000,
        16000,
        (d) => {
          this._pcmUpAccum = Buffer.concat([this._pcmUpAccum, d]);
          while (this._pcmUpAccum.length >= 640 && this.ws && this.ws.readyState === WebSocket.OPEN) {
            const chunk = this._pcmUpAccum.subarray(0, 640);
            this._pcmUpAccum = Buffer.from(this._pcmUpAccum.subarray(640));
            try {
              this.ws.send(chunk);
            } catch (_) {}
          }
        },
        { onFatal: fatalUp }
      );
      this._ffDown16to8 = new FfmpegPcmResampler(
        16000,
        8000,
        (d) => {
          this._pcmDownAccum = Buffer.concat([this._pcmDownAccum, d]);
          while (this._pcmDownAccum.length >= 320) {
            const chunk = this._pcmDownAccum.subarray(0, 320);
            this._pcmDownAccum = Buffer.from(this._pcmDownAccum.subarray(320));
            const pcm8k = bufferLeToInt16(chunk);
            const mu = muLawFromPcm16Chunk(pcm8k);
            if (this.onOutboundMuLaw) {
              if (!vapiMuLawChunkMostlySilence(mu)) this.aiSpeaking = true;
              this.onOutboundMuLaw(mu);
            }
          }
        },
        { onFatal: fatalDn }
      );
      log('[vapi] pcm16 wire: ffmpeg soxr (8 kHz ↔ 16 kHz)');
    }
    log('[vapi] wire mode:', this.wireMode);
    const res = await fetch(`${VAPI_API_BASE}/call`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${this.privateKey}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(this.createCallPayload)
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      const msg =
        data.message ||
        data.error ||
        (typeof data === 'string' ? data : JSON.stringify(data).slice(0, 500));
      throw new Error(`Vapi HTTP ${res.status}: ${msg || res.statusText}`);
    }
    const url = data.transport && data.transport.websocketCallUrl;
    if (!url || typeof url !== 'string') {
      throw new Error('Vapi: в ответе API нет transport.websocketCallUrl');
    }
    this.callId = data.id || null;
    this.controlUrl =
      data.monitor && typeof data.monitor.controlUrl === 'string' ? data.monitor.controlUrl : null;
    if (this.controlUrl) log('[vapi] monitor.controlUrl OK (опц. mute/unmute при перебивании)');
    log('[vapi] call', this.callId || '(no id)', 'websocket →', url.slice(0, 80) + (url.length > 80 ? '…' : ''));

    await new Promise((resolve, reject) => {
      let settled = false;
      this.ws = new WebSocket(url);
      this.ws.once('open', () => {
        if (!settled) {
          settled = true;
          log('[vapi] websocket open');
          resolve();
        }
      });
      this.ws.once('error', (err) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      });
      this.ws.on('message', (data /* , isBinary */) => {
        if (Buffer.isBuffer(data)) {
          if (!data.length) return;
          if (this.wireMode === 'pcm16k') this._feedInboundPcm16k(data);
          else if (this.wireMode === 'pcm8k') this._feedInboundPcm8k(data);
          else this._feedInboundMuLawRaw(data);
          return;
        }
        if (data instanceof ArrayBuffer) {
          const buf = Buffer.from(data);
          if (!buf.length) return;
          if (this.wireMode === 'pcm16k') this._feedInboundPcm16k(buf);
          else if (this.wireMode === 'pcm8k') this._feedInboundPcm8k(buf);
          else this._feedInboundMuLawRaw(buf);
          return;
        }
        const s = typeof data === 'string' ? data : data.toString();
        try {
          const j = JSON.parse(s);
          if (typeof this.onJsonText === 'function') {
            try {
              this.onJsonText(j);
            } catch (e) {
              debug('vapi onJsonText err', e.message);
            }
          }
          const tag =
            j.type === 'hangup' || j.type === 'end-call' || j.type === 'error'
              ? '[vapi] control (важно)'
              : '[vapi] msg';
          log(tag, JSON.stringify(j).slice(0, 800));
        } catch (_) {
          debug('[vapi] text', s.slice(0, 200));
        }
      });
      this.ws.on('close', (code, reason) => {
        log('[vapi] websocket close', code, reason?.toString?.() || '');
      });
    });
  }

  /** Live Call Control (mute-assistant / unmute-assistant). */
  postLiveControl(payload) {
    if (!this.controlUrl || typeof this.controlUrl !== 'string') return Promise.resolve();
    return fetch(this.controlUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload)
    }).catch((e) => {
      debug('[vapi] control POST failed', e.message);
    });
  }

  /** Один RTP payload μ-law (160 байт @ 8 kHz) → на WebSocket в формате, согласованном transport.audioFormat. */
  sendMuLaw(muBuf) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    if (audioDebugEnabled()) this._audioDbgVapiUpBytes += muBuf.length;
    try {
      const pcm8 = new Int16Array(pcm16ChunkFromMuLaw(muBuf));
      if (this.processUplinkPcm8) this.processUplinkPcm8(pcm8);
      if (this.wireMode === 'pcm16k') {
        if (this._ffUp8to16) {
          this._ffUp8to16.write(int16ToBufferLE(pcm8));
          return;
        }
        const pcm16 = upsample8kTo16k(pcm8);
        this.ws.send(int16ToBufferLE(pcm16));
      } else if (this.wireMode === 'pcm8k') {
        this.ws.send(int16ToBufferLE(pcm8));
      } else {
        this.ws.send(muLawFromPcm16Chunk(pcm8));
      }
    } catch (e) {
      debug('[vapi] send', e.message);
    }
  }

  close() {
    this._destroyWireResamplers();
    try {
      if (this.onOutboundMuLaw) {
        this._mulawAsm.flushTail((tail) => {
          if (!vapiMuLawChunkMostlySilence(tail)) this.aiSpeaking = true;
          this.onOutboundMuLaw(tail);
        });
      }
    } catch (_) {}
    this._mulawAsm.reset();
    try {
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: 'end-call' }));
      }
    } catch (_) {}
    try {
      if (this.ws) {
        this.ws.close();
        this.ws = null;
      }
    } catch (_) {}
    this.aiSpeaking = false;
    this._pcmRxBuf = Buffer.alloc(0);
    this._pcmUpAccum = Buffer.alloc(0);
    this._pcmDownAccum = Buffer.alloc(0);
  }
}

/* --------------------------- Call session --------------------------- */

async function bindRtpSocketInRange(minPort, maxPort, onMessage) {
  for (let port = minPort; port <= maxPort; port++) {
    let lastErr = null;
    for (const useReusePort of [true, false]) {
      const sock = dgram.createSocket('udp4');
      try {
        await new Promise((resolve, reject) => {
          const opts = { address: '0.0.0.0', port, reuseAddr: true };
          if (useReusePort) opts.reusePort = true;
          const onErr = (e) => reject(e);
          sock.once('error', onErr);
          sock.bind(opts, () => {
            sock.removeListener('error', onErr);
            resolve();
          });
        });
        sock.on('message', onMessage);
        sock.on('error', (e) => log('[rtp] socket error', e.message));
        return { sock, port, reusePort: useReusePort };
      } catch (e) {
        lastErr = e;
        try {
          sock.close();
        } catch (_) {}
      }
    }
    if (lastErr && LOG_DEBUG) debug('[rtp] bind port', port, 'failed', lastErr.message);
  }
  throw new Error(`No free UDP port in ${minPort}-${maxPort} (expand RTP_PORT_MIN/MAX or compose UDP range)`);
}

class VoiceAiCallSession {
  constructor({
    client,
    channel,
    aiRtpHost,
    recordingsDir,
    instructions,
    greeting,
    language,
    voiceProvider,
    vapiAssistantId,
    outboundWeb,
    callMode
  }) {
    this.client = client;
    this.channel = channel;
    /** Исходящий с /api/call (web). После 200 OK канал уже Up, но answer() из ARI всё равно нужен, иначе RTP в mixing+externalMedia не поедет (тишина), см. startVoicePipelineBridgeOnly. */
    this.outboundWeb = outboundWeb === true;
    /** CRM / env: openai | vapi | auto (старт с OpenAI, один fallback на Vapi). */
    this.callMode = normalizeCallMode(callMode);
    if (this.callMode === 'vapi') {
      this.voiceProvider = 'vapi';
    } else if (this.callMode === 'auto') {
      this.voiceProvider = 'openai';
    } else {
      this.voiceProvider = voiceProvider === 'vapi' ? 'vapi' : 'openai';
    }
    /** Уже на Vapi без auto — или fallback уже выполнен — не поднимать OpenAI снова. */
    this._vapiFallbackDone =
      this.callMode === 'vapi' || (this.callMode !== 'auto' && this.voiceProvider === 'vapi');
    this._fallbackSwitchInProgress = false;
    /** Последний измеренный speech_start→первый audio delta (мс), только OpenAI. */
    this.metricsOpenAiLatencyMs = null;
    this.metricsFallbackCount = 0;
    /** Post-call scoring: реплики user/assistant (OpenAI transcripts + эвристика Vapi JSON). */
    this._dialogTurns = [];
    /** Перебивания: speech_started, пока в линию шла речь AI. */
    this._bargeInCount = 0;
    /** Время создания сессии (≈ длительность звонка для метрик). */
    this._callStartedAt = Date.now();
    /** Эффективный system prompt (для post-call scoring / prompt-tuning). */
    this._scoringSystemPrompt = '';
    /** UUID ассистента Vapi (из кабинета). */
    this.vapiAssistantId = (vapiAssistantId || process.env.VAPI_ASSISTANT_ID || '').trim();
    /** @type {VapiWsVoiceSession|null} */
    this.vapiSess = null;
    /** Очередь μ-law от Vapi → RTP (8 kHz). */
    this.outMuLawQueue = Buffer.alloc(0);
    /** @type {string|null|undefined} */
    this.instructions = instructions;
    /** @type {string|null|undefined} */
    this.greeting = greeting;
    /** ISO 639-1 код языка разговора. */
    this.language = (language || process.env.AI_TRANSCRIBE_LANG || 'ru').toLowerCase();
    this.rtpPort = null;
    this.aiRtpHost = aiRtpHost;
    this.recordingsDir = recordingsDir;
    this.bridge = null;
    this.extChannel = null;
    this.rtpSocket = null;
    this.remoteRtp = null;
    this.rtpSeq = Math.floor(Math.random() * 0xffff);
    this.rtpTs = Math.floor(Math.random() * 0xffffffff);
    this.rtpSsrc = Math.floor(Math.random() * 0xffffffff);
    this.peerSsrc = null;

    this.ai = null;

    this.outPcm24Queue = Buffer.alloc(0);
    this.rtTimer = null;
    this._rtpInterval = null;

    this.callId = channel.id;

    this.recIn = null;
    this.recOut = null;

    /* Аккумулятор RMS реальной речи во время одного speech-события.
     * Используется чтобы решить: «была ли это РЕАЛЬНАЯ фраза или просто шум/щелчок?». */
    this._speechSegSqSum = 0;
    this._speechSegSamples = 0;
    /** Минимальный RMS PCM16, который мы считаем «голосом» (а не дыханием/шумом).
     *  Поднимай, если AI слишком часто «отвечает» на тишину; снижай — если игнорирует тихий голос. */
    this._minSpeechRms = Number(process.env.MIN_SPEECH_RMS || 350);
    /** Минимальная длительность речевого сегмента (мс), чтобы считать его осмысленным. */
    this._minSpeechMs = Number(process.env.MIN_SPEECH_MS || 350);
    this._speechSegStartedAt = 0;

    this._telephonyDsp = createTelephonyDspState();

    /** Адаптивный jitter buffer: границы в кадрах по 20 ms (60–120 ms типично 3–6). */
    this._vapiJitterMinFrames = Math.max(0, Math.min(15, Number(process.env.VAPI_JITTER_MIN_FRAMES || 3)));
    this._vapiJitterMaxFrames = Math.max(
      this._vapiJitterMinFrames,
      Math.min(15, Number(process.env.VAPI_JITTER_MAX_FRAMES || 6))
    );
    const envPreBuf = process.env.VAPI_PLAYOUT_PREBUFFER_FRAMES;
    const envPreNum = envPreBuf !== undefined ? Number(envPreBuf) : NaN;
    this._vapiPlayoutPrebufferFrames = Number.isFinite(envPreNum)
      ? Math.max(this._vapiJitterMinFrames, Math.min(this._vapiJitterMaxFrames, envPreNum))
      : Math.round((this._vapiJitterMinFrames + this._vapiJitterMaxFrames) / 2);
    this._vapiLastArrivalMs = 0;
    this._vapiJitterEwma = 0;
    this._vapiJitterSamples = 0;
    /** Верхний предел очереди TTS → RTP (мс); старые кадры выкидываются. */
    this._vapiMaxPlayoutQueueMs = Number(process.env.VAPI_MAX_PLAYOUT_QUEUE_MS || 200);

    this._rtpLastSeq = null;
    this._rtpLossWindow = 0;
    this._rtpJitterEwma = 0;
    this._rtpLastArrMs = 0;

    this._vapiBargeSpeechFrames = 0;
    this._vapiBargeRms = Number(process.env.VAPI_BARGE_RMS || 550);

    this.rtTimerActive = false;
    this._rtpNextDeadline = 0;
    /** OpenAI: RTP 16 kHz → WS 24 kHz (ffmpeg+soxr или JS). */
    this._ff16to24 = null;
    this._openaiUpAccum = Buffer.alloc(0);
    /** OpenAI: WS 24 kHz → RTP 16 kHz slin16. */
    this._ff24to16 = null;
    this._openaiPcm16RtpAcc = Buffer.alloc(0);
    /** Payload type slin16 с первого входящего RTP (исходящий RTP использует тот же PT). */
    this._rtpSlinRxPt = null;
    this._rtpSlinTxPt = Number(process.env.EXTERNAL_MEDIA_RTP_PT || 118) & 0x7f;

    this._vapiPlayoutPrimed = false;
    /** Неполный хвост μ-law: сколько тиков ждём ещё байт вместо дополнения тишиной. */
    this._vapiPartialWaitTicks = 0;
    /** Последний отправленный в линию RTP payload μ-law (для короткого PLC при ожидании хвоста). */
    this._vapiLastRtpMu = null;
    /** Half-duplex: true пока в линию реально идёт TTS из очереди Vapi (не по входящему WS — иначе микрофон вечно «молчит»). */
    this._vapiLineBusy = false;
    /** Подряд тиков flush только с «пустой» линией (μ-law тишина), без данных из очереди Vapi. */
    this._vapiPlaybackSilenceTicks = 0;

    /** После ffmpeg onFatal — только JS resampling до конца звонка. */
    this._sessionFfmpegDisabled = false;
    /** Отправляли mute-assistant при barge-in → при idle снять unmute-assistant. */
    this._vapiMutedAssistantViaControl = false;
    /** Уже отправили commit/response по текущему сегменту до speech_stopped (EARLY_RESPONSE_MS). */
    this._earlyResponseSent = false;

    /** HUMANIZE_VOICE: pre-speech RTP delay (deadline ms), микро-паузы, skip/dup. */
    this._humanizePrespeechUntilMs = null;
    this._humanizePrespeechFiredThisResponse = false;
    this._humanizeMicroPauseTicksLeft = 0;
    this._humanizeVoiceFramesSent = 0;
    this._humanizeNextPauseAfterFrames = 0;
    this._humanizeRepeatPending = false;
    this._humanizeLastSlinFrame = null;
    /** AUDIO_DEBUG: счётчик UDP RTP пакетов к Asterisk (обёртка send). */
    this._dbgRtpOutPkts = 0;
    this._dbgRtpOutBytes = 0;
    /** [externalMedia-RTP] одноразовые предупреждения по PT / размеру кадра. */
    this._rtpLoggedBadLen = false;
    this._rtpRejectPtLog = false;
    /** Подряд 2s-окна без входящего RTP (для rx=0). */
    this._rtpZeroRxWindows = 0;
    /** Время после SIP+UnicastRTP в bridge (для лага первого RTP IN). */
    this._bridgeFormationCompleteAt = null;
    /** Фактический external_host в ARI (литерал IPv4:port), для логов rx=0. */
    this.ariExternalHostAdvertised = null;
    this._rtpLoggedFirstUdpOut = false;
    /** Был ли принят хотя бы один валидный inbound RTP (slin16) с Asterisk. */
    this._rtpRxEver = false;
    /** После bridge: предупреждение «нет RTP 2s» один раз до первого пакета. */
    this._rtpWarn2sLogged = false;
    /** Полное пересоздание externalMedia+RTP (один раз за звонок при стойком rx=0). */
    this._rtpFailsafeDone = false;
    this._rtpFailsafeInProgress = false;
    /** @type {number|null} время последнего принятого good slin16 (для диагностики). */
    this._rtpLastValidRxAt = null;
    /** Сессия в destroy — не запускать failsafe. */
    this._sessionDestroyed = false;
    /** Последний источник принятого slin16 RTP (ip:port). */
    this._rtpInLastSource = null;
    this._rtpLoggedGotFrom = false;
  }

  _humanizeReset() {
    this._humanizePrespeechUntilMs = null;
    this._humanizePrespeechFiredThisResponse = false;
    this._humanizeMicroPauseTicksLeft = 0;
    this._humanizeVoiceFramesSent = 0;
    this._humanizeNextPauseAfterFrames = 0;
    this._humanizeRepeatPending = false;
    this._humanizeLastSlinFrame = null;
  }

  _humanizeScheduleNextMicroPauseGap() {
    const lo = humanizeMicroPauseMinFrames();
    const hi = humanizeMicroPauseMaxFrames();
    this._humanizeNextPauseAfterFrames =
      this._humanizeVoiceFramesSent + lo + Math.floor(Math.random() * (hi - lo + 1));
  }

  /** Один RTP-тик тишины (20 ms) — таймстемпы +20 ms, как при речи. */
  _sendSlinSilenceRtpTick(txPt) {
    const silence = Buffer.alloc(ARI_RTP_FRAME_BYTES, ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0);
    const pkt = buildRtpPacketWithPt(silence, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt & 0x7f);
    this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
    this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
    try {
      this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
    } catch (e) {
      debug('rtp silence send err', e.message);
    }
  }

  /**
   * Перед отправкой голоса OpenAI: микро-пауза, pre-speech delay, повтор прошлого кадра.
   * @returns {boolean} true — тик обработан (только тишина/повтор), выйти из flushRtpOutbound.
   */
  _humanizeOpenAiSilenceOrRepeatTick(txPt) {
    if (!humanizeVoiceEnabled() || !this.remoteRtp || !this.rtpSocket) return false;

    if (
      this._humanizeRepeatPending &&
      this._humanizeLastSlinFrame &&
      this._humanizeLastSlinFrame.length === (ARI_EXTERNAL_MEDIA_IS_ULAW ? 320 : SLIN16_RTP_FRAME_BYTES)
    ) {
      this._humanizeRepeatPending = false;
      const pkt = buildRtpPacketWithPt(
        this._humanizeLastSlinFrame,
        this.rtpSeq,
        this.rtpTs,
        this.rtpSsrc,
        txPt & 0x7f
      );
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
      try {
        this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
      } catch (e) {
        debug('rtp send error', e.message);
      }
      return true;
    }

    if (this._humanizeMicroPauseTicksLeft > 0) {
      this._humanizeMicroPauseTicksLeft--;
      this._sendSlinSilenceRtpTick(txPt);
      return true;
    }

    const preMs = preSpeechDelayMs();
    if (preMs > 0 && this._humanizePrespeechUntilMs != null) {
      const now = Date.now();
      if (now < this._humanizePrespeechUntilMs) {
        if (this._humanizeHasOpenAiVoicePending()) {
          this._sendSlinSilenceRtpTick(txPt);
          return true;
        }
        return false;
      }
      this._humanizePrespeechUntilMs = null;
    }
    return false;
  }

  _humanizeHasOpenAiVoicePending() {
    if (this._ff24to16 && !this._sessionFfmpegDisabled) {
      try {
        this._pumpOpenAiFfmpegDown();
      } catch (_) {}
    }
    return (
      this._openaiPcm16RtpAcc.length >= (ARI_EXTERNAL_MEDIA_IS_ULAW ? 320 : SLIN16_RTP_FRAME_BYTES) ||
      this.outPcm24Queue.length >= OPENAI_WS_FRAME_BYTES ||
      this.outPcm24Queue.length > 0
    );
  }

  _humanizeArmPrespeechOnFirstAudio(wasEmpty) {
    if (!humanizeVoiceEnabled() || !wasEmpty) return;
    if (this._humanizePrespeechFiredThisResponse) return;
    const d = preSpeechDelayMs();
    if (d <= 0) return;
    if (this._humanizePrespeechUntilMs != null) return;
    this._humanizePrespeechUntilMs = Date.now() + d;
    this._humanizePrespeechFiredThisResponse = true;
    debug('[humanize] pre-speech RTP delay', d, 'ms until first slin16');
  }

  _humanizeAfterVoiceFrameSent() {
    if (!humanizeVoiceEnabled()) return;
    this._humanizeVoiceFramesSent++;
    if (this._humanizeNextPauseAfterFrames <= 0) {
      this._humanizeScheduleNextMicroPauseGap();
    }
    if (this._humanizeVoiceFramesSent >= this._humanizeNextPauseAfterFrames) {
      this._humanizeMicroPauseTicksLeft = humanizeMicroPauseLenTicks();
      this._humanizeScheduleNextMicroPauseGap();
      debug('[humanize] micro-pause', this._humanizeMicroPauseTicksLeft, '×20ms');
    }
  }

  /**
   * Отправить один slin16 кадр голоса с лёгким random skip/dup.
   * @param {boolean} forcePlain — без skip/dup (например если humanize выключен).
   */
  _humanizeSendVoiceSlin16(slin, txPt, forcePlain) {
    const plain = forcePlain || !humanizeVoiceEnabled() || ARI_EXTERNAL_MEDIA_IS_ULAW;
    if (plain) {
      const payload = ARI_EXTERNAL_MEDIA_IS_ULAW
        ? (() => {
            const pcm16k = bufferLeToInt16(slin);
            const pcm8k = downsample16kTo8k(pcm16k);
            return muLawFromPcm16Chunk(pcm8k);
          })()
        : slin;
      const pkt = buildRtpPacketWithPt(payload, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt & 0x7f);
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
      try {
        this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
      } catch (e) {
        debug('rtp send error', e.message);
      }
      if (humanizeVoiceEnabled()) {
        this._humanizeLastSlinFrame = Buffer.from(slin);
        this._humanizeAfterVoiceFrameSent();
      }
      return;
    }

    if (Math.random() < 0.02) {
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
      debug('[humanize] skip one voice frame (~20ms)');
      this._humanizeAfterVoiceFrameSent();
      return;
    }

    const pkt = buildRtpPacketWithPt(slin, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt & 0x7f);
    this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
    this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
    try {
      this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
    } catch (e) {
      debug('rtp send error', e.message);
    }
    this._humanizeLastSlinFrame = Buffer.from(slin);
    this._humanizeAfterVoiceFrameSent();

    if (Math.random() < 0.006) {
      this._humanizeRepeatPending = true;
      debug('[humanize] schedule duplicate frame next tick');
    }
  }

  /** Ранний ответ: достаточно времени речи + RMS + байт в буфере OpenAI (см. EARLY_RESPONSE_MS, MIN_SPEECH_MS). */
  _maybeEarlyOpenAiUserTurn() {
    if (!this.ai || this._earlyResponseSent || !this._speechSegStartedAt) return;
    const earlyMs = Math.max(120, Math.min(2000, Number(process.env.EARLY_RESPONSE_MS || 400)));
    const dur = Date.now() - this._speechSegStartedAt;
    if (dur < earlyMs || dur < this._minSpeechMs) return;
    const samples = this._speechSegSamples;
    if (samples < 1) return;
    const rms = Math.round(Math.sqrt(this._speechSegSqSum / samples));
    if (rms < this._minSpeechRms) return;
    if (this.ai.inputAudioBytesSinceClear < OPENAI_MIN_COMMIT_BYTES) return;
    this._earlyResponseSent = true;
    log('[turn] early user turn dur≈', dur, 'ms rms=', rms, '(EARLY_RESPONSE_MS=', earlyMs, ')');
    this.ai.requestResponse();
  }

  _noteVapiDownlinkArrival() {
    const now = Date.now();
    if (this._vapiLastArrivalMs > 0) {
      const dt = now - this._vapiLastArrivalMs;
      const j = Math.abs(dt - 20);
      this._vapiJitterEwma = this._vapiJitterEwma * 0.92 + j * 0.08;
      this._vapiJitterSamples++;
      if (this._vapiJitterSamples % 25 === 0) {
        const span = Math.max(1, this._vapiJitterMaxFrames - this._vapiJitterMinFrames);
        const step = Math.min(1, this._vapiJitterEwma / 18);
        const target = Math.round(this._vapiJitterMinFrames + span * step);
        this._vapiPlayoutPrebufferFrames = Math.max(
          this._vapiJitterMinFrames,
          Math.min(this._vapiJitterMaxFrames, target)
        );
      }
    }
    this._vapiLastArrivalMs = now;
  }

  _vapiBargeInFlush() {
    log('[vapi] barge-in: drop playout queue + reset line busy');
    this._bargeInCount = (this._bargeInCount || 0) + 1;
    this.outMuLawQueue = Buffer.alloc(0);
    this._vapiPlayoutPrimed = false;
    this._vapiPartialWaitTicks = 0;
    this._vapiLineBusy = false;
    this._vapiPlaybackSilenceTicks = 0;
    if (this.vapiSess) this.vapiSess.aiSpeaking = false;
    if (this.vapiSess && this.vapiSess.controlUrl && process.env.VAPI_CONTROL_ON_BARGE !== '0') {
      this._vapiMutedAssistantViaControl = true;
      void this.vapiSess.postLiveControl({ type: 'control', control: 'mute-assistant' });
    }
  }

  _handleFfmpegFatal(tag) {
    if (this._sessionFfmpegDisabled) return;
    this._sessionFfmpegDisabled = true;
    log('[audio] ffmpeg failed (' + tag + ') → JS resampling 16↔24 kHz for rest of call');
    try {
      if (this._ff16to24) this._ff16to24.destroy();
    } catch (_) {}
    this._ff16to24 = null;
    this._openaiUpAccum = Buffer.alloc(0);
    try {
      if (this._ff24to16) this._ff24to16.destroy();
    } catch (_) {}
    this._ff24to16 = null;
    this._openaiPcm16RtpAcc = Buffer.alloc(0);
    if (this.vapiSess) this.vapiSess._destroyWireResamplers();
  }

  _pumpOpenAiFfmpegDown() {
    if (!this._ff24to16) return;
    while (this.outPcm24Queue.length >= OPENAI_WS_FRAME_BYTES) {
      const chunk = this.outPcm24Queue.subarray(0, OPENAI_WS_FRAME_BYTES);
      this.outPcm24Queue = Buffer.from(this.outPcm24Queue.subarray(OPENAI_WS_FRAME_BYTES));
      this._ff24to16.write(Buffer.from(chunk));
    }
  }

  /** Дописать нулями до 20 ms @24k и скормить ffmpeg (хвост ответа модели). */
  _flushOpenAiPcm24TailToFfmpeg() {
    if (!this._ff24to16 || this._sessionFfmpegDisabled) return;
    const needBytes = OPENAI_WS_FRAME_BYTES;
    const len = this.outPcm24Queue.length;
    if (len <= 0 || len >= needBytes) return;
    const pad = Buffer.alloc(needBytes - len);
    const chunk = Buffer.concat([this.outPcm24Queue, pad]);
    this.outPcm24Queue = Buffer.alloc(0);
    this._ff24to16.write(chunk);
  }

  _beginRtpSchedule() {
    if (this.rtTimerActive) return;
    this.rtTimerActive = true;
    // ULaw: strict 20ms pacing — exactly one RTP packet per tick.
    if (ARI_EXTERNAL_MEDIA_IS_ULAW) {
      if (this._rtpInterval) return;
      this._rtpInterval = setInterval(() => {
        if (!this.rtTimerActive) return;
        try {
          this._sendUlawRtpTick();
        } catch (e) {
          debug('_sendUlawRtpTick', e.message);
        }
      }, 20);
      return;
    }

    // slin16: legacy deadline-based scheduler.
    this._rtpNextDeadline = performance.now() + 20;
    const tick = () => {
      if (!this.rtTimerActive) return;
      try {
        this.flushRtpOutbound();
      } catch (e) {
        debug('flushRtpOutbound', e.message);
      }
      const now = performance.now();
      this._rtpNextDeadline += 20;
      let delay = this._rtpNextDeadline - now;
      if (delay < 1) delay = 1;
      if (delay > 35) {
        this._rtpNextDeadline = now + 20;
        delay = 20;
      }
      this.rtTimer = setTimeout(tick, delay);
    };
    this.rtTimer = setTimeout(tick, 20);
  }

  _nextUlawFrame160() {
    const FRAME = 160;
    if (this.voiceProvider === 'vapi') {
      if (this.outMuLawQueue.length >= FRAME) {
        const mu = this.outMuLawQueue.subarray(0, FRAME);
        this.outMuLawQueue = Buffer.from(this.outMuLawQueue.subarray(FRAME));
        return Buffer.from(mu);
      }
      if (this.outMuLawQueue.length > 0) {
        const tail = this.outMuLawQueue;
        this.outMuLawQueue = Buffer.alloc(0);
        return Buffer.concat([tail, Buffer.alloc(FRAME - tail.length, 0xff)]);
      }
      return Buffer.alloc(FRAME, 0xff);
    }

    // OpenAI: input buffer is slin16@16k (20ms = 320 samples * 2 bytes = 640 bytes).
    // For ulaw RTP we consume 20ms@16k (320 bytes? actually 320 samples => 640 bytes),
    // then downsample to 8k and encode to μ-law (160 bytes).
    if (this._ff24to16) {
      try {
        this._pumpOpenAiFfmpegDown();
      } catch (_) {}
    }
    const needBytes16k = 640;
    if (this._openaiPcm16RtpAcc.length >= needBytes16k) {
      const slin16 = this._openaiPcm16RtpAcc.subarray(0, needBytes16k);
      this._openaiPcm16RtpAcc = Buffer.from(this._openaiPcm16RtpAcc.subarray(needBytes16k));
      const pcm16k = bufferLeToInt16(slin16);
      const pcm8k = downsample16kTo8k(pcm16k);
      return muLawFromPcm16Chunk(pcm8k);
    }
    return Buffer.alloc(FRAME, 0xff);
  }

  _sendUlawRtpTick() {
    if (!this.remoteRtp || !this.rtpSocket) return;
    const txPt = this._rtpSlinTxPt & 0x7f;
    const payload = this._nextUlawFrame160(); // ALWAYS 160 bytes
    const pkt = buildRtpPacketWithPt(payload, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
    // Strict pacing counters: exactly one step per tick.
    this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
    this.rtpTs = (this.rtpTs + 160) >>> 0;
    try {
      this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
    } catch (e) {
      debug('rtp send error', e.message);
    }
  }

  /**
   * Только ARI: mixing bridge + externalMedia на voice-pipeline (slin16 @ 16 kHz).
   * Диалплан: Stasis(voice-ai) — без ExternalMedia() в extensions.
   */
  async startVoicePipelineBridgeOnly() {
    const phResolved = asteriskRtpExternalHostForPipeline();
    const externalHost = phResolved.externalHost;
    log('[pipeline] FINAL RTP DESTINATION =', externalHost, 'wire=', phResolved.wireHost);

    log(
      '[pipeline] ARI: mixing bridge + externalMedia →',
      externalHost,
      'format=' + (ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw' : 'slin16') + ' (app=' + STASIS_APP + ')'
    );

    /* Для UnicastRTP в bridge нужен «живой» медиапоток с SIP; outbound раньше без answer() — тишина. */
    try {
      await promisify(this.channel.answer.bind(this.channel))();
      if (this.outboundWeb) log('[pipeline] answer() на outbound — чтобы RTP пошёл в mixing bridge');
    } catch (e) {
      log('[pipeline] channel.answer:', e.message);
    }

    this.bridge = await this.client.bridges.create({ type: 'mixing' });
    log('[pipeline] mixing bridge created', this.bridge.id);
    await this._ariLogBridgeSnapshot('pipeline-after-create', null);

    this.extChannel = await promisify(this.client.channels.externalMedia.bind(this.client.channels))({
      app: STASIS_APP,
      external_host: externalHost,
      format: ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw' : 'slin16',
      encapsulation: 'rtp',
      transport: 'udp',
      connection_type: 'client',
      direction: 'both'
    });
    log('[pipeline] externalMedia channel created', this.extChannel.id, '→', externalHost);
    audioDbg(
      '[AUDIO-ARI] voice_pipeline externalMedia=',
      this.extChannel.id,
      'bridge=',
      this.bridge && this.bridge.id,
      'format=' + (ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw' : 'slin16') + ' host=',
      externalHost
    );

    this.extChannel.once('ChannelDestroyed', (ev) => {
      const cause = ev && (ev.cause_txt || ev.cause);
      log('[pipeline] externalMedia leg ended', this.extChannel && this.extChannel.id, cause || '');
    });

    await promisify(this.bridge.addChannel.bind(this.bridge))({ channel: this.extChannel.id });
    log('[pipeline] UnicastRTP в bridge первым');
    await this._ariLogBridgeSnapshot('pipeline-after-add-UnicastRTP', { min: 1 });
    await promisify(this.bridge.addChannel.bind(this.bridge))({ channel: this.channel.id });
    log('[pipeline] SIP в bridge', this.channel.id, this.channel.name);
    await this._ariLogBridgeSnapshot('pipeline-after-add-SIP', { exact: 2 });
    this._bridgeFormationCompleteAt = Date.now();
    log('[pipeline] audio path: SIP ↔ mixing ↔ UnicastRTP ↔', externalHost);

    let unicastAddr = null;
    let unicastPort = null;
    try {
      const getVar = promisify(this.client.channels.getChannelVar.bind(this.client.channels));
      const a = await getVar({ channelId: this.extChannel.id, variable: 'UNICASTRTP_LOCAL_ADDRESS' });
      const p = await getVar({ channelId: this.extChannel.id, variable: 'UNICASTRTP_LOCAL_PORT' });
      unicastAddr = (a && a.value) || null;
      unicastPort = (p && p.value) ? Number(p.value) : null;
      log(
        '[pipeline] UnicastRTP leg (ответный RTP в Asterisk, + prime тишиной):',
        unicastAddr && unicastPort ? unicastAddr + ':' + unicastPort : '(vars нет — prime пропущен)'
      );
    } catch (e) {
      log('[pipeline] note: UNICASTRTP_LOCAL_*', e.message);
    }

    await primeVoicePipelineUnicastRtpLeg(unicastAddr, unicastPort);

    log('[session] voice-pipeline bridge active', this.channel.id, '+', this.extChannel.id);
  }

  async _attachVapiPipelineAndConnect() {
    if (this.vapiSess) {
      try {
        this.vapiSess.close();
      } catch (_) {}
      this.vapiSess = null;
    }
    const pk = process.env.VAPI_PRIVATE_KEY || '';
    if (!pk) throw new Error('VAPI_PRIVATE_KEY is required for voiceProvider=vapi');
    if (!this.vapiAssistantId) throw new Error('VAPI_ASSISTANT_ID (or request assistantId) is required');
    const vapiPrompt = buildVoiceSessionSystemPrompt(this.instructions, this.language);
    this._scoringSystemPrompt = vapiPrompt.finalInstructions;
    log(
      '[ai] provider=vapi assistant=' +
        this.vapiAssistantId +
        ' lang=' +
        vapiPrompt.langProfile.code +
        ' system (' +
        vapiPrompt.finalInstructions.length +
        ' chars):\n' +
        vapiPrompt.finalInstructions
    );
    const createCallPayload = await buildVapiWebsocketCreatePayload(
      pk,
      this.vapiAssistantId,
      this.instructions,
      this.greeting,
      this.language,
      vapiPrompt
    );
    this.ai = null;
    this.vapiSess = new VapiWsVoiceSession({
      privateKey: pk,
      createCallPayload,
      sessionAllowsFfmpeg: () => !this._sessionFfmpegDisabled,
      onFfmpegFatal: (t) => this._handleFfmpegFatal('vapi-' + t),
      processUplinkPcm8:
        this._telephonyDsp.enabled || this._telephonyDsp.simpleNs
          ? (pcm) => telephonyDspProcessFrame(this._telephonyDsp, pcm)
          : null
    });
    this._vapiPlayoutPrimed = false;
    this._vapiPartialWaitTicks = 0;
    this._vapiLastRtpMu = null;
    this._vapiLineBusy = false;
    this._vapiPlaybackSilenceTicks = 0;
    this.vapiSess.onOutboundMuLaw = (muBuf) => {
      this._noteVapiDownlinkArrival();
      const maxBytes = Math.max(
        FRAME_SAMPLES,
        Math.floor(Math.max(20, this._vapiMaxPlayoutQueueMs) / 20) * FRAME_SAMPLES
      );
      this.outMuLawQueue = Buffer.concat([this.outMuLawQueue, muBuf]);
      if (this.outMuLawQueue.length > maxBytes) {
        const over = this.outMuLawQueue.length - maxBytes;
        const dropFrames = Math.ceil(over / FRAME_SAMPLES);
        log('[vapi] playout queue trimmed', dropFrames, 'frames (cap', this._vapiMaxPlayoutQueueMs, 'ms)');
        this.outMuLawQueue = Buffer.from(this.outMuLawQueue.subarray(dropFrames * FRAME_SAMPLES));
      }
      if (this.recOut) {
        const pcm8 = pcm16ChunkFromMuLaw(muBuf);
        const pcm24 = upsample8kTo24k(pcm8);
        this.recOut.write(int16ToBufferLE(pcm24));
      }
    };
    await this.vapiSess.connect();
    this._wireVapiDialogCapture();
    log(
      '[vapi] uplink: ' +
        (process.env.VAPI_HALF_DUPLEX === '0'
          ? 'full-duplex (микрофон в Vapi всегда)'
          : 'half-duplex (микрофон в Vapi, когда в линию не идёт TTS — по умолчанию)') +
        (process.env.VAPI_BARGE_IN === '1' ? ' | barge-in=1 (сброс очереди TTS по RMS)' : '')
    );
  }

  _appendDialogTurn(role, text) {
    const t = String(text || '').trim();
    if (!t) return;
    if (role !== 'user' && role !== 'assistant') return;
    this._dialogTurns.push({ role, text: t, at: Date.now() });
  }

  _consumeVapiDialogJson(j) {
    if (!j || typeof j !== 'object') return;
    if (j.transcriptType === 'partial') return;
    const ty = String(j.type || '');
    let text =
      (typeof j.transcript === 'string' && j.transcript.trim()) ||
      (typeof j.text === 'string' && j.text.trim()) ||
      '';
    if (!text && j.message && typeof j.message === 'object') {
      const m = j.message;
      text =
        (typeof m.transcript === 'string' && m.transcript.trim()) ||
        (typeof m.content === 'string' && m.content.trim()) ||
        '';
    }
    text = String(text || '').trim();
    if (!text) return;
    let role = null;
    if (j.role === 'user' || j.role === 'assistant') role = j.role;
    else if (j.speaker === 'user' || j.speaker === 'assistant') role = j.speaker;
    else if (/user/i.test(ty) && !/assistant/i.test(ty)) role = 'user';
    else if (/assistant|bot|model|agent/i.test(ty)) role = 'assistant';
    if (!role) return;
    this._appendDialogTurn(role, text);
  }

  _wireVapiDialogCapture() {
    if (!this.vapiSess) return;
    this.vapiSess.onJsonText = (j) => this._consumeVapiDialogJson(j);
  }

  _buildCallScoringSnapshot() {
    const end = Date.now();
    return {
      channelId: this.callId,
      durationSec: Math.max(0, Math.round((end - this._callStartedAt) / 1000)),
      dialogTurns: this._dialogTurns.slice(),
      bargeInCount: this._bargeInCount || 0,
      fallbackCount: this.metricsFallbackCount || 0,
      callMode: this.callMode,
      voiceProviderEnd: this.voiceProvider,
      systemPromptSnapshot: String(this._scoringSystemPrompt || '').trim()
    };
  }

  async _switchToVapiMidCall(reason, detailStr) {
    if (this.callMode !== 'auto' || this._vapiFallbackDone || this.voiceProvider !== 'openai') return;
    if (this._fallbackSwitchInProgress) return;
    this._fallbackSwitchInProgress = true;
    try {
      const detail = detailStr != null && String(detailStr).length ? ' ' + detailStr : '';
      log('[fallback] switching to Vapi due to ' + reason + detail);
      this.metricsFallbackCount++;
      try {
        if (this.ai) {
          this.ai.cancelResponse();
          this.ai.close();
        }
      } catch (_) {}
      this.ai = null;
      this.outPcm24Queue = Buffer.alloc(0);
      this.outMuLawQueue = Buffer.alloc(0);
      this._openaiPcm16RtpAcc = Buffer.alloc(0);
      this._humanizeReset();
      try {
        if (this._ff16to24) this._ff16to24.destroy();
      } catch (_) {}
      this._ff16to24 = null;
      this._openaiUpAccum = Buffer.alloc(0);
      try {
        if (this._ff24to16) this._ff24to16.destroy();
      } catch (_) {}
      this._ff24to16 = null;
      await this._attachVapiPipelineAndConnect();
      this.voiceProvider = 'vapi';
      this._vapiFallbackDone = true;
    } catch (e) {
      log('[fallback] switch to Vapi failed', e.message || e);
    } finally {
      this._fallbackSwitchInProgress = false;
    }
  }

  /**
   * ARI GET /bridges/{id} + channels.get по каждому участнику.
   * expect: null | { min: n } после UnicastRTP | { exact: 2 } после SIP.
   */
  async _ariLogBridgeSnapshot(phase, expect) {
    if (!this.bridge || !this.client || !this.bridge.id) return;
    const sipId = this.channel && this.channel.id;
    const extId = this.extChannel && this.extChannel.id;
    try {
      const getB = promisify(this.client.bridges.get.bind(this.client.bridges));
      const b = await getB({ bridgeId: this.bridge.id });
      const chans = Array.isArray(b.channels) ? b.channels : [];
      const getCh = promisify(this.client.channels.get.bind(this.client.channels));
      const parts = [];
      let sipState = null;
      let extState = null;
      for (const cid of chans) {
        try {
          const ch = await getCh({ channelId: cid });
          const st = ch && ch.state ? String(ch.state) : '?';
          const nm = ch && ch.name ? String(ch.name) : '';
          let role = 'other';
          if (cid === sipId) {
            role = 'SIP';
            sipState = st;
          } else if (cid === extId) {
            role = 'UnicastRTP';
            extState = st;
          }
          parts.push(role + ':' + cid + '=' + st + (nm ? '(' + nm.slice(0, 48) + ')' : ''));
        } catch (e2) {
          parts.push('?' + cid + '=(channels.get ' + (e2.message || e2) + ')');
        }
      }
      log(
        '[ari] bridge snapshot',
        String(phase),
        'bridgeId=' + this.bridge.id,
        'bridge_type=' + (b.bridge_type || b.type || 'unknown'),
        'technology=' + (b.technology || 'unknown'),
        'channelCount=' + chans.length,
        'channels=' + chans.join(','),
        '|',
        parts.join(' ')
      );
      if (expect && expect.min != null && chans.length < expect.min) {
        log(
          '[ari] WARN',
          phase,
          'expected channelCount>=',
          expect.min,
          'got',
          chans.length,
          '— ARI join / bridge snapshot'
        );
      }
      if (expect && expect.exact != null && chans.length !== expect.exact) {
        log(
          '[ari] WARN',
          phase,
          'expected channelCount=',
          expect.exact,
          'got',
          chans.length,
          '— ARI join logic (SIP + UnicastRTP должны быть в mixing bridge)'
        );
      }
      if (sipId && chans.includes(sipId) && sipState && sipState !== 'Up') {
        log('[ari] WARN SIP state=', sipState, 'expected Up phase=', phase);
      }
      if (extId && chans.includes(extId) && extState && extState !== 'Up') {
        log('[ari] WARN UnicastRTP state=', extState, 'expected Up phase=', phase);
      }
    } catch (e) {
      log('[ari] bridge snapshot', String(phase), 'FAILED', e.message || e);
    }
  }

  _resetInboundRtpParserState() {
    this._rtpLastSeq = null;
    this.peerSsrc = null;
    this._rtpSlinRxPt = null;
    this._rtpSlinTxPt = null;
    this._rtpLoggedBadLen = false;
    this._rtpRejectPtLog = false;
    this._rtpJitterEwma = 0;
    this._rtpLastArrMs = 0;
    this._rtpLossWindow = 0;
    this._rtpZeroRxWindows = 0;
    this._rtpInLastSource = null;
    this._rtpLoggedGotFrom = false;
    this._rtpLoggedFirstUdpOut = false;
    this._rtpLastValidRxAt = null;
  }

  async _hangupExtChannelIfPresent() {
    if (!this.extChannel) return;
    const id = this.extChannel.id;
    try {
      await promisify(this.extChannel.hangup.bind(this.extChannel))();
      log('[ari] media reset: externalMedia leg hangup', id);
    } catch (e) {
      log('[ari] media reset: externalMedia hangup', id, e.message || e);
    }
    try {
      this.extChannel.removeAllListeners();
    } catch (_) {}
    this.extChannel = null;
  }

  async _destroyBridgeIfPresent() {
    if (!this.bridge) return;
    const bid = this.bridge.id;
    try {
      await promisify(this.bridge.destroy.bind(this.bridge))();
      log('[ari] media reset: mixing bridge destroyed', bid);
    } catch (e) {
      log('[ari] media reset: bridge destroy', bid, e.message || e);
    }
    this.bridge = null;
  }

  /**
   * Полный сбой медиа: rx=0 >3s после bridge — пересоздать bridge, UDP, ARI externalMedia (realtime).
   */
  async _recreateRealtimeMediaPathFailsafe() {
    if (isVoicePipelineMediaEngine() || this._sessionDestroyed) return;
    if (this._rtpFailsafeInProgress || this._rtpFailsafeDone || this._rtpRxEver) return;
    this._rtpFailsafeInProgress = true;
    log(
      'WARNING RTP FAILSAFE: rxPkts2s=0 >3s — reset externalMedia + bridge + UDP bind',
      '→',
      realtimeAriExternalMediaHost().externalHost
    );
    try {
      this.rtTimerActive = false;
      if (this.rtTimer) {
        try {
          clearTimeout(this.rtTimer);
        } catch (_) {}
        this.rtTimer = null;
      }
      if (this._rtpReportTimer) {
        try {
          clearInterval(this._rtpReportTimer);
        } catch (_) {}
        this._rtpReportTimer = null;
      }
      await this._hangupExtChannelIfPresent();
      await this._destroyBridgeIfPresent();
      if (this.rtpSocket) {
        try {
          this.rtpSocket.close();
        } catch (_) {}
        this.rtpSocket = null;
      }
      this.remoteRtp = null;
      this.ariExternalHostAdvertised = null;
      this._resetInboundRtpParserState();
      this._rtpRxEver = false;
      this._rtpWarn2sLogged = false;
      this._rtpFailsafeDone = true;

      this.bridge = await this.client.bridges.create({ type: 'mixing' });
      log('[ari] failsafe: mixing bridge created', this.bridge.id);
      await this._ariLogBridgeSnapshot('failsafe-after-create', null);

      await this.bindRtp(ARI_REALTIME_MEDIA_UDP_PORT, ARI_REALTIME_MEDIA_UDP_PORT);

      const resolved = realtimeAriExternalMediaHost();
      const externalHost = resolved.externalHost;
      this.ariExternalHostAdvertised = externalHost;
      log('[ari] failsafe FINAL RTP DESTINATION =', externalHost);

      this.extChannel = await promisify(this.client.channels.externalMedia.bind(this.client.channels))({
        app: STASIS_APP,
        external_host: externalHost,
        format: 'slin16',
        encapsulation: 'rtp',
        transport: 'udp',
        connection_type: 'client',
        direction: 'both'
      });
      log('[ari] failsafe externalMedia created', this.extChannel.id, externalHost);

      await promisify(this.bridge.addChannel.bind(this.bridge))({ channel: this.extChannel.id });
      await this._ariLogBridgeSnapshot('failsafe-after-add-UnicastRTP', { min: 1 });
      await promisify(this.bridge.addChannel.bind(this.bridge))({ channel: this.channel.id });
      await this._ariLogBridgeSnapshot('failsafe-after-add-SIP', { exact: 2 });
      this._bridgeFormationCompleteAt = Date.now();

      try {
        const getVar = promisify(this.client.channels.getChannelVar.bind(this.client.channels));
        const a = await getVar({ channelId: this.extChannel.id, variable: 'UNICASTRTP_LOCAL_ADDRESS' });
        const p = await getVar({ channelId: this.extChannel.id, variable: 'UNICASTRTP_LOCAL_PORT' });
        const addr = (a && a.value) || null;
        const port = (p && p.value) ? Number(p.value) : null;
        if (addr && port) {
          this.remoteRtp = { address: addr, port };
          log('[rtp] failsafe UnicastRTP target', addr + ':' + port);
        }
      } catch (e) {
        log('[rtp] failsafe UNICASTRTP_LOCAL_*', e.message);
      }

      this._beginRtpSchedule();
      log('[ari] failsafe media path rebuilt', this.channel.id, '+', this.extChannel.id);
    } catch (e) {
      log('[ari] failsafe media rebuild FAILED', e.message || e);
    } finally {
      this._rtpFailsafeInProgress = false;
    }
  }

  async start() {
    let vspBuilt = null;
    try {
      vspBuilt = buildVoiceSessionSystemPrompt(this.instructions, this.language);
      this._scoringSystemPrompt = vspBuilt.finalInstructions;
    } catch (_) {
      this._scoringSystemPrompt = String(
        this.instructions || process.env.AI_SYSTEM_PROMPT || ''
      ).trim();
    }

    if (isVoicePipelineMediaEngine()) {
      await this.startVoicePipelineBridgeOnly();
      return;
    }

    fs.mkdirSync(this.recordingsDir, { recursive: true });
    const safeId = this.callId.replace(/[^a-zA-Z0-9_-]/g, '_');
    this.recIn = fs.createWriteStream(path.join(this.recordingsDir, `pcm16-in-${safeId}.raw`));
    this.recOut = fs.createWriteStream(path.join(this.recordingsDir, `pcm16-out-${safeId}.raw`));

    if (this.voiceProvider === 'vapi') {
      await this._attachVapiPipelineAndConnect();
    } else {
      const apiKey = process.env.OPENAI_API_KEY;
      if (!apiKey) throw new Error('OPENAI_API_KEY is required');

      const { langProfile, finalInstructions } =
        vspBuilt || buildVoiceSessionSystemPrompt(this.instructions, this.language);
      this._scoringSystemPrompt = finalInstructions;
      log(
        '[ai] provider=openai lang=' + langProfile.code +
          ' system prompt (' + finalInstructions.length + ' chars):\n' + finalInstructions
      );

      const greetingInstr = this.greeting || process.env.AI_GREETING || null;
      log('[ai] greeting hint:', greetingInstr || '(none — модель сгенерирует сама в стиле ROLE)');

      this.ai = new OpenAiRealtimeSession({
        apiKey,
        model: process.env.OPENAI_REALTIME_MODEL || 'gpt-4o-realtime-preview-2024-12-17',
        instructions: finalInstructions,
        greeting: greetingInstr,
        language: langProfile.code
      });

      if (this.callMode === 'auto') {
        this.ai.onFirstAudioLatencyMs = (ms) => {
          this.metricsOpenAiLatencyMs = ms;
          const maxL = Number(process.env.MAX_LATENCY_MS || 1200);
          if (Number.isFinite(maxL) && maxL > 0 && ms > maxL) {
            void this._switchToVapiMidCall('latency', `latency=${ms}ms`);
          }
        };
        this.ai.onConsecutiveOpenAiErrors = (n) => {
          const maxE = Math.max(1, Math.min(10, Number(process.env.MAX_ERRORS_BEFORE_FALLBACK || 2)));
          if (n >= maxE) void this._switchToVapiMidCall('errors', `consecutive_errors=${n}`);
        };
        this.ai.onOpenAiResponseAudioTimeout = () => {
          void this._switchToVapiMidCall('timeout', `OPENAI_TIMEOUT_MS=${process.env.OPENAI_TIMEOUT_MS || 2000}`);
        };
      }

      this.ai.onDialogTurn = (role, text) => this._appendDialogTurn(role, text);

      this.ai.onAudioDelta = (pcmBuf) => {
        if (this.recOut) this.recOut.write(pcmBuf);
        const wasEmpty = this.outPcm24Queue.length === 0;
        this.outPcm24Queue = Buffer.concat([this.outPcm24Queue, pcmBuf]);
        if (humanizeVoiceEnabled()) this._humanizeArmPrespeechOnFirstAudio(wasEmpty);
      };

      this.ai.onSpeechStarted = () => {
        if (!this.ai) return;
        this._humanizeReset();
        this._earlyResponseSent = false;
        this._speechSegSqSum = 0;
        this._speechSegSamples = 0;
        this._speechSegStartedAt = Date.now();

        this.outPcm24Queue = Buffer.alloc(0);
        this._openaiPcm16RtpAcc = Buffer.alloc(0);
        if (this._ff24to16) {
          try {
            this._ff24to16.destroy();
          } catch (_) {}
          this._ff24to16 = null;
        }
        if (USE_FFMPEG_RESAMPLE && !this._sessionFfmpegDisabled) {
          this._ff24to16 = new FfmpegPcmResampler(
            24000,
            16000,
            (d) => {
              this._openaiPcm16RtpAcc = Buffer.concat([this._openaiPcm16RtpAcc, d]);
            },
            { onFatal: () => this._handleFfmpegFatal('openai-down') }
          );
        }
        const aiAudible =
          this.ai.aiSpeaking ||
          (this.outPcm24Queue && this.outPcm24Queue.length > 0) ||
          (this._openaiPcm16RtpAcc && this._openaiPcm16RtpAcc.length >= SLIN16_RTP_FRAME_BYTES);
        if (aiAudible) {
          this.ai.wasInterrupted = true;
          this._bargeInCount = (this._bargeInCount || 0) + 1;
          debug('[dialog] interrupt during AI playout → next response.create gets react hint');
        }
        this.ai.cancelResponse();
        this.ai.aiSpeaking = false;
        log('[barge-in] speech_started → flush playout + response.cancel (+ optional input clear)');
      };

      this.ai.onSpeechStopped = () => {
        if (!this.ai) return;
        if (this._earlyResponseSent) {
          log('[turn] speech_stopped: ранний ответ уже отправлен — без второго requestResponse');
          this._speechSegSqSum = 0;
          this._speechSegSamples = 0;
          this._speechSegStartedAt = 0;
          this._earlyResponseSent = false;
          return;
        }
        const samples = this._speechSegSamples;
        const dur = this._speechSegStartedAt ? Date.now() - this._speechSegStartedAt : 0;
        const rms = samples > 0 ? Math.round(Math.sqrt(this._speechSegSqSum / samples)) : 0;
        this._speechSegSqSum = 0;
        this._speechSegSamples = 0;
        this._speechSegStartedAt = 0;
        log('[turn] segment duration=' + dur + 'ms rms=' + rms);
        if (dur < this._minSpeechMs || rms < this._minSpeechRms) {
          log('[turn] skip (noise/echo, dur<' + this._minSpeechMs + 'ms or rms<' + this._minSpeechRms + ')');
          try {
            this.ai.ws &&
              this.ai.ws.readyState === 1 &&
              this.ai.ws.send(JSON.stringify({ type: 'input_audio_buffer.clear' }));
          } catch (_) {}
          this.ai.inputAudioBytesSinceClear = 0;
          return;
        }
        log('[turn] meaningful speech → request AI response');
        this.ai.requestResponse();
      };

      this.ai.onError = () => {};

      if (USE_FFMPEG_RESAMPLE && !this._sessionFfmpegDisabled) {
        this._openaiUpAccum = Buffer.alloc(0);
        this._ff16to24 = new FfmpegPcmResampler(
          16000,
          24000,
          (d) => {
            this._openaiUpAccum = Buffer.concat([this._openaiUpAccum, d]);
            while (this._openaiUpAccum.length >= OPENAI_WS_FRAME_BYTES && this.ai) {
              const c = this._openaiUpAccum.subarray(0, OPENAI_WS_FRAME_BYTES);
              this._openaiUpAccum = Buffer.from(this._openaiUpAccum.subarray(OPENAI_WS_FRAME_BYTES));
              this.ai.appendPcm16Audio(Buffer.from(c));
            }
          },
          { onFatal: () => this._handleFfmpegFatal('openai-up') }
        );
        this._openaiPcm16RtpAcc = Buffer.alloc(0);
        this._ff24to16 = new FfmpegPcmResampler(
          24000,
          16000,
          (d) => {
            this._openaiPcm16RtpAcc = Buffer.concat([this._openaiPcm16RtpAcc, d]);
          },
          { onFatal: () => this._handleFfmpegFatal('openai-down') }
        );
        log('[openai] resample: ffmpeg 16→24 uplink + 24→16 downlink (soxr), RTP slin16 16 kHz');
      } else {
        this._ff16to24 = null;
        this._openaiUpAccum = Buffer.alloc(0);
        this._ff24to16 = null;
        this._openaiPcm16RtpAcc = Buffer.alloc(0);
      }
    }

    /* Как voice_pipeline: outbound без answer() часто даёт rx=0 на UnicastRTP (медиа не в bridge). */
    try {
      await promisify(this.channel.answer.bind(this.channel))();
      if (this.outboundWeb) {
        log('[ari] channel.answer() outbound web — RTP в mixing bridge (как pipeline)');
      }
    } catch (e) {
      debug('channel.answer:', e.message);
    }

    this.bridge = await this.client.bridges.create({ type: 'mixing' });
    log('[ari] mixing bridge created id=', this.bridge.id, 'type=mixing (channels join ниже: сначала UnicastRTP, потом SIP — как voice_pipeline)');
    await this._ariLogBridgeSnapshot('after-create', null);

    await this.bindRtp(ARI_REALTIME_MEDIA_UDP_PORT, ARI_REALTIME_MEDIA_UDP_PORT);

    if (this.rtpPort !== ARI_REALTIME_MEDIA_UDP_PORT) {
      log(
        '[ari] WARN RTP bound port',
        this.rtpPort,
        '≠',
        ARI_REALTIME_MEDIA_UDP_PORT,
        '— ARI external_host must match bind; fix AI_RTP_UDP_PORT / port busy'
      );
    }

    this.remoteRtp = null;
    this.ariExternalHostAdvertised = null;
    await this._hangupExtChannelIfPresent();

    const resolved = realtimeAriExternalMediaHost();
    const externalHost = resolved.externalHost;
    this.ariExternalHostAdvertised = externalHost;
    log(
      '[ari] FINAL RTP DESTINATION =',
      externalHost,
      '(fixed voip-net wire; legacy AI_RTP_HOST=',
      resolved.legacyHostTag,
      'ignored for RTP)'
    );

    this.extChannel = await promisify(this.client.channels.externalMedia.bind(this.client.channels))({
      app: STASIS_APP,
      external_host: externalHost,
      format: 'slin16',
      encapsulation: 'rtp',
      transport: 'udp',
      connection_type: 'client',
      direction: 'both'
    });
    log(
      '[externalMedia-RTP] ARI UnicastRTP leg created id=' +
        this.extChannel.id +
        ' external_host=' +
        externalHost +
        ' (= fixed ARI wire → this UDP socket)' +
        ' format=' +
        (ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw' : 'slin16') +
        ' encapsulation=rtp transport=udp direction=both' +
        ' listen=0.0.0.0:' +
        this.rtpPort +
        ' frame_bytes=' +
        (ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES) +
        ' EXTERNAL_MEDIA_RTP_PT_pref=' +
        (Number(process.env.EXTERNAL_MEDIA_RTP_PT || 118) & 0x7f) +
        ' (фактический PT берётся с первого валидного inbound RTP)'
    );

    log(
      '[ari] SIP leg state before bridge join:',
      'channel=',
      this.channel.id,
      'name=',
      this.channel.name,
      'state=',
      this.channel.state,
      'outboundWeb=',
      this.outboundWeb
    );

    await promisify(this.bridge.addChannel.bind(this.bridge))({ channel: this.extChannel.id });
    log('[ari] bridge.addChannel UnicastRTP (externalMedia)', this.extChannel.id, '— первым в bridge');
    await this._ariLogBridgeSnapshot('after-add-UnicastRTP', { min: 1 });

    await promisify(this.bridge.addChannel.bind(this.bridge))({ channel: this.channel.id });
    log('[ari] bridge.addChannel SIP', this.channel.id, this.channel.name);
    await this._ariLogBridgeSnapshot('after-add-SIP', { exact: 2 });
    this._bridgeFormationCompleteAt = Date.now();

    this._rtpRxEver = false;
    this._rtpWarn2sLogged = false;

    /* Узнаём адрес/порт UnicastRTP, чтобы сразу слать туда наш RTP с голосом AI,
     * не дожидаясь, пока Asterisk пришлёт нам первый пакет (symmetric RTP deadlock). */
    try {
      const getVar = promisify(this.client.channels.getChannelVar.bind(this.client.channels));
      const a = await getVar({ channelId: this.extChannel.id, variable: 'UNICASTRTP_LOCAL_ADDRESS' });
      const p = await getVar({ channelId: this.extChannel.id, variable: 'UNICASTRTP_LOCAL_PORT' });
      const addr = (a && a.value) || null;
      const port = (p && p.value) ? Number(p.value) : null;
      if (addr && port) {
        this.remoteRtp = { address: addr, port };
        log('[rtp] UnicastRTP target resolved', addr + ':' + port);
      } else {
        log('[rtp] WARN UnicastRTP_LOCAL_* not present, will wait for first inbound packet');
      }
    } catch (e) {
      log('[rtp] WARN cannot read UNICASTRTP_LOCAL_*:', e.message);
    }

    if (this.ai) {
      await this.ai.connect();
    }

    this._beginRtpSchedule();

    log('[session] call bridge active', this.channel.id, '+', this.extChannel.id);
    audioDbg(
      '[AUDIO-ARI]',
      'mixing bridge=',
      this.bridge && this.bridge.id,
      'sipChannel=',
      this.channel && this.channel.id,
      'externalMedia=',
      this.extChannel && this.extChannel.id,
      'ARI format=' + (ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw' : 'slin16') + ' encapsulation=rtp',
      'external_host=',
      externalHost,
      'UnicastRTP→',
      this.remoteRtp ? this.remoteRtp.address + ':' + this.remoteRtp.port : '(pending first RTP)'
    );
  }

  async bindRtp(minPort = RTP_BIND_MIN, maxPort = RTP_BIND_MAX) {
    if (this._rtpReportTimer) {
      try {
        clearInterval(this._rtpReportTimer);
      } catch (_) {}
      this._rtpReportTimer = null;
    }
    if (this.rtpSocket) {
      try {
        this.rtpSocket.close();
      } catch (_) {}
      this.rtpSocket = null;
    }

    let pktCount = 0;
    let bytesIn = 0;
    let energySum = 0;
    let lastReportT = Date.now();
    /* Раз в 2 секунды печатаем статистику входящего RTP, чтобы видеть: идут ли пакеты,
     * и каков средний уровень громкости (полезно для понимания, почему OpenAI-VAD молчит). */
    const reportTimer = setInterval(() => {
      const dt = (Date.now() - lastReportT) / 1000;
      const snapPkts = pktCount;
      const snapLost = this._rtpLossWindow;
      let metricPps = 0;
      let metricLostSeq = this._rtpLossWindow;

      const sinceBridge =
        !isVoicePipelineMediaEngine() && this._bridgeFormationCompleteAt
          ? Date.now() - this._bridgeFormationCompleteAt
          : 0;
      if (
        sinceBridge >= 2000 &&
        !this._rtpRxEver &&
        this.extChannel &&
        !this._rtpWarn2sLogged &&
        !this._sessionDestroyed
      ) {
        this._rtpWarn2sLogged = true;
        log('WARNING RTP DROP DETECTED');
      }
      if (
        sinceBridge >= 3500 &&
        !this._rtpRxEver &&
        this.extChannel &&
        !this._rtpFailsafeDone &&
        !this._rtpFailsafeInProgress &&
        !this._sessionDestroyed
      ) {
        void this._recreateRealtimeMediaPathFailsafe();
      }

      if (pktCount > 0) {
        metricPps = Math.round(pktCount / Math.max(1, dt));
        metricLostSeq = this._rtpLossWindow;
        const rms = Math.round(Math.sqrt(energySum / Math.max(1, bytesIn / 2)));
        const lossTag = snapLost > 0 ? 'PACKET_LOSS seqGap=' + snapLost : 'PACKET_LOSS seqGap=0';
        log(
          '[AUDIO-RTP-IN] status=ACTIVE',
          '[AUDIO-RTP-SRC]',
          this._rtpInLastSource || '-',
          '[AUDIO-RTP-LOSS]',
          snapLost,
          '(' + lossTag + ')',
          '[ARI-MEDIA] external_host=' + (this.ariExternalHostAdvertised || '-'),
          'rxPkts2s=',
          snapPkts,
          'pps=',
          metricPps,
          'avgRMS=',
          rms,
          'jitterMs~=',
          Math.round(this._rtpJitterEwma)
        );
        this._rtpZeroRxWindows = 0;
        pktCount = 0;
        bytesIn = 0;
        energySum = 0;
        this._rtpLossWindow = 0;
      } else if (this.extChannel) {
        log(
          '[AUDIO-RTP-IN] status=INACTIVE',
          '[AUDIO-RTP-SRC]',
          this._rtpInLastSource || '-',
          '[AUDIO-RTP-LOSS]',
          snapLost,
          '[ARI-MEDIA] external_host=' + (this.ariExternalHostAdvertised || '-'),
          'rxPkts2s=0'
        );
        this._rtpZeroRxWindows = (this._rtpZeroRxWindows || 0) + 1;
        if (this._rtpZeroRxWindows <= 3 || this._rtpZeroRxWindows % 10 === 0) {
          log(
            '[externalMedia-RTP] rxPkts2s=0 window#' +
              this._rtpZeroRxWindows +
              ' — RTP от Asterisk не доходит до UDP 0.0.0.0:' +
              this.rtpPort +
              ' (ARI external_host=' +
              (this.ariExternalHostAdvertised || realtimeAriExternalMediaHost().externalHost) +
              '). Проверьте voip-net, Asterisk rtp.conf (rtpstart–rtpend) и UDP publish в compose, ASTERISK_RTP_DEBUG=1, UDP ' +
              minPort +
              '-' +
              maxPort +
              '.'
          );
        }
      }
      if (this.voiceProvider === 'vapi') {
        log(
          '[vapi/q] playoutBytes=' +
            this.outMuLawQueue.length +
            ' prebufFrames=' +
            this._vapiPlayoutPrebufferFrames +
            ' downlinkJitterEwma=' +
            Math.round(this._vapiJitterEwma) +
            'ms lineBusy=' +
            (this._vapiLineBusy ? '1' : '0')
        );
      }
      if (process.env.METRICS_JSON === '1') {
        log(
          '[metrics]',
          JSON.stringify({
            t: Date.now(),
            callMode: this.callMode,
            voiceProvider: this.voiceProvider,
            openaiLatencyMs: this.metricsOpenAiLatencyMs,
            fallbackCount: this.metricsFallbackCount,
            rtpInPps: metricPps,
            rtpLostSeq: metricLostSeq,
            rtpJitterMs: Math.round(this._rtpJitterEwma * 100) / 100,
            vapiPlayoutBytes: this.voiceProvider === 'vapi' ? this.outMuLawQueue.length : null,
            vapiPrebufFrames: this.voiceProvider === 'vapi' ? this._vapiPlayoutPrebufferFrames : null,
            openaiPcm24Queued: this.ai ? this.outPcm24Queue.length : null,
            openaiPcm16RtpAcc: this._openaiPcm16RtpAcc.length,
            ffmpegSessionOff: this._sessionFfmpegDisabled
          })
        );
      }
      if (audioDebugEnabled()) {
        const ppsDbg = snapPkts > 0 ? Math.round(snapPkts / Math.max(1, dt)) : 0;
        audioDbg(
          '[AUDIO-IN]',
          snapPkts > 0 ? 'ACTIVE' : 'INACTIVE',
          'channel=',
          this.channel && this.channel.id,
          'bridge=',
          this.bridge && this.bridge.id,
          'extMedia=',
          this.extChannel && this.extChannel.id,
          'listen=:',
          this.rtpPort,
          'remoteRtp=',
          this.remoteRtp ? this.remoteRtp.address + ':' + this.remoteRtp.port : 'null',
          'lastRxFrom=',
          this._rtpInLastSource || 'none',
          'rxPkts2s=',
          snapPkts,
          'rxPps~=',
          ppsDbg,
          'seqGaps2s=',
          snapLost,
          'slinPT=',
          this._rtpSlinRxPt != null ? this._rtpSlinRxPt : 'unset',
          'outPcm24Queue=',
          this.outPcm24Queue ? this.outPcm24Queue.length : 0,
          'openaiReady=',
          !!(this.ai && this.ai.ready),
          'voiceProv=',
          this.voiceProvider
        );
        audioDbg(
          '[RTP-OUT]',
          'udpPkts2s=',
          this._dbgRtpOutPkts || 0,
          'udpBytes2s=',
          this._dbgRtpOutBytes || 0,
          '(buildRtpPacketWithPt ' + (ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw' : 'slin16') + ' → UnicastRTP)'
        );
        this._dbgRtpOutPkts = 0;
        this._dbgRtpOutBytes = 0;
        if (this.ai) {
          audioDbg('[AI-WS-OUT] input_audio_buffer.append pcm24 bytes/2s=', this.ai._audioDbgAppendWindow);
          this.ai._audioDbgAppendWindow = 0;
        }
        if (this.voiceProvider === 'vapi' && this.vapiSess) {
          audioDbg(
            '[AI-WS-IN]',
            'vapi WS downlink bytes/2s=',
            this.vapiSess._audioDbgVapiDownBytes,
            '| [AI-WS-OUT] vapi WS uplink bytes/2s=',
            this.vapiSess._audioDbgVapiUpBytes
          );
          this.vapiSess._audioDbgVapiDownBytes = 0;
          this.vapiSess._audioDbgVapiUpBytes = 0;
        }
      }
      lastReportT = Date.now();
    }, 2000);
    this._rtpReportTimer = reportTimer;

    const onMsg = (msg, rinfo) => {
      if (!this.remoteRtp) {
        this.remoteRtp = { address: rinfo.address, port: rinfo.port };
        log('[rtp] peer (from inbound)', this.remoteRtp.address, this.remoteRtp.port);
      }
      const rtp = parseRtp(msg);
      if (!rtp || rtp.payload.length === 0) return;
      if (rtp.payload.length !== (ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES)) {
        if (!this._rtpLoggedBadLen) {
          this._rtpLoggedBadLen = true;
          log(
            '[externalMedia-RTP] first reject: RTP payload len=',
            rtp.payload.length,
            'expected',
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
            '(' + (ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw 20ms@8k' : 'slin16 20ms@16k') + ') pt=',
            rtp.pt,
            'seq=',
            rtp.seq,
            'from=',
            rinfo.address + ':' + rinfo.port,
            '— Asterisk шлёт не ожидаемый формат/размер кадра.'
          );
        } else {
          debug(
            '[rtp] skip RTP payload len',
            rtp.payload.length,
            '(expected',
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
            'for',
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 'ulaw@8k/20ms' : 'slin16@16k/20ms',
            ')'
          );
        }
        return;
      }
      if (this._rtpSlinRxPt == null) {
        const pref = Number(process.env.EXTERNAL_MEDIA_RTP_PT || 118) & 0x7f;
        this._rtpSlinRxPt = rtp.pt;
        this._rtpSlinTxPt = rtp.pt;
        log(
          '[rtp] slin16 PT=',
          rtp.pt,
          '16 kHz mono',
          rtp.pt !== pref ? '(pref EXTERNAL_MEDIA_RTP_PT=' + pref + ' ≠ wire PT — используем wire)' : ''
        );
      } else if (rtp.pt !== this._rtpSlinRxPt) {
        if (!this._rtpRejectPtLog) {
          this._rtpRejectPtLog = true;
          log(
            '[externalMedia-RTP] PT mismatch: drop packet pt=',
            rtp.pt,
            'locked_slin_rx_pt=',
            this._rtpSlinRxPt,
            'seq=',
            rtp.seq,
            '— дальнейший медиа-путь молчит пока PT не совпадает.'
          );
        }
        return;
      }
      const arrNow = Date.now();
      const seqGl = rtpSeqGapLoss(this._rtpLastSeq, rtp.seq);
      this._rtpLossWindow += seqGl.lost;
      this._rtpLastSeq = seqGl.nextLast;
      if (this._rtpLastArrMs > 0) {
        const dti = arrNow - this._rtpLastArrMs;
        const ej = Math.abs(dti - 20);
        this._rtpJitterEwma = this._rtpJitterEwma * 0.97 + ej * 0.03;
      }
      this._rtpLastArrMs = arrNow;

      if (this.peerSsrc == null) this.peerSsrc = rtp.ssrc;
      pktCount++;
      this._rtpRxEver = true;
      {
        const src = rinfo.address + ':' + rinfo.port;
        this._rtpInLastSource = src;
        if (!this._rtpLoggedGotFrom) {
          this._rtpLoggedGotFrom = true;
          log('[rtp/in] FIRST PACKET RECEIVED from', src, '(SOURCE IP+PORT)');
        }
      }
      this._rtpLastValidRxAt = arrNow;
      bytesIn += rtp.payload.length;
      if (pktCount === 1 && this._rtpReportTimer) {
        const msAfterBridge =
          this._bridgeFormationCompleteAt != null
            ? arrNow - this._bridgeFormationCompleteAt
            : null;
        log(
          '[rtp] first audio packet from caller (' + rinfo.address + ':' + rinfo.port + ')',
          '→ [externalMedia-RTP] first GOOD slin16 seq=',
          rtp.seq,
          'PT=',
          rtp.pt,
          'SSRC=',
          rtp.ssrc,
          'RTP_ts=',
          rtp.ts,
          'payload=',
          rtp.payload.length,
          'txPT_locked=',
          this._rtpSlinTxPt,
          'ms_after_bridge_formation=',
          msAfterBridge != null ? msAfterBridge : '(unset — RTP до завершения addChannel SIP?)'
        );
        audioDbg(
          '[AUDIO-IN] first slin16 RTP',
          'seq=',
          rtp.seq,
          'pt=',
          rtp.pt,
          'ssrc=',
          rtp.ssrc,
          'from=',
          rinfo.address + ':' + rinfo.port,
          'ts=',
          rtp.ts
        );
      }

      const pcm16k = ARI_EXTERNAL_MEDIA_IS_ULAW
        ? upsample8kTo16k(pcm16ChunkFromMuLaw(rtp.payload))
        : bufferLeToInt16(rtp.payload);
      /* RMS PCM16 для оценки уровня (0..32767). */
      const view = pcm16k;

      if (this.voiceProvider === 'vapi' && process.env.VAPI_BARGE_IN === '1' && this._vapiLineBusy) {
        let sumBr = 0;
        for (let i = 0; i < view.length; i++) sumBr += view[i] * view[i];
        const rmsBr = view.length ? Math.sqrt(sumBr / view.length) : 0;
        if (rmsBr >= this._vapiBargeRms) {
          this._vapiBargeSpeechFrames++;
          if (this._vapiBargeSpeechFrames >= 2) {
            this._vapiBargeInFlush();
            this._vapiBargeSpeechFrames = 0;
          }
        } else {
          this._vapiBargeSpeechFrames = 0;
        }
      } else if (this.voiceProvider === 'vapi') {
        this._vapiBargeSpeechFrames = 0;
      }

      let segSum = 0;
      for (let i = 0; i < view.length; i++) {
        const sq = view[i] * view[i];
        energySum += sq;
        segSum += sq;
      }
      /* Накапливаем энергию сегмента речи пока VAD «активен». При half-duplex не копим во время
       * TTS в линию (эхо). При barge-in — копим всегда, иначе речь во время хвоста TTS даёт rms=0 → [turn] skip. */
      const blockRmsForEcho = this.ai && this.ai.aiSpeaking && !this.ai.allowBargeIn;
      if (this._speechSegStartedAt && !blockRmsForEcho) {
        this._speechSegSqSum += segSum;
        this._speechSegSamples += view.length;
      }

      if (this.recIn) this.recIn.write(Buffer.from(rtp.payload));

      if (this.voiceProvider === 'vapi' && this.vapiSess) {
        /* По умолчанию half-duplex: пока TTS в линию — не шлём микрофон в Vapi (меньше эха/свиста).
         * Полный дуплекс: VAPI_HALF_DUPLEX=0 */
        const halfDuplex = process.env.VAPI_HALF_DUPLEX !== '0';
        if (!halfDuplex || !this._vapiLineBusy) {
          const pcm8k = downsample16kTo8k(pcm16k);
          this.vapiSess.sendMuLaw(muLawFromPcm16Chunk(pcm8k));
        }
        return;
      }
      if (this.ai) {
        if (this._ff16to24) {
          this._ff16to24.write(int16ToBufferLE(pcm16k));
        } else {
          const pcm24 = upsample16kTo24k(pcm16k);
          this.ai.appendPcm16Audio(int16ToBufferLE(pcm24));
        }
        this._maybeEarlyOpenAiUserTurn();
      }
    };

    const { sock, port, reusePort } = await bindRtpSocketInRange(minPort, maxPort, onMsg);
    this.rtpSocket = sock;
    this.rtpPort = port;
    const self = this;
    const origSend = sock.send.bind(sock);
    sock.send = function (...args) {
      if (!self._rtpLoggedFirstUdpOut) {
        self._rtpLoggedFirstUdpOut = true;
        let destPort;
        let destAddr;
        if (typeof args[2] === 'string') {
          destPort = args[1];
          destAddr = args[2];
        } else if (args.length >= 5 && typeof args[4] === 'string') {
          destPort = args[3];
          destAddr = args[4];
        } else {
          destPort = args[1];
          destAddr = args[2];
        }
        const msg0 = args[0];
        const len = Buffer.isBuffer(msg0) ? msg0.length : 0;
        log('[rtp/out] first UDP send dest=', String(destAddr) + ':' + String(destPort), 'len=', len);
      }
      if (audioDebugEnabled()) {
        const payload = args[0];
        self._dbgRtpOutPkts = (self._dbgRtpOutPkts || 0) + 1;
        if (Buffer.isBuffer(payload)) self._dbgRtpOutBytes = (self._dbgRtpOutBytes || 0) + payload.length;
      }
      return origSend.apply(sock, args);
    };
    log(
      '[rtp] listening udp 0.0.0.0:' + this.rtpPort,
      'reuseAddr=1 reusePort=' + (reusePort ? '1' : '0') + ' (bind all interfaces; not 127.0.0.1-only)'
    );
  }

  flushRtpOutbound() {
    // ULaw mode uses its own strict 20ms interval tick.
    if (ARI_EXTERNAL_MEDIA_IS_ULAW) return;
    if (!this.remoteRtp || !this.rtpSocket) return;

    const txPt = this._rtpSlinTxPt & 0x7f;

    /* ─── Vapi: очередь TTS в μ-law 8 kHz → RTP к Asterisk ─── */
    if (this.voiceProvider === 'vapi') {
      const preBytes = this._vapiPlayoutPrebufferFrames * FRAME_SAMPLES;
      if (!this._vapiPlayoutPrimed) {
        if (preBytes === 0 || this.outMuLawQueue.length >= preBytes) {
          this._vapiPlayoutPrimed = true;
        } else {
          const silence = Buffer.alloc(
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
          );
          const pkt = buildRtpPacketWithPt(silence, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
          this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
          this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
          try {
            this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
          } catch (e) {
            debug('rtp send error', e.message);
          }
          return;
        }
      }

      if (this.outMuLawQueue.length >= FRAME_SAMPLES) {
        this._silenceTicks = 0;
        this._vapiPartialWaitTicks = 0;
        this._vapiLineBusy = true;
        this._vapiPlaybackSilenceTicks = 0;
        const mu = this.outMuLawQueue.subarray(0, FRAME_SAMPLES);
        this.outMuLawQueue = Buffer.from(this.outMuLawQueue.subarray(FRAME_SAMPLES));
        const payload = ARI_EXTERNAL_MEDIA_IS_ULAW ? Buffer.from(mu) : mulaw160ToSlin16Rtp640(mu);
        this._vapiLastRtpMu = Buffer.from(payload);
        const pkt = buildRtpPacketWithPt(payload, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
        this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
        this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
        try {
          this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
        } catch (e) {
          debug('rtp send error', e.message);
        }
        return;
      }
      if (this.outMuLawQueue.length > 0) {
        const maxWait = Math.max(0, Math.min(15, Number(process.env.VAPI_PARTIAL_FRAME_WAIT_TICKS || 4)));
        this._vapiPartialWaitTicks = (this._vapiPartialWaitTicks || 0) + 1;
        if (this._vapiPartialWaitTicks <= maxWait) {
          this._vapiLineBusy = true;
          this._vapiPlaybackSilenceTicks = 0;
          const hold =
            this._vapiLastRtpMu &&
            this._vapiLastRtpMu.length === (ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES)
              ? this._vapiLastRtpMu
              : Buffer.alloc(
                  ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
                  ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
                );
          const pkt = buildRtpPacketWithPt(hold, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
          this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
          this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
          try {
            this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
          } catch (e) {
            debug('rtp send error', e.message);
          }
          return;
        }
        this._vapiPartialWaitTicks = 0;
        const padMu = Buffer.alloc(FRAME_SAMPLES - this.outMuLawQueue.length, 0xff);
        const mu = Buffer.concat([this.outMuLawQueue, padMu]);
        this.outMuLawQueue = Buffer.alloc(0);
        this._vapiLineBusy = true;
        this._vapiPlaybackSilenceTicks = 0;
        const payload = ARI_EXTERNAL_MEDIA_IS_ULAW ? Buffer.from(mu) : mulaw160ToSlin16Rtp640(mu);
        this._vapiLastRtpMu = Buffer.from(payload);
        const pkt = buildRtpPacketWithPt(payload, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
        this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
        this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
        try {
          this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
        } catch (e) {
          debug('rtp send error', e.message);
        }
        return;
      }
      const releaseTicks = Math.max(
        3,
        Math.min(50, Number(process.env.VAPI_LINE_BUSY_RELEASE_TICKS || 12))
      );
      if (this._vapiLineBusy) {
        this._vapiPlaybackSilenceTicks = (this._vapiPlaybackSilenceTicks || 0) + 1;
        if (this._vapiPlaybackSilenceTicks >= releaseTicks) {
          this._vapiLineBusy = false;
          this._vapiPlaybackSilenceTicks = 0;
          this._vapiPlayoutPrimed = false;
          try {
            if (this.vapiSess) this.vapiSess.aiSpeaking = false;
          } catch (_) {}
          if (this._vapiMutedAssistantViaControl && this.vapiSess && this.vapiSess.controlUrl) {
            this._vapiMutedAssistantViaControl = false;
            void this.vapiSess.postLiveControl({ type: 'control', control: 'unmute-assistant' });
          }
          debug('[vapi] line idle → uplink to Vapi enabled (half-duplex)');
        }
      }
      const silence = Buffer.alloc(
        ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
        ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
      );
      const pkt = buildRtpPacketWithPt(silence, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
      try {
        this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
      } catch (e) {
        debug('rtp send error', e.message);
      }
      return;
    }

    /* ─── OpenAI: PCM 24 kHz (WS) → slin16 16 kHz RTP ─── */
    const needWsBytes = OPENAI_WS_FRAME_BYTES;

    if (
      this.ai &&
      humanizeVoiceEnabled() &&
      this._humanizeOpenAiSilenceOrRepeatTick(txPt)
    ) {
      return;
    }

      if (this._ff24to16) {
      this._pumpOpenAiFfmpegDown();

      if (this._openaiPcm16RtpAcc.length >= (ARI_EXTERNAL_MEDIA_IS_ULAW ? 320 : SLIN16_RTP_FRAME_BYTES)) {
        this._silenceTicks = 0;
        if (this.ai) this.ai.aiSpeaking = true;
        const need = ARI_EXTERNAL_MEDIA_IS_ULAW ? 320 : SLIN16_RTP_FRAME_BYTES;
        const slin = this._openaiPcm16RtpAcc.subarray(0, need);
        this._openaiPcm16RtpAcc = Buffer.from(this._openaiPcm16RtpAcc.subarray(need));
        this._humanizeSendVoiceSlin16(slin, txPt, false);
        return;
      }

      const starved =
        this.outPcm24Queue.length < needWsBytes &&
        this._openaiPcm16RtpAcc.length < (ARI_EXTERNAL_MEDIA_IS_ULAW ? 320 : SLIN16_RTP_FRAME_BYTES);
      if (starved) {
        if (
          this._ff24to16 &&
          !this._sessionFfmpegDisabled &&
          this.outPcm24Queue.length > 0 &&
          this.outPcm24Queue.length < needWsBytes
        ) {
          this._flushOpenAiPcm24TailToFfmpeg();
          this._silenceTicks = 0;
          if (this.ai) this.ai.aiSpeaking = true;
          const silencePad = Buffer.alloc(
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
            ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
          );
          const pktPad = buildRtpPacketWithPt(silencePad, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
          this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
          this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
          try {
            this.rtpSocket.send(pktPad, this.remoteRtp.port, this.remoteRtp.address);
          } catch (e) {
            debug('rtp silence send err', e.message);
          }
          return;
        }
        if (this.ai && this.ai.aiSpeaking) {
          this._silenceTicks = (this._silenceTicks || 0) + 1;
          if (this._silenceTicks >= 3) {
            this._flushOpenAiPcm24TailToFfmpeg();
            this.ai.aiSpeaking = false;
            this._silenceTicks = 0;
            if (!this.ai.responseInProgress) this._humanizeReset();
            else this._humanizePrespeechUntilMs = null;
            debug('[ai] finished speaking (RTP) → listening to caller');
          }
        }
        const silence = Buffer.alloc(
          ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
          ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
        );
        const pkt = buildRtpPacketWithPt(silence, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
        this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
        this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
        try {
          this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
        } catch (e) {
          debug('rtp silence send err', e.message);
        }
        return;
      }

      this._silenceTicks = 0;
      if (this.ai) this.ai.aiSpeaking = true;
      const silence = Buffer.alloc(
        ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
        ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
      );
      const pkt = buildRtpPacketWithPt(silence, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
      try {
        this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
      } catch (e) {
        debug('rtp silence send err', e.message);
      }
      return;
    }

    if (this.outPcm24Queue.length > 0 && this.outPcm24Queue.length < needWsBytes) {
      const pad = Buffer.alloc(needWsBytes - this.outPcm24Queue.length);
      const chunk = Buffer.concat([this.outPcm24Queue, pad]);
      this.outPcm24Queue = Buffer.alloc(0);
      const pcm16le = int16ToBufferLE(downsample24kTo16k(bufferLeToInt16(chunk)));
      this._silenceTicks = 0;
      if (this.ai) this.ai.aiSpeaking = true;
      this._humanizeSendVoiceSlin16(pcm16le, txPt, false);
      return;
    }

    if (this.outPcm24Queue.length < needWsBytes) {
      if (this.ai && this.ai.aiSpeaking) {
        this._silenceTicks = (this._silenceTicks || 0) + 1;
        if (this._silenceTicks >= 3) {
          this.ai.aiSpeaking = false;
          this._silenceTicks = 0;
          if (!this.ai.responseInProgress) this._humanizeReset();
          else this._humanizePrespeechUntilMs = null;
          debug('[ai] finished speaking (RTP) → listening to caller');
        }
      }
      const silence = Buffer.alloc(
        ARI_EXTERNAL_MEDIA_IS_ULAW ? 160 : SLIN16_RTP_FRAME_BYTES,
        ARI_EXTERNAL_MEDIA_IS_ULAW ? 0xff : 0
      );
      const pkt = buildRtpPacketWithPt(silence, this.rtpSeq, this.rtpTs, this.rtpSsrc, txPt);
      this.rtpSeq = (this.rtpSeq + 1) & 0xffff;
      this.rtpTs = (this.rtpTs + ARI_RTP_TS_STEP) >>> 0;
      try {
        this.rtpSocket.send(pkt, this.remoteRtp.port, this.remoteRtp.address);
      } catch (e) {
        debug('rtp silence send err', e.message);
      }
      return;
    }
    this._silenceTicks = 0;
    if (this.ai) this.ai.aiSpeaking = true;

    const chunk24 = this.outPcm24Queue.subarray(0, needWsBytes);
    this.outPcm24Queue = Buffer.from(this.outPcm24Queue.subarray(needWsBytes));

    const pcm16le = int16ToBufferLE(downsample24kTo16k(bufferLeToInt16(chunk24)));

    this._humanizeSendVoiceSlin16(pcm16le, txPt, false);
  }

  async destroy(reason) {
    this._sessionDestroyed = true;
    const scoringSnapshot = this._buildCallScoringSnapshot();
    log('[session] teardown', reason || '');
    this._humanizeReset();
    this.rtTimerActive = false;
    if (this._rtpInterval) {
      try {
        clearInterval(this._rtpInterval);
      } catch (_) {}
      this._rtpInterval = null;
    }
    if (this.rtTimer) {
      try {
        clearTimeout(this.rtTimer);
      } catch (_) {}
      this.rtTimer = null;
    }
    if (this._ff16to24) {
      try {
        this._ff16to24.destroy();
      } catch (_) {}
      this._ff16to24 = null;
    }
    if (this._ff24to16) {
      try {
        this._ff24to16.destroy();
      } catch (_) {}
      this._ff24to16 = null;
    }
    if (this._rtpReportTimer) clearInterval(this._rtpReportTimer);
    if (this.ai) this.ai.close();
    if (this.vapiSess) this.vapiSess.close();
    if (this.rtpSocket) {
      try {
        this.rtpSocket.close();
      } catch (_) {}
    }
    if (this.recIn) {
      this.recIn.end();
      this.recIn = null;
    }
    if (this.recOut) {
      this.recOut.end();
      this.recOut = null;
    }

    try {
      if (this.extChannel) await promisify(this.extChannel.hangup.bind(this.extChannel))();
    } catch (_) {}
    try {
      if (this.bridge) await promisify(this.bridge.destroy.bind(this.bridge))();
    } catch (_) {}
    void finalizeCallScoring(scoringSnapshot).catch((e) => log('[scoring] async error', e.message || e));
  }
}

/* ---------------------- Post-call scoring & CRM ---------------------- */

function callScoringDataDir() {
  const base = process.env.DATA_DIR || path.join(__dirname, 'data');
  const d = path.join(base, 'call-scoring');
  fs.mkdirSync(d, { recursive: true });
  return d;
}

function callScoringAggregatePath() {
  return path.join(callScoringDataDir(), 'aggregate.json');
}

function callScoringBadExamplesPath() {
  return path.join(callScoringDataDir(), 'bad-examples.jsonl');
}

function loadCallScoringAggregate() {
  const p = callScoringAggregatePath();
  try {
    const j = JSON.parse(fs.readFileSync(p, 'utf8'));
    if (j && typeof j === 'object') return j;
  } catch (_) {}
  return {
    totalCalls: 0,
    scoredCalls: 0,
    sumScore: 0,
    sumDurationSec: 0,
    callsWithFallback: 0
  };
}

function saveCallScoringAggregate(agg) {
  fs.writeFileSync(callScoringAggregatePath(), JSON.stringify(agg, null, 2), 'utf8');
}

function appendBadCallExampleLine(obj) {
  fs.appendFileSync(callScoringBadExamplesPath(), JSON.stringify(obj) + '\n', 'utf8');
}

function callScoringPromptTuningPath() {
  return path.join(callScoringDataDir(), 'prompt-tuning.jsonl');
}

function appendPromptTuningLine(obj) {
  fs.appendFileSync(callScoringPromptTuningPath(), JSON.stringify(obj) + '\n', 'utf8');
}

function scoringClamp1to10(v, def = 5) {
  const x = Math.round(Number(v));
  if (!Number.isFinite(x)) return def;
  return Math.max(1, Math.min(10, x));
}

function scoringNormalizeStage(s) {
  const t = String(s || '')
    .toLowerCase()
    .trim();
  if (t === 'greeting' || t === 'need' || t === 'closing') return t;
  if (t.includes('clos')) return 'closing';
  if (t.includes('need') || t.includes('discover') || t.includes('выяв')) return 'need';
  return 'greeting';
}

function scoringStrArray(a, max = 20) {
  if (!Array.isArray(a)) return [];
  return a.map((x) => String(x || '').trim()).filter(Boolean).slice(0, max);
}

async function postCrmCallResult(payload) {
  const url = (process.env.CRM_CALL_RESULT_URL || '').trim();
  if (!url) {
    debug('[scoring] CRM_CALL_RESULT_URL not set — skip CRM push');
    return;
  }
  const secret = (process.env.CRM_CALL_RESULT_SECRET || '').trim();
  const headers = { 'Content-Type': 'application/json; charset=utf-8' };
  if (secret) headers.Authorization = `Bearer ${secret}`;
  const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(payload) });
  if (!res.ok) {
    const t = await res.text().catch(() => '');
    log('[scoring] CRM POST failed', res.status, t.slice(0, 400));
  } else {
    log('[scoring] CRM POST ok', res.status);
  }
}

async function scoreDialogWithOpenAIChat(dialogText, systemPromptSnapshot) {
  const apiKey = process.env.OPENAI_API_KEY;
  if (!apiKey) throw new Error('no OPENAI_API_KEY');
  const model = (process.env.CALL_SCORING_MODEL || 'gpt-4o-mini').trim();
  const system = `Ты эксперт по оценке телефонных продаж B2C/B2B. Дан полный текст диалога (реплики user и assistant по порядку) и при необходимости системный промпт ассистента — учитывай соответствие промпту и сценарию.

Оцени работу assistant по этапам (целые 1–10):
- greetingScore: приветствие, представление, заход в тему
- needDiscoveryScore: вопросы, выявление потребности/контекста
- clarityScore: ясность формулировок, длина реплик, отсутствие «воды»
- closingScore: попытка закрытия / следующий шаг / прощание по делу

Также:
- score: общая оценка 1–10 (согласуй с подоценками)
- summary: 1–3 предложения на русском
- stageReached: одно из строк "greeting" | "need" | "closing" — на каком этапе по сути остановился разговор (куда дошёл диалог)
- dropReason: кратко, почему разговор не дошёл до «нормального» конца (если дошёл — можно "достигнут логичный исход" или пустая строка)
- closedAttempt: true/false — была ли явная попытка закрытия / записи / финального предложения
- needDetected: true/false — выявлена ли потребность или релевантный контекст клиента
- mistakes: массив коротких строк на русском (типичные ошибки assistant), например "слишком длинные ответы"
- improvements: массив коротких рекомендаций на русском для улучшения промпта/поведения модели

Можешь дублировать подоценки в объекте breakdown с ключами greeting, need, closing, clarity (числа 1–10) — необязательно, если уже заданы *Score поля.

Верни СТРОГО один JSON-объект без markdown.`;
  const sp = String(systemPromptSnapshot || '').trim();
  const user =
    (sp ? `Системный промпт ассистента (контекст):\n${sp}\n\n` : '') +
    `Диалог:\n${dialogText || '(пусто)'}`;
  const res = await fetch('https://api.openai.com/v1/chat/completions', {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${apiKey}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify({
      model,
      temperature: 0.2,
      response_format: { type: 'json_object' },
      messages: [
        { role: 'system', content: system },
        { role: 'user', content: user }
      ]
    })
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = (data.error && data.error.message) || JSON.stringify(data).slice(0, 400);
    throw new Error(`OpenAI chat ${res.status}: ${err}`);
  }
  const raw = data.choices && data.choices[0] && data.choices[0].message && data.choices[0].message.content;
  if (!raw || typeof raw !== 'string') throw new Error('no completion content');
  const parsed = JSON.parse(raw);
  const score = Math.round(Number(parsed.score));
  if (!Number.isFinite(score) || score < 1 || score > 10) throw new Error('invalid score in JSON');
  const br = parsed.breakdown && typeof parsed.breakdown === 'object' ? parsed.breakdown : null;
  const greetingScore = scoringClamp1to10(
    parsed.greetingScore ?? br?.greeting ?? br?.greetingScore,
    scoringClamp1to10(score, 5)
  );
  const needDiscoveryScore = scoringClamp1to10(
    parsed.needDiscoveryScore ?? br?.need ?? br?.needDiscovery ?? br?.needDiscoveryScore,
    scoringClamp1to10(score, 5)
  );
  const clarityScore = scoringClamp1to10(
    parsed.clarityScore ?? br?.clarity ?? br?.clarityScore,
    scoringClamp1to10(score, 5)
  );
  const closingScore = scoringClamp1to10(
    parsed.closingScore ?? br?.closing ?? br?.closingScore,
    scoringClamp1to10(score, 5)
  );
  const stageReached = scoringNormalizeStage(parsed.stageReached);
  const dropReason = String(parsed.dropReason || '').trim().slice(0, 500);
  const mistakes = scoringStrArray(parsed.mistakes);
  const improvements = scoringStrArray(parsed.improvements);
  const closedAttempt =
    parsed.closedAttempt === true ||
    parsed.closed === true ||
    String(parsed.closingAttempt || '').toLowerCase() === 'yes';
  const needDetected =
    parsed.needDetected === true ||
    String(parsed.need_detected || '').toLowerCase() === 'yes';
  return {
    score,
    summary: String(parsed.summary || '').trim() || '(no summary)',
    closedAttempt,
    needDetected,
    greetingScore,
    needDiscoveryScore,
    clarityScore,
    closingScore,
    stageReached,
    dropReason,
    mistakes,
    improvements
  };
}

async function finalizeCallScoring(snap) {
  if ((process.env.ENABLE_CALL_SCORING || '').trim() !== '1') return;
  callScoringDataDir();
  const dialogText = (snap.dialogTurns || []).map((x) => `${x.role}: ${x.text}`).join('\n');
  const durationSec = snap.durationSec || 0;
  const fallbackUsed = (snap.fallbackCount || 0) > 0;
  const bargeInCount = snap.bargeInCount || 0;

  let scored = null;
  try {
    if (!process.env.OPENAI_API_KEY) {
      log('[scoring] skip LLM: OPENAI_API_KEY missing');
    } else if (!dialogText.trim() && durationSec < 3) {
      log('[scoring] skip LLM: empty dialog and very short call');
    } else {
      scored = await scoreDialogWithOpenAIChat(dialogText, snap.systemPromptSnapshot || '');
    }
  } catch (e) {
    log('[scoring] LLM scoring failed', e.message || e);
  }

  const score = scored ? scored.score : null;
  const summary = scored ? scored.summary : 'not_scored';
  const closed = scored ? scored.closedAttempt : false;
  const needDetected = scored ? scored.needDetected : false;
  const breakdown =
    scored != null
      ? {
          greeting: scored.greetingScore,
          need: scored.needDiscoveryScore,
          closing: scored.closingScore,
          clarity: scored.clarityScore
        }
      : null;
  const mistakes = scored ? scored.mistakes : [];
  const improvements = scored ? scored.improvements : [];
  const stageReached = scored ? scored.stageReached : null;
  const dropReason = scored ? scored.dropReason : null;
  const closingScore = scored ? scored.closingScore : null;

  const crmPayload = {
    score,
    summary,
    closed,
    needDetected,
    breakdown,
    mistakes,
    improvements,
    stageReached,
    dropReason,
    fallbackUsed,
    fallbackCount: snap.fallbackCount || 0,
    durationSec,
    bargeInCount,
    channelId: snap.channelId,
    callMode: snap.callMode,
    voiceProvider: snap.voiceProviderEnd,
    dialogLineCount: (snap.dialogTurns || []).length
  };

  if (score != null && score < 5) {
    log('[bad_call] reason=' + String(summary || '').slice(0, 400));
  }

  if (closingScore != null && closingScore < 5) {
    log(
      '[bad_closing] closingScore=' +
        closingScore +
        ' stage=' +
        String(stageReached || '') +
        ' ' +
        String(summary || '').slice(0, 400)
    );
  }

  if (score != null && score < 6) {
    try {
      appendBadCallExampleLine({
        ts: new Date().toISOString(),
        score,
        summary,
        durationSec,
        bargeInCount,
        fallbackCount: snap.fallbackCount,
        breakdown,
        mistakes,
        improvements,
        systemPromptSnapshot: snap.systemPromptSnapshot || '',
        dialog: snap.dialogTurns || []
      });
      log('[scoring] saved bad-example (score<6) →', callScoringBadExamplesPath());
    } catch (e) {
      log('[scoring] bad-example write failed', e.message);
    }
  }

  if (scored && (scored.improvements.length > 0 || scored.score < 6)) {
    try {
      appendPromptTuningLine({
        ts: new Date().toISOString(),
        channelId: snap.channelId,
        score: scored.score,
        closingScore: scored.closingScore,
        stageReached: scored.stageReached,
        systemPrompt: snap.systemPromptSnapshot || '',
        improvements: scored.improvements,
        mistakes: scored.mistakes,
        summary: scored.summary
      });
      log('[scoring] prompt-tuning row →', callScoringPromptTuningPath());
    } catch (e) {
      log('[scoring] prompt-tuning write failed', e.message);
    }
  }

  try {
    await postCrmCallResult(crmPayload);
  } catch (e) {
    log('[scoring] CRM error', e.message);
  }

  try {
    const agg = loadCallScoringAggregate();
    agg.totalCalls = (agg.totalCalls || 0) + 1;
    agg.sumDurationSec = (agg.sumDurationSec || 0) + durationSec;
    if (fallbackUsed) agg.callsWithFallback = (agg.callsWithFallback || 0) + 1;
    if (score != null) {
      agg.scoredCalls = (agg.scoredCalls || 0) + 1;
      agg.sumScore = (agg.sumScore || 0) + score;
    }
    saveCallScoringAggregate(agg);
  } catch (e) {
    log('[scoring] aggregate save failed', e.message);
  }
}

function getCallScoringStats() {
  const agg = loadCallScoringAggregate();
  const n = agg.totalCalls || 0;
  const sn = agg.scoredCalls || 0;
  const avgScore = sn > 0 ? Math.round((agg.sumScore / sn) * 100) / 100 : null;
  const pctFallback = n > 0 ? Math.round(((agg.callsWithFallback || 0) / n) * 10000) / 100 : null;
  const avgDurationSec = n > 0 ? Math.round((agg.sumDurationSec / n) * 100) / 100 : null;
  return {
    totalCalls: n,
    scoredCalls: sn,
    avgScore,
    pctFallback,
    avgDurationSec,
    sumScore: agg.sumScore || 0,
    callsWithFallback: agg.callsWithFallback || 0
  };
}

/* ------------------------------ Main ------------------------------ */

function connectAri(url, user, pass) {
  return new Promise((resolve, reject) => {
    ariClient.connect(url, user, pass, (err, client) => {
      if (err) reject(err);
      else resolve(client);
    });
  });
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function connectAriWithRetry(url, user, pass, attempts, delayMs) {
  let lastErr;
  for (let i = 1; i <= attempts; i++) {
    try {
      return await connectAri(url, user, pass);
    } catch (e) {
      lastErr = e;
      log(`ARI connect attempt ${i}/${attempts} failed:`, e.code || e.message);
      if (i < attempts) await sleep(delayMs);
    }
  }
  throw lastErr;
}

function normalizeDigits(input) {
  if (!input || typeof input !== 'string') return '';
  return input.replace(/\D/g, '');
}

function readBody(req, maxBytes) {
  return new Promise((resolve, reject) => {
    let n = 0;
    const chunks = [];
    req.on('data', (c) => {
      n += c.length;
      if (n > maxBytes) {
        reject(new Error('Body too large'));
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

/**
 * Client IP for security logs. По умолчанию только TCP peer (без доверия к X-Forwarded-For — иначе подделка).
 * За доверенным reverse-proxy: TRUST_X_FORWARDED_FOR=1 — тогда берётся первый hop из X-Forwarded-For.
 */
function httpClientIp(req) {
  if (String(process.env.TRUST_X_FORWARDED_FOR || '').trim() === '1') {
    const xff = req.headers['x-forwarded-for'];
    if (typeof xff === 'string' && xff.trim()) return xff.split(',')[0].trim();
  }
  return req.socket && req.socket.remoteAddress ? String(req.socket.remoteAddress) : 'unknown';
}

function webCallSecretConfigured() {
  return String(process.env.WEB_CALL_SECRET || '').trim().length > 0;
}

function logWebCallAuthSuccess(req) {
  if (webCallSecretConfigured()) log('[security] authorized request from', httpClientIp(req));
}

/**
 * Bearer auth for HTTP API. If WEB_CALL_SECRET is unset/blank — allow (legacy / dev).
 * If set — require `Authorization: Bearer <exact match>`.
 */
function checkAuth(req) {
  const secret = String(process.env.WEB_CALL_SECRET || '').trim();
  if (!secret) return true;
  const auth = req.headers.authorization || '';
  const bearer = auth.startsWith('Bearer ') ? auth.slice(7).trim() : '';
  return bearer === secret;
}

function webCallAuthOk(req) {
  return checkAuth(req);
}

function sendWebCallUnauthorized(res, cors) {
  const headers = {
    ...(cors && typeof cors === 'object' ? cors : {}),
    'Content-Type': 'application/json; charset=utf-8'
  };
  res.writeHead(401, headers);
  res.end(JSON.stringify({ error: 'unauthorized' }));
}

function normalizeSipField(v) {
  if (v == null || typeof v !== 'string') return '';
  let s = v.replace(/\r/g, '').replace(/\ufeff/g, '').trim();
  if (s.length >= 2 && s[0] === s[s.length - 1] && (s[0] === '"' || s[0] === "'")) {
    s = s.slice(1, -1).trim();
  }
  return s;
}

function validateSipLogin(login) {
  if (!login || login.length < 3 || login.length > 64) return false;
  return /^[0-9A-Za-z_.-]+$/.test(login);
}

function dataDir() {
  return process.env.DATA_DIR || path.join(__dirname, 'data');
}

function sipProfilesPath() {
  return process.env.SIP_PROFILES_FILE || path.join(dataDir(), 'sip-profiles.json');
}

function readSipProfiles() {
  const p = sipProfilesPath();
  if (!fs.existsSync(p)) return [];
  try {
    const j = JSON.parse(fs.readFileSync(p, 'utf8'));
    return Array.isArray(j) ? j : [];
  } catch {
    return [];
  }
}

function writeSipProfiles(arr) {
  const p = sipProfilesPath();
  fs.mkdirSync(path.dirname(p), { recursive: true });
  fs.writeFileSync(p, JSON.stringify(arr, null, 2), 'utf8');
}

function getProfileById(id) {
  return readSipProfiles().find((x) => x && x.id === id);
}

function publicProfile(p) {
  return {
    id: p.id,
    label: p.label || '',
    sipHost: p.sipHost,
    sipLogin: p.sipLogin,
    hasPassword: !!(p.sipPassword && String(p.sipPassword).length > 0),
    outboundCallerId: p.outboundCallerId || ''
  };
}

/** FQDN или IPv4 для SIP-сервера (провайдер). */
function validateSipHostInput(raw) {
  const h = normalizeSipField(raw).toLowerCase();
  if (!h || h.length > 253 || h.includes('..')) return null;
  if (/^(\d{1,3}\.){3}\d{1,3}$/.test(h)) {
    const p = h.split('.').map(Number);
    return p.every((x) => x >= 0 && x <= 255) ? h : null;
  }
  if (/^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$/i.test(h)) return h;
  return null;
}

function dockerExec(args) {
  return execFileSync('docker', args, {
    encoding: 'utf8',
    maxBuffer: 4 * 1024 * 1024,
    timeout: 60000,
    windowsHide: true
  });
}

function resolveZadarmaTemplatePath() {
  const candidates = [
    process.env.ZADARMA_FRAGMENT_TEMPLATE,
    path.join(__dirname, 'templates', 'zadarma.fragment.template'),
    path.join(__dirname, '..', 'asterisk', 'zadarma.fragment.template')
  ].filter(Boolean);
  for (const p of candidates) {
    if (fs.existsSync(p)) return p;
  }
  throw new Error('Шаблон zadarma.fragment.template не найден. Проверьте ZADARMA_FRAGMENT_TEMPLATE или папку asterisk/.');
}

/**
 * @param {string|undefined} outboundCallerDigits — только цифры E.164; undefined = взять из OUTBOUND_CALLER_ID (.env)
 */
function writeZadarmaFrag(login, password, zadarmaHost, outboundCallerDigits) {
  const tplPath = resolveZadarmaTemplatePath();
  const outDir = process.env.PJSIP_USER_DIR || path.join(__dirname, 'pjsip-user');
  const host =
    zadarmaHost ||
    validateSipHostInput(process.env.ZADARMA_SIP_HOST || '') ||
    'sip.zadarma.com';
  fs.mkdirSync(outDir, { recursive: true });
  let text = fs.readFileSync(tplPath, 'utf8');
  text = text.split('__SIP_LOGIN__').join(login);
  text = text.split('__SIP_PASSWORD__').join(password);
  text = text.split('__ZADARMA_SIP_HOST__').join(host);
  let cid =
    outboundCallerDigits === undefined
      ? normalizeDigits(process.env.OUTBOUND_CALLER_ID || '')
      : String(outboundCallerDigits || '').replace(/\D/g, '');
  if (outboundCallerDigits !== undefined && cid.length < 10) {
    cid = normalizeDigits(process.env.OUTBOUND_CALLER_ID || '');
  }
  const callerLine =
    cid.length >= 10 && cid.length <= 15 ? `callerid= <${cid}>\n` : '';
  text = text.split('__CALLER_ID_LINE__').join(callerLine);
  fs.writeFileSync(path.join(outDir, 'frag.conf'), text, 'utf8');
}

function pjsipReloadOnly() {
  const container = process.env.ASTERISK_CONTAINER || 'vapi2-asterisk';
  dockerExec(['exec', container, 'asterisk', '-rx', 'pjsip reload']);
  dockerExec(['exec', container, 'sh', '-c', 'sleep 2']);
}

function pjsipShowRegistrations() {
  const container = process.env.ASTERISK_CONTAINER || 'vapi2-asterisk';
  return dockerExec(['exec', container, 'asterisk', '-rx', 'pjsip show registrations']);
}

function registrationStateFromShowRegOutput(regText) {
  if (!regText || typeof regText !== 'string') {
    return { ok: false, registered: false, rejected: false, detail: 'пустой ответ CLI' };
  }
  const rejected = /Rejected/i.test(regText);
  const registered = /Registered/i.test(regText);
  const ok = registered && !rejected;
  return {
    ok,
    registered,
    rejected,
    detail: ok
      ? 'Registered'
      : rejected || /401/i.test(regText)
        ? 'Rejected или 401 — неверный SIP-логин/пароль или неверный сервер (sip.zadarma.com vs pbx.zadarma.com)'
        : 'нет строки Registered — проверьте учётные данные Zadarma'
  };
}

/** @returns {{ ok: true } | { ok: false, detail: string } | { ok: null, dockerError: string }} */
function getLiveRegistrationState() {
  try {
    const txt = pjsipShowRegistrations();
    const s = registrationStateFromShowRegOutput(txt);
    return s.ok ? { ok: true } : { ok: false, detail: s.detail };
  } catch (e) {
    return { ok: null, dockerError: e.message || String(e) };
  }
}

/** После pjsip reload регистрация появляется не сразу — ждём, иначе INVITE уходит без транка. */
async function waitForSipRegistered(maxWaitMs, intervalMs) {
  const deadline = Date.now() + maxWaitMs;
  const step = intervalMs || 800;
  while (Date.now() < deadline) {
    const reg = getLiveRegistrationState();
    if (reg.ok === true) return { ok: true };
    if (reg.ok === null) return reg;
    await sleep(step);
  }
  return { ok: false, detail: 'таймаут ожидания Registered после reload' };
}

function reloadPjsipAndShowReg() {
  pjsipReloadOnly();
  return pjsipShowRegistrations();
}

async function handleSipTest(body, res) {
  const hostRaw =
    body.sipHost || body.zadarmaHost || process.env.ZADARMA_SIP_HOST || 'sip.zadarma.com';
  const zadarmaHost = validateSipHostInput(hostRaw);
  if (!zadarmaHost) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        error:
          'Некорректный SIP-сервер: укажите FQDN (например pbx.zadarma.com) или IPv4.'
      })
    );
    return;
  }
  const login = normalizeSipField(body.sipLogin || body.login || '');
  let password = normalizeSipField(body.sipPassword || body.password || '');
  if (password.includes('\n')) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Пароль не должен содержать перевод строки.' }));
    return;
  }
  if (!validateSipLogin(login)) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        error: 'Логин SIP: 3–64 символа, только буквы, цифры, дефис, подчёркивание, точка (например 564813-102).'
      })
    );
    return;
  }
  if (!password || password.length > 200) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Пароль: 1–200 символов.' }));
    return;
  }

  try {
    writeZadarmaFrag(login, password, zadarmaHost, undefined);
  } catch (e) {
    log('[api/sip-test] write frag failed', e.message);
    res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: e.message }));
    return;
  }

  let regText;
  try {
    regText = reloadPjsipAndShowReg();
  } catch (e) {
    const stderr = e.stderr ? String(e.stderr).trim() : '';
    const dockerErr = [e.message, stderr].filter(Boolean).join(' — ');
    log('[api/sip-test] docker exec failed', dockerErr);
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: false,
        dockerError: dockerErr,
        hint:
          'Не удалось выполнить docker exec (на Windows проверьте Docker Desktop и что контейнер ai-server смонтировал /var/run/docker.sock). Либо скопируйте логин/пароль в .env и выполните: docker compose restart asterisk'
      })
    );
    return;
  }

  const rejected = /Rejected/i.test(regText);
  const registered = /Registered/i.test(regText);
  const ok = registered && !rejected;
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(
    JSON.stringify({
      ok,
      registered,
      rejected,
      zadarmaHost,
      registrationsOutput: regText,
      message: ok
        ? 'Регистрация успешна (Registered). Можно звонить с главной страницы.'
        : 'Всё ещё не Registered — проверьте пароль, хост SIP-сервера или ограничение по IP у провайдера.'
    })
  );
}

async function sipTrunkSnapshot(client) {
  const want = process.env.PJSIP_TRUNK_ENDPOINT || 'zadarma-endpoint';
  try {
    const listAsync = promisify(client.endpoints.list.bind(client.endpoints));
    const eps = await listAsync();
    const ep = (Array.isArray(eps) ? eps : []).find(
      (e) => e && e.technology === 'PJSIP' && e.resource === want
    );
    return {
      trunk: want,
      found: !!ep,
      state: ep && ep.state,
      channel_ids: ep && ep.channel_ids
    };
  } catch (e) {
    return { trunk: want, found: false, error: e.message };
  }
}

async function handleSipProfilesGet(res) {
  const list = readSipProfiles().map(publicProfile);
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ profiles: list }));
}

async function handleSipProfilesPost(body, res) {
  const label = typeof body.label === 'string' ? body.label.trim().slice(0, 120) : '';
  const sipHost = validateSipHostInput(body.sipHost);
  if (!sipHost) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Укажите корректный SIP-сервер (FQDN или IPv4).' }));
    return;
  }
  const sipLogin = normalizeSipField(body.sipLogin || '');
  if (!validateSipLogin(sipLogin)) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        error: 'Логин SIP: 3–64 символа, буквы, цифры, дефис, подчёркивание, точка.'
      })
    );
    return;
  }
  const pwdInBody = Object.prototype.hasOwnProperty.call(body, 'sipPassword');
  let sipPassword = pwdInBody ? normalizeSipField(String(body.sipPassword ?? '')) : '';
  if (sipPassword.includes('\n')) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Пароль не должен содержать перевод строки.' }));
    return;
  }
  const outboundCallerId =
    typeof body.outboundCallerId === 'string' ? body.outboundCallerId.trim().slice(0, 32) : '';
  let id = typeof body.id === 'string' ? body.id.trim() : '';
  const list = readSipProfiles();
  const idx = id ? list.findIndex((x) => x.id === id) : -1;
  if (id && idx < 0) {
    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Профиль с таким id не найден.' }));
    return;
  }

  if (idx >= 0) {
    if (!pwdInBody || sipPassword === '') sipPassword = list[idx].sipPassword || '';
    if (!sipPassword) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'В профиле нет пароля — введите SIP-пароль и сохраните.' }));
      return;
    }
    list[idx] = {
      ...list[idx],
      label: label || list[idx].label || sipLogin,
      sipHost,
      sipLogin,
      sipPassword,
      outboundCallerId: outboundCallerId || list[idx].outboundCallerId || ''
    };
    id = list[idx].id;
  } else {
    if (!sipPassword || sipPassword.length > 200) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Для нового профиля нужен SIP-пароль (1–200 символов).' }));
      return;
    }
    id = crypto.randomUUID();
    list.push({
      id,
      label: label || sipLogin,
      sipHost,
      sipLogin,
      sipPassword,
      outboundCallerId
    });
  }
  writeSipProfiles(list);
  const saved = getProfileById(id);
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: true, profile: publicProfile(saved) }));
}

function handleSipProfilesDelete(profileId, res) {
  if (!profileId) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Нужен id профиля.' }));
    return;
  }
  const list = readSipProfiles().filter((x) => x.id !== profileId);
  writeSipProfiles(list);
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: true }));
}

async function handleOutboundCall(client, body, res) {
  const digits = normalizeDigits(body.number);
  /* 3..15 цифр: разрешаем короткие тестовые номера (100, 8888 эхо Zadarma и т.п.). */
  if (!digits || digits.length < 3 || digits.length > 15) {
    res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        error:
          'Укажите номер от 3 до 15 цифр. ' +
          'Для теста SIP подойдут короткие: 8888 (эхо Zadarma), 100 (инфо), внутренний номер вашей АТС. ' +
          'Боевой звонок — в международном формате, например 380936501751.'
      })
    );
    return;
  }

  let callerIdDigitsForOriginate = normalizeDigits(process.env.OUTBOUND_CALLER_ID || '');
  const profileId = typeof body.profileId === 'string' ? body.profileId.trim() : '';

  if (profileId) {
    const p = getProfileById(profileId);
    if (!p) {
      res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Профиль SIP не найден. Сохраните его на /sip-test.html.' }));
      return;
    }
    const host = validateSipHostInput(p.sipHost);
    if (!host || !validateSipLogin(p.sipLogin)) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'В профиле повреждены sipHost или sipLogin.' }));
      return;
    }
    const pw = normalizeSipField(p.sipPassword || '');
    if (!pw) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'В профиле нет пароля — отредактируйте и сохраните снова.' }));
      return;
    }
    try {
      writeZadarmaFrag(p.sipLogin, pw, host, normalizeDigits(p.outboundCallerId || ''));
      pjsipReloadOnly();
      const regWaitMs = Number(process.env.PJSIP_REG_WAIT_MS || 20000);
      const waited = await waitForSipRegistered(regWaitMs, 600);
      if (waited.ok !== true) {
        log('[api/call] SIP not registered after profile reload', waited.detail || waited.dockerError);
        res.writeHead(409, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(
          JSON.stringify({
            error:
              'После применения профиля SIP ещё не Registered. Подождите и повторите, или проверьте логин/сервер. ' +
              (waited.detail || waited.dockerError || '')
          })
        );
        return;
      }
    } catch (e) {
      log('[api/call] apply profile / pjsip reload failed', e.message);
      res.writeHead(503, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error:
            (e.message || 'docker / pjsip reload') +
            ' — не удалось применить профиль (Docker, контейнер Asterisk).'
        })
      );
      return;
    }
    const pd = normalizeDigits(p.outboundCallerId || '');
    if (pd.length >= 10 && pd.length <= 15) callerIdDigitsForOriginate = pd;
  }

  if (process.env.SKIP_SIP_REGISTRATION_CHECK !== '1') {
    const reg = getLiveRegistrationState();
    if (reg.ok === false) {
      res.writeHead(409, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error:
            'SIP не в статусе Registered — звонок не пойдёт. Проверьте профиль на /sip-test.html или .env. ' +
            reg.detail
        })
      );
      return;
    }
    if (reg.ok === null) {
      res.writeHead(503, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error:
            'Не удалось проверить SIP-регистрацию (docker exec Asterisk). ' + (reg.dockerError || '')
        })
      );
      return;
    }
  }

  let prompt = typeof body.prompt === 'string' ? body.prompt.trim() : '';
  if (prompt.length > 12000) prompt = prompt.slice(0, 12000);
  let greeting = typeof body.greeting === 'string' ? body.greeting.trim() : '';
  if (greeting.length > 4000) greeting = greeting.slice(0, 4000);
  /* Язык разговора: либо из формы, либо дефолт из .env, либо 'ru'. Если код неизвестен —
   * молча падаем в дефолт, чтобы не ронять звонок. */
  const requestedLang = typeof body.language === 'string' ? body.language.trim().toLowerCase() : '';
  const callLanguage = LANG_BY_CODE.has(requestedLang)
    ? requestedLang
    : (process.env.AI_TRANSCRIBE_LANG || 'ru').toLowerCase();

  let callMode = typeof body.callMode === 'string' ? body.callMode.trim().toLowerCase() : '';
  if (!['openai', 'vapi', 'auto', ''].includes(callMode)) callMode = '';
  if (!callMode) callMode = (process.env.CALL_MODE || 'openai').trim().toLowerCase();
  if (!['openai', 'vapi', 'auto'].includes(callMode)) callMode = 'openai';

  let voiceProvider = typeof body.voiceProvider === 'string' ? body.voiceProvider.trim().toLowerCase() : '';
  let vapiAssistantId = typeof body.vapiAssistantId === 'string' ? body.vapiAssistantId.trim() : '';

  if (callMode === 'auto') {
    voiceProvider = 'openai';
    if (!process.env.OPENAI_API_KEY) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Для callMode=auto задайте OPENAI_API_KEY в .env.' }));
      return;
    }
    if (!process.env.VAPI_PRIVATE_KEY) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error: 'Для callMode=auto задайте VAPI_PRIVATE_KEY в .env (fallback на Vapi).'
        })
      );
      return;
    }
    const aidAuto = vapiAssistantId || process.env.VAPI_ASSISTANT_ID || '';
    if (!aidAuto) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error:
            'Для callMode=auto укажите vapiAssistantId или VAPI_ASSISTANT_ID — нужен ассистент для fallback.'
        })
      );
      return;
    }
  } else if (callMode === 'vapi') {
    voiceProvider = 'vapi';
    if (!process.env.VAPI_PRIVATE_KEY) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Для Vapi задайте VAPI_PRIVATE_KEY в .env (Private API key).' }));
      return;
    }
    const aid = vapiAssistantId || process.env.VAPI_ASSISTANT_ID || '';
    if (!aid) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error:
            'Для Vapi укажите ID ассистента: поле на форме или VAPI_ASSISTANT_ID в .env.'
        })
      );
      return;
    }
  } else {
    if (voiceProvider !== 'vapi') voiceProvider = 'openai';
    if (voiceProvider === 'vapi') {
      if (!process.env.VAPI_PRIVATE_KEY) {
        res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: 'Для Vapi задайте VAPI_PRIVATE_KEY в .env (Private API key).' }));
        return;
      }
      const aid = vapiAssistantId || process.env.VAPI_ASSISTANT_ID || '';
      if (!aid) {
        res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(
          JSON.stringify({
            error:
              'Для Vapi укажите ID ассистента: поле на форме или VAPI_ASSISTANT_ID в .env.'
          })
        );
        return;
      }
    } else if (!process.env.OPENAI_API_KEY) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Для режима OpenAI задайте OPENAI_API_KEY в .env.' }));
      return;
    }
  }

  const token = crypto.randomUUID();
  pendingOutbound.set(token, {
    instructions: prompt || null,
    greeting: greeting || null,
    language: callLanguage,
    callMode,
    voiceProvider,
    vapiAssistantId:
      callMode === 'vapi' || callMode === 'auto'
        ? vapiAssistantId || process.env.VAPI_ASSISTANT_ID || null
        : voiceProvider === 'vapi'
          ? vapiAssistantId || process.env.VAPI_ASSISTANT_ID || null
          : null,
    expires: Date.now() + 30 * 60 * 1000
  });

  const endpointName = process.env.PJSIP_TRUNK_ENDPOINT || 'zadarma-endpoint';
  const dialPrefix = (process.env.OUTBOUND_DIAL_PREFIX || '').replace(/\D/g, '');
  const dialDigits = `${dialPrefix}${digits}`;
  const endpointUri = `PJSIP/${dialDigits}@${endpointName}`;
  const zadarmaHostForPai =
    (profileId && getProfileById(profileId) && validateSipHostInput(getProfileById(profileId).sipHost)) ||
    validateSipHostInput(process.env.ZADARMA_SIP_HOST || '') ||
    'pbx.zadarma.com';

  /* Маршрут через dialplan: устанавливаются CallerID и P-Asserted-Identity,
   * на ответ Zadarma канал заходит в Stasis (см. asterisk/extensions.conf). */
  const originateOpts = {
    endpoint: endpointUri,
    context: process.env.OUTBOUND_AI_CONTEXT || 'outbound-ai-stasis',
    extension: dialDigits,
    priority: 1,
    timeout: Number(process.env.ORIGINATE_TIMEOUT_SEC || 120),
    async: process.env.ORIGINATE_ASYNC !== '0',
    formats: process.env.ORIGINATE_FORMATS || 'alaw,ulaw',
    variables: {
      AI_TOKEN: token,
      PAI_NUM: callerIdDigitsForOriginate || '',
      ZADARMA_HOST: zadarmaHostForPai
    }
  };
  if (callerIdDigitsForOriginate.length >= 10 && callerIdDigitsForOriginate.length <= 15) {
    originateOpts.callerId = `"${callerIdDigitsForOriginate}" <${callerIdDigitsForOriginate}>`;
  }

  try {
    const ch = await promisify(client.channels.originate.bind(client.channels))(originateOpts);
    log(
      '[api/call] originate ok',
      'callMode=' + callMode,
      'voice=' + voiceProvider,
      endpointUri,
      '→',
      originateOpts.context + ',' + originateOpts.extension,
      'PAI=',
      callerIdDigitsForOriginate || '(none)',
      'profile=',
      profileId || '(env)',
      'channel=',
      ch && ch.id
    );
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: true,
        channelId: ch && ch.id,
        dialed: dialDigits,
        profileId: profileId || null,
        message:
          'Набор отправлен в Asterisk. После ответа абонента подключится AI. При ошибках SIP смотрите логи vapi2-asterisk.'
      })
    );
  } catch (err) {
    pendingOutbound.delete(token);
    log('[api/call] originate failed', err.message || err);
    res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: err.message || 'Originate failed' }));
  }
}

async function main() {
  const ariUrl = process.env.ARI_URL || 'http://127.0.0.1:8088';
  const ariUser = process.env.ARI_USER || 'aiuser';
  const ariPass = process.env.ARI_PASSWORD || 'change-this-ari-secret';
  const aiRtpExternalHostStr = realtimeAriExternalMediaHost().externalHost;
  const httpPort = Number(process.env.HTTP_PORT || 8765);
  const recordingsDir = process.env.RECORDINGS_DIR || path.join(process.cwd(), 'recordings');
  const ariAttempts = Number(process.env.ARI_CONNECT_ATTEMPTS || 40);
  const ariDelayMs = Number(process.env.ARI_CONNECT_DELAY_MS || 1500);

  log('Booting voice AI bridge');
  log('ARI:', ariUrl, 'user:', ariUser);
  if (audioDebugEnabled()) {
    log(
      '[AUDIO-ARI] AUDIO_DEBUG=1 — теги [AUDIO-IN] [AUDIO-ARI] [AI-WS-IN] [AI-WS-OUT] [RTP-OUT] каждые 2s на активном звонке; первый RTP с seq/pt/ts'
    );
  }
  if (isVoicePipelineMediaEngine()) {
    const pipe = asteriskRtpExternalHostForPipeline();
    log(
      'Media mode: voice_pipeline — ARI externalMedia slin16 →',
      pipe.externalHost,
      '(OpenAI/Vapi RTP disabled on ai-server)'
    );
  } else {
    log(
      'RTP: bind UDP',
      RTP_BIND_MIN + '-' + RTP_BIND_MAX,
      'on 0.0.0.0 reuseAddr/reusePort; ARI external_host=',
      aiRtpExternalHostStr,
      '(fixed wire; AI_RTP_UDP_PORT=',
      String(ARI_REALTIME_MEDIA_UDP_PORT) + ')'
    );
  }

  const sessions = new Map();
  let client = null;
  const ariRetryPauseMs = Number(process.env.ARI_RETRY_PAUSE_MS || 5000);

  function attachStasisHandlers(ari) {
    ari.start(STASIS_APP);
    log('Stasis app registered:', STASIS_APP);

    ari.on('StasisStart', async (event, channel) => {
      if (channel.name.includes('UnicastRTP')) {
        debug('Ignoring UnicastRTP StasisStart', channel.name);
        return;
      }

      const args = event.args || [];
      let instructionsOverride;
      let greetingOverride;
      let languageOverride;
      let voiceProviderOverride = 'openai';
      let vapiAssistantIdOverride;
      let callModeOverride = null;
      let outboundWeb = false;
      const tok = typeof args[0] === 'string' ? args[0].trim() : '';
      /* Входящий DID (Stasis без токена) по умолчанию шёл в OpenAI — без OPENAI_API_KEY сессия сразу падала.
       * Для Vapi на входящих: INBOUND_VOICE_PROVIDER=vapi и ключи в .env (или отдельный ассистент в кабинете без phone в теле inline — см. strip при GET /assistant). */
      const inboundVp = (process.env.INBOUND_VOICE_PROVIDER || '').trim().toLowerCase();
      if (!tok && inboundVp === 'vapi') {
        voiceProviderOverride = 'vapi';
        callModeOverride = 'vapi';
      }

      if (tok && pendingOutbound.has(tok)) {
        const row = pendingOutbound.get(tok);
        pendingOutbound.delete(tok);
        /* Любой исходящий с /api/call — не answer(), даже если токен просрочен. */
        outboundWeb = true;
        const defaultPrompt =
          process.env.AI_SYSTEM_PROMPT ||
          'Ты дружелюбный голосовой ассистент по телефону. Отвечай по-русски, коротко и по делу.';
        if (row && row.expires >= Date.now()) {
          instructionsOverride = row.instructions || defaultPrompt;
          greetingOverride = row.greeting || null;
          languageOverride = row.language || null;
          voiceProviderOverride = row.voiceProvider === 'vapi' ? 'vapi' : 'openai';
          vapiAssistantIdOverride = row.vapiAssistantId || null;
          if (row.callMode === 'openai' || row.callMode === 'vapi' || row.callMode === 'auto') {
            callModeOverride = row.callMode;
          } else if (row.voiceProvider === 'vapi') {
            callModeOverride = 'vapi';
          }
        } else {
          instructionsOverride = defaultPrompt;
        }
      }

      log(
        'Stasis channel',
        channel.id,
        channel.name,
        'state=',
        channel.state,
        'outboundWeb=',
        outboundWeb,
        'callMode=',
        callModeOverride || '(env default)',
        'voiceProvider=',
        voiceProviderOverride,
        'args=',
        args
      );
      audioDbg(
        '[AUDIO-ARI] StasisStart app=',
        STASIS_APP,
        'channel=',
        channel.id,
        'name=',
        channel.name,
        'state=',
        channel.state
      );

      const sess = new VoiceAiCallSession({
        client: ari,
        channel,
        aiRtpHost: aiRtpExternalHostStr,
        recordingsDir,
        instructions: instructionsOverride,
        greeting: greetingOverride,
        language: languageOverride,
        voiceProvider: voiceProviderOverride,
        vapiAssistantId: vapiAssistantIdOverride,
        outboundWeb,
        callMode: callModeOverride
      });

      sessions.set(channel.id, sess);

      channel.on('ChannelStateChange', (ev) => {
        const st = ev && ev.channel && ev.channel.state;
        if (st) log('[ari] state', channel.id, st);
      });

      channel.once('ChannelDestroyed', async (ev) => {
        const cause = ev && (ev.cause_txt || ev.cause);
        if (cause) log('[ari] ChannelDestroyed', channel.id, cause);
        const s = sessions.get(channel.id);
        if (s) {
          await s.destroy(typeof cause === 'string' ? cause : 'caller hangup');
          sessions.delete(channel.id);
        }
      });

      try {
        await sess.start();
      } catch (e) {
        log('Session start failed', e);
        try {
          await promisify(channel.hangup.bind(channel))();
        } catch (_) {}
        sessions.delete(channel.id);
      }
    });

    ari.on('StasisEnd', async (_event, channel) => {
      debug('StasisEnd', channel.id);
      const s = sessions.get(channel.id);
      if (!s) return;
      try {
        await s.destroy('stasis end');
      } catch (e) {
        log('[session] destroy on StasisEnd failed', channel.id, e.message || e);
      } finally {
        sessions.delete(channel.id);
      }
    });
  }

  async function connectAriLoop() {
    while (true) {
      try {
        const ari = await connectAriWithRetry(ariUrl, ariUser, ariPass, ariAttempts, ariDelayMs);
        client = ari;
        attachStasisHandlers(ari);
        log('ARI connected');
        return;
      } catch (e) {
        log('ARI unavailable, retry in', ariRetryPauseMs, 'ms:', e.message || e);
        await sleep(ariRetryPauseMs);
      }
    }
  }

  const publicDir = path.join(__dirname, 'public');

  const server = http.createServer(async (req, res) => {
    const host = req.headers.host || 'localhost';
    let url;
    try {
      url = new URL(req.url || '/', `http://${host}`);
    } catch {
      res.writeHead(400);
      res.end();
      return;
    }

    const route = url.pathname;
    const cors = {
      'Access-Control-Allow-Origin': req.headers.origin || '*',
      'Access-Control-Allow-Methods': 'GET, POST, DELETE, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization',
      'Access-Control-Max-Age': '86400'
    };

    if (req.method === 'OPTIONS') {
      res.writeHead(204, cors);
      res.end();
      return;
    }

    try {
      if (route === '/health' && req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(
          JSON.stringify({
            ok: true,
            ariConnected: !!client,
            stasis: STASIS_APP,
            sessions: sessions.size,
            webCall: true
          })
        );
        return;
      }

      if (route === '/api/sip-status' && req.method === 'GET') {
        if (!client) {
          res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(
            JSON.stringify({
              trunk: process.env.PJSIP_TRUNK_ENDPOINT || 'zadarma-endpoint',
              found: false,
              error:
                'ARI ещё не подключён — Asterisk не отвечает на ' +
                (process.env.ARI_URL || '') +
                '. Проверьте логи контейнера vapi2-asterisk.'
            })
          );
          return;
        }
        const snap = await sipTrunkSnapshot(client);
        let registration = null;
        try {
          const txt = pjsipShowRegistrations();
          const s = registrationStateFromShowRegOutput(txt);
          registration = {
            ok: s.ok,
            registered: s.registered,
            rejected: s.rejected,
            detail: s.detail,
            canDial: s.ok
          };
        } catch (e) {
          registration = { ok: null, canDial: null, dockerError: e.message || String(e) };
        }
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(
          JSON.stringify({
            ...snap,
            registration,
            hintRu:
              'Нет гудков при «успешном» запуске с сайта = почти всегда неверный SIP-пароль. В Docker-логах Asterisk: PJSIP_EFAILEDCREDENTIAL или 401. В .env должны быть SIP_LOGIN и SIP_PASSWORD из Zadarma → настройки SIP (не пароль от входа на сайт). Перезапуск: docker compose down && docker compose up --build.'
          })
        );
        return;
      }

      if (route === '/api/call-stats' && req.method === 'GET') {
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        if (!checkAuth(req)) {
          log('[security] unauthorized request from', httpClientIp(req));
          sendWebCallUnauthorized(res, cors);
          return;
        }
        logWebCallAuthSuccess(req);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ ok: true, stats: getCallScoringStats() }));
        return;
      }

      if (route === '/' && req.method === 'GET') {
        const indexPath = path.join(publicDir, 'index.html');
        if (!fs.existsSync(indexPath)) {
          res.writeHead(500, { 'Content-Type': 'text/plain' });
          res.end('public/index.html missing');
          return;
        }
        const html = fs.readFileSync(indexPath, 'utf8');
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(html);
        return;
      }

      if (route === '/sip-test.html' && req.method === 'GET') {
        const p = path.join(publicDir, 'sip-test.html');
        if (!fs.existsSync(p)) {
          res.writeHead(404);
          res.end();
          return;
        }
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(fs.readFileSync(p, 'utf8'));
        return;
      }

      if (route === '/api/sip-test' && req.method === 'POST') {
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        if (!webCallAuthOk(req)) {
          res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
        let raw;
        try {
          raw = await readBody(req, 8192);
        } catch (e) {
          res.writeHead(413, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: e.message }));
          return;
        }
        let body;
        try {
          body = JSON.parse(raw || '{}');
        } catch {
          res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'Invalid JSON' }));
          return;
        }
        await handleSipTest(body, res);
        return;
      }

      if (route === '/api/sip-profiles' && req.method === 'GET') {
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        await handleSipProfilesGet(res);
        return;
      }

      if (route === '/api/languages' && req.method === 'GET') {
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
        const def = (process.env.AI_TRANSCRIBE_LANG || 'ru').toLowerCase();
        res.end(
          JSON.stringify({
            default: LANG_BY_CODE.has(def) ? def : 'ru',
            languages: SUPPORTED_LANGUAGES.map((l) => ({ code: l.code, name: l.name }))
          })
        );
        return;
      }

      if (route === '/api/sip-profiles' && req.method === 'POST') {
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        if (!webCallAuthOk(req)) {
          res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
        let raw;
        try {
          raw = await readBody(req, 16384);
        } catch (e) {
          res.writeHead(413, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: e.message }));
          return;
        }
        let body;
        try {
          body = JSON.parse(raw || '{}');
        } catch {
          res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'Invalid JSON' }));
          return;
        }
        await handleSipProfilesPost(body, res);
        return;
      }

      if (route === '/api/sip-profiles' && req.method === 'DELETE') {
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        if (!webCallAuthOk(req)) {
          res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'Unauthorized' }));
          return;
        }
        const delId = url.searchParams.get('id');
        handleSipProfilesDelete(delId, res);
        return;
      }

      if (route === '/api/call' && req.method === 'POST') {
        Object.assign(cors, { 'Content-Type': 'application/json; charset=utf-8' });
        if (!checkAuth(req)) {
          log('[security] unauthorized request from', httpClientIp(req));
          sendWebCallUnauthorized(res, cors);
          return;
        }
        logWebCallAuthSuccess(req);
        let raw;
        try {
          raw = await readBody(req, 131072);
        } catch (e) {
          res.writeHead(413, { ...cors, 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: e.message }));
          return;
        }
        let body;
        try {
          body = JSON.parse(raw || '{}');
        } catch {
          res.writeHead(400, { ...cors, 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'Неверный JSON' }));
          return;
        }
        res.setHeader('Access-Control-Allow-Origin', cors['Access-Control-Allow-Origin']);
        if (!client) {
          res.writeHead(503, { ...cors, 'Content-Type': 'application/json; charset=utf-8' });
          res.end(
            JSON.stringify({
              error:
                'ARI ещё не готов. Подождите, пока Asterisk полностью запустится, затем повторите звонок.'
            })
          );
          return;
        }
        await handleOutboundCall(client, body, res);
        return;
      }

      res.writeHead(404);
      res.end();
    } catch (e) {
      log('HTTP handler error', e);
      res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: e.message }));
    }
  });

  server.listen(httpPort, '0.0.0.0', () => {
    log('HTTP UI + health on', httpPort, '(откройте http://localhost:' + httpPort + '/)');
    log('ARI подключается в фоне; страницы и /api/sip-test доступны сразу.');
    if (!String(process.env.WEB_CALL_SECRET || '').trim()) {
      log('[security] WEB_CALL_SECRET is not set — API is публичный');
    }
    void connectAriLoop();
  });

  process.on('SIGTERM', () => process.exit(0));
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});

/**
 * Лёгкое подавление стационарного шума по оценке noise floor (без RNNoise).
 * Включение: TELE_SIMPLE_NS=1 (можно вместе с TELE_DSP).
 */

function createSimpleNoiseSuppressorState() {
  return {
    noiseRms: Number(process.env.TELE_SIMPLE_NS_FLOOR_INIT || 450),
    attack: Number(process.env.TELE_SIMPLE_NS_ATTACK || 0.992),
    release: Number(process.env.TELE_SIMPLE_NS_RELEASE || 0.97)
  };
}

/** @param {ReturnType<typeof createSimpleNoiseSuppressorState>} state */
function simpleNoiseSuppressFrame(state, pcm /* Int16Array */) {
  if (!pcm.length) return pcm;
  let sum = 0;
  for (let i = 0; i < pcm.length; i++) sum += pcm[i] * pcm[i];
  const rms = Math.sqrt(sum / pcm.length);
  const thr = state.noiseRms * Number(process.env.TELE_SIMPLE_NS_THRESH_MULT || 2.1);
  const a = rms < thr ? state.attack : state.release;
  state.noiseRms = a * state.noiseRms + (1 - a) * Math.min(rms, state.noiseRms * 3);
  const snr = rms / (state.noiseRms + 40);
  let gain = (snr - 0.85) / 2.8;
  if (gain < 0.12) gain = 0.12;
  if (gain > 1) gain = 1;
  for (let i = 0; i < pcm.length; i++) {
    let s = Math.round(pcm[i] * gain);
    if (s > 32767) s = 32767;
    if (s < -32768) s = -32768;
    pcm[i] = s;
  }
  return pcm;
}

module.exports = { createSimpleNoiseSuppressorState, simpleNoiseSuppressFrame };

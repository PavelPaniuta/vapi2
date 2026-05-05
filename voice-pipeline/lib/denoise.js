'use strict';

/**
 * RNNoise в npm обычно ожидает 48 kHz и файлы — для потока 16 kHz здесь passthrough.
 * DENOISE_ENGINE=ffmpeg-afctd — лёгкое шумоподавление через ffmpeg (если есть в PATH).
 */
function createDenoiseEngine() {
  const mode = (process.env.DENOISE_ENGINE || 'none').toLowerCase();
  if (mode === 'ffmpeg-afctd' || mode === 'ffmpeg') {
    const { spawn } = require('child_process');
    const sampleRate = Number(process.env.PIPELINE_SAMPLE_RATE || 16000);
    return {
      name: mode,
      /** @param {Buffer} pcmS16leMono — произвольная длина, кратна 2 */
      process(pcm) {
        return new Promise((resolve) => {
          if (!pcm.length) return resolve(Buffer.alloc(0));
          const ff = spawn(
            'ffmpeg',
            [
              '-hide_banner',
              '-loglevel',
              'error',
              '-f',
              's16le',
              '-ar',
              String(sampleRate),
              '-ac',
              '1',
              '-i',
              'pipe:0',
              '-af',
              'afftdn=nf=-25',
              '-f',
              's16le',
              '-ar',
              String(sampleRate),
              '-ac',
              '1',
              'pipe:1'
            ],
            { stdio: ['pipe', 'pipe', 'ignore'] }
          );
          const out = [];
          ff.stdout.on('data', (d) => out.push(d));
          ff.on('close', () => resolve(Buffer.concat(out)));
          ff.stdin.write(pcm);
          ff.stdin.end();
        });
      }
    };
  }
  return {
    name: 'none',
    process(pcm) {
      return Promise.resolve(pcm);
    }
  };
}

module.exports = { createDenoiseEngine };

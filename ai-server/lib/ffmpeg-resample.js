/**
 * Low-latency PCM16 mono streaming resample via ffmpeg (libswresample + soxr).
 * Requires ffmpeg in PATH or FFMPEG_PATH.
 */

const { spawn, execFileSync } = require('child_process');

function getFfmpegBin() {
  return process.env.FFMPEG_PATH || 'ffmpeg';
}

function probeFfmpeg() {
  try {
    execFileSync(getFfmpegBin(), ['-hide_banner', '-loglevel', 'error', '-version'], {
      stdio: 'ignore',
      timeout: 8000
    });
    return true;
  } catch {
    return false;
  }
}

/**
 * @param {number} inRate
 * @param {number} outRate
 * @param {(chunk: Buffer) => void} onPcmChunk PCM s16le mono arbitrary-sized chunks
 * @param {{ onFatal?: (info: { code: number|null, signal: NodeJS.Signals|null, stderr: string }) => void }} [options]
 */
class FfmpegPcmResampler {
  constructor(inRate, outRate, onPcmChunk, options = {}) {
    this.onPcmChunk = onPcmChunk;
    this.onFatal =
      typeof options.onFatal === 'function'
        ? options.onFatal
        : null;
    this.destroyed = false;
    const ffmpegBin = getFfmpegBin();
    this.proc = spawn(
      ffmpegBin,
      [
        '-hide_banner',
        '-loglevel',
        'error',
        '-fflags',
        '+nobuffer',
        '-flags',
        'low_delay',
        '-f',
        's16le',
        '-ar',
        String(inRate),
        '-ac',
        '1',
        '-i',
        'pipe:0',
        '-af',
        'aresample=resampler=soxr',
        '-f',
        's16le',
        '-ar',
        String(outRate),
        '-ac',
        '1',
        'pipe:1'
      ],
      { stdio: ['pipe', 'pipe', 'pipe'] }
    );

    let stderrBuf = '';
    this.proc.stderr.on('data', (d) => {
      stderrBuf += d.toString();
      if (stderrBuf.length > 2000) stderrBuf = stderrBuf.slice(-2000);
    });

    this.proc.stdout.on('data', (d) => {
      if (!this.destroyed && this.onPcmChunk) this.onPcmChunk(d);
    });

    this.proc.on('close', (code, signal) => {
      if (!this.destroyed && code !== 0 && this.onFatal) {
        try {
          this.onFatal({
            code,
            signal: signal || null,
            stderr: stderrBuf.slice(-800)
          });
        } catch (_) {}
      }
      if (!this.destroyed && code !== 0 && stderrBuf) {
        console.error(
          new Date().toISOString(),
          '[ffmpeg-resample] process exit',
          code,
          signal || '',
          stderrBuf.slice(-500)
        );
      }
    });

    this.proc.on('error', (err) => {
      if (!this.destroyed) {
        console.error(new Date().toISOString(), '[ffmpeg-resample] spawn error', err.message);
        if (this.onFatal) {
          try {
            this.onFatal({ code: null, signal: null, stderr: err.message });
          } catch (_) {}
        }
      }
    });
  }

  write(buf) {
    if (this.destroyed || !this.proc || !this.proc.stdin.writable) return;
    try {
      this.proc.stdin.write(buf);
    } catch (_) {}
  }

  destroy() {
    this.destroyed = true;
    this.onPcmChunk = null;
    this.onFatal = null;
    try {
      if (this.proc && this.proc.stdin && !this.proc.stdin.destroyed) this.proc.stdin.end();
    } catch (_) {}
    try {
      if (this.proc && !this.proc.killed) this.proc.kill('SIGKILL');
    } catch (_) {}
    this.proc = null;
  }
}

module.exports = { FfmpegPcmResampler, probeFfmpeg, getFfmpegBin };

'use strict';

const { createClient, LiveTranscriptionEvents } = require('@deepgram/sdk');

/**
 * @param {(text: string, isFinal: boolean) => void} onTranscript
 */
function createDeepgramLive(onTranscript) {
  const key = process.env.DEEPGRAM_API_KEY;
  if (!key) return null;

  const sampleRate = Number(process.env.PIPELINE_SAMPLE_RATE || 16000);
  const dg = createClient(key);
  const live = dg.listen.live({
    model: process.env.DEEPGRAM_MODEL || 'nova-2',
    language: process.env.PIPELINE_STT_LANG || 'ru',
    encoding: 'linear16',
    sample_rate: sampleRate,
    channels: 1,
    interim_results: true,
    smart_format: true
  });

  live.on(LiveTranscriptionEvents.Transcript, (data) => {
    const alt = data.channel && data.channel.alternatives && data.channel.alternatives[0];
    const transcript = (alt && alt.transcript) || '';
    if (!transcript) return;
    const isFinal = Boolean(data.is_final);
    onTranscript(transcript, isFinal);
  });

  live.on(LiveTranscriptionEvents.Error, (e) => {
    console.error(new Date().toISOString(), '[deepgram] error', e && e.message ? e.message : e);
  });

  return {
    live,
    send(pcm) {
      try {
        live.send(pcm);
      } catch (e) {
        console.error('[deepgram] send', e.message);
      }
    },
    finalize() {
      try {
        live.finalize();
      } catch (_) {}
    }
  };
}

module.exports = { createDeepgramLive };

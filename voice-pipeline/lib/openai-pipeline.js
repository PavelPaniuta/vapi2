'use strict';

const { spawn } = require('child_process');
const OpenAI = require('openai');

function ffmpegMp3ToPcm16k(mp3Buf) {
  return new Promise((resolve, reject) => {
    const ff = spawn(
      'ffmpeg',
      [
        '-hide_banner',
        '-loglevel',
        'error',
        '-i',
        'pipe:0',
        '-f',
        's16le',
        '-ac',
        '1',
        '-ar',
        '16000',
        'pipe:1'
      ],
      { stdio: ['pipe', 'pipe', 'inherit'] }
    );
    const out = [];
    ff.stdout.on('data', (d) => out.push(d));
    ff.on('close', (code) => {
      if (code !== 0) return reject(new Error('ffmpeg exit ' + code));
      resolve(Buffer.concat(out));
    });
    ff.stdin.write(mp3Buf);
    ff.stdin.end();
  });
}

function createOpenAiPipeline() {
  const apiKey = process.env.OPENAI_API_KEY;
  if (!apiKey) throw new Error('OPENAI_API_KEY is required for voice-pipeline');
  const client = new OpenAI({ apiKey });
  const system =
    process.env.PIPELINE_SYSTEM_PROMPT ||
    process.env.AI_SYSTEM_PROMPT ||
    'Ты голосовой ассистент по телефону. Отвечай кратко по-русски.';
  const llmModel = process.env.PIPELINE_LLM_MODEL || 'gpt-4o-mini';
  const ttsModel = process.env.PIPELINE_TTS_MODEL || 'tts-1';
  const ttsVoice = process.env.PIPELINE_TTS_VOICE || process.env.OPENAI_VOICE || 'alloy';

  return {
    async generateReplyPcm16k(userText) {
      const trimmed = (userText || '').trim();
      if (!trimmed) return { replyText: '', pcm: Buffer.alloc(0) };

      const chat = await client.chat.completions.create({
        model: llmModel,
        messages: [
          { role: 'system', content: system },
          { role: 'user', content: trimmed }
        ],
        max_tokens: 400,
        temperature: Number(process.env.OPENAI_TEMPERATURE || 0.7)
      });
      const replyText = (chat.choices[0] && chat.choices[0].message && chat.choices[0].message.content) || '';
      const t = replyText.trim().slice(0, 4000);
      if (!t) return { replyText: '', pcm: Buffer.alloc(0) };

      const speech = await client.audio.speech.create({
        model: ttsModel,
        voice: ttsVoice,
        input: t,
        response_format: 'mp3'
      });
      const mp3 = Buffer.from(await speech.arrayBuffer());
      const pcm = await ffmpegMp3ToPcm16k(mp3);
      return { replyText: t, pcm };
    }
  };
}

module.exports = { createOpenAiPipeline };

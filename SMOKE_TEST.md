# Смоук-тесты Asterisk ↔ ai-server ↔ OpenAI / Vapi

Перед прогоном: `docker compose up -d --build`, заполненный `.env`, доступный SIP-транк или web-call.

## Окружение

| Проверка | Ожидание |
|----------|-----------|
| Лог старта ai-server | `[audio] AUDIO_RESAMPLE_ENGINE=auto → ffmpeg (soxr)` при установленном ffmpeg в контейнере |
| Без ffmpeg | Строка про `js linear/average`, звонок всё равно возможен |

## Сценарии

### 1. OpenAI Realtime

- В UI/API выбрать провайдер OpenAI, позвонить.
- Услышать приветствие и ответы без ритмичных щелчков.
- С `AI_ALLOW_BARGE_IN=1` — перебить во время речи модели; очередь RTP сбрасывается.

### 2. Vapi, `VAPI_WS_FORMAT=mulaw` (по умолчанию)

- Звонок с `voiceProvider=vapi`, ключ и `VAPI_ASSISTANT_ID`.
- Проверить разборчивость и отсутствие «шипения» из-за фреймов.

### 3. Vapi, `VAPI_WS_FORMAT=pcm16`

- Ресэмплинг 8↔16 kHz через ffmpeg в контейнере.

### 4. Полный дуплекс и перебивание Vapi

- `VAPI_HALF_DUPLEX=0`
- Опционально `VAPI_BARGE_IN=1` — локальный сброс очереди TTS по RMS.
- Если в ответе POST `/call` есть `monitor.controlUrl`, при barge-in уходит `mute-assistant`, после паузы линии — `unmute-assistant` (если не отключено `VAPI_CONTROL_ON_BARGE=0`).

### 5. Метрики

- `METRICS_JSON=1` — каждые ~2 с строка `[metrics] {...}` с `rtpLostSeq`, очередями и флагом `ffmpegSessionOff`.

### 6. SIP → SIP без AI

- Маршрут только Asterisk (диалплан без Stasis на ai-server), не покрывается ai-server.

## Автотесты (локально)

```bash
cd ai-server
npm test
```

Требуется Node ≥ 20 (скрипт запускает `test/rtp-seq.test.js` и `test/simple-ns.test.js`).

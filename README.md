# VoIP + OpenAI Realtime (Asterisk · Zadarma · Docker)

Local MVP: inbound SIP call → Asterisk → ARI external RTP → Node.js → OpenAI Realtime → RTP back to caller.

## Prerequisites

- Docker Desktop (Linux engine running)
- Zadarma SIP account (login / password)
- OpenAI API key with Realtime API access

## Security

Do **not** commit real `.env` files or paste API keys into tickets. If secrets appeared in chat or logs, rotate them in Zadarma and OpenAI.

Copy variables from `.env.example` into a file named `.env` in the project root (Compose reads it automatically for `${VAR}` substitution).

```bash
copy .env.example .env
# Edit .env — set SIP_LOGIN, SIP_PASSWORD, OPENAI_API_KEY, ARI_PASSWORD (same value as you intend for Asterisk ARI user).
```

## Start

```bash
docker compose up --build
```

Expected:

- Asterisk SIP `5060` UDP/TCP, RTP `10000-10100` UDP (narrow range for laptop-friendly Docker; widen if one-way audio).
- AI server HTTP health: `http://localhost:8765/health`
- ARI HTTP on host: `http://localhost:8088` (AI server talks to `http://asterisk:8088` inside the stack).

## Logs & debugging

- Stack logs: `docker compose logs -f asterisk ai-server`
- Extra WebSocket / RTP tracing in Node: set `LOG_DEBUG=1` in `.env`.
- Asterisk CLI (another terminal):

```bash
docker exec -it vapi2-asterisk asterisk -rvvv
```

Useful CLI commands:

```text
pjsip show registrations
pjsip show endpoints
core show channels
ari show status
```

## Registration (Zadarma)

With CLI running:

```text
pjsip show registrations
```

You should see `zadarma-registration` **Registered**. If not:

- Confirm `SIP_LOGIN` / `SIP_PASSWORD` in `.env`.
- Ensure UDP `5060` is reachable from the internet (home NAT must forward SIP + RTP to this machine).
- Zadarma cabinet: SIP trunk pointed at your **public** IP (or use their NAT helper / VPN options per their docs).

## Test call flow

1. Route your Zadarma DID to this SIP trunk / Asterisk endpoint (per Zadarma UI).
2. Dial the DID from a mobile PSTN phone.
3. Asterisk answers, runs `MixMonitor` (WAV in `./recordings`) and enters `Stasis(voice-ai)`.
4. The AI server bridges RTP (μ-law 8 kHz) ↔ PCM16 24 kHz ↔ OpenAI Realtime.

## Example dialplan (already installed)

Inbound (`extensions.conf`):

```text
[from-zadarma]
exten => s,1,Answer()
 same => n,MixMonitor(/var/spool/asterisk/recording/asterisk-in-${UNIQUEID}.wav,b)
 same => n,Stasis(voice-ai)
```

Outbound test (register a softphone against extension `1000` / password `local1000` — lab only):

```text
[from-internal]
exten => _X.,1,Dial(PJSIP/${EXTEN}@zadarma-endpoint,120)
```

Dial a full international number as `EXTEN`.

## Recording outputs

| Location | Content |
|----------|---------|
| `./recordings/asterisk-in-*.wav` | Asterisk `MixMonitor` near-end WAV |
| `./recordings/pcm16-in-*.raw` | Raw PCM16 LE uplink @ 8 kHz (AI server, debug) |
| `./recordings/pcm16-out-*.raw` | Raw PCM16 LE model audio @ 24 kHz before downsample (debug) |

Convert RAW to WAV (example, 8 kHz mono PCM16 LE):

```bash
ffmpeg -f s16le -ar 8000 -ac 1 -i pcm16-in-XXX.raw out.wav
```

## Configuration knobs (`.env`)

| Variable | Purpose |
|----------|---------|
| `AI_SYSTEM_PROMPT` | Sales / support persona for the model |
| `OPENAI_VOICE` | Realtime voice id (default `alloy`) |
| `VAD_THRESHOLD`, `VAD_PREFIX_MS`, `VAD_SILENCE_MS` | Server-side VAD tuning |
| `RTP_PORT_MIN` / `RTP_PORT_MAX` | UDP ports bound inside `ai-server` (must match published UDP range in `docker-compose.yml`) |
| `BARGE_IN_CANCEL` | Set `0` to disable interrupt when caller speaks over the model |

## Troubleshooting one-way or no audio

- Align Asterisk RTP range (`asterisk/rtp.conf`) with Docker published UDP ports.
- Expand Node RTP range and compose UDP mapping together (same numeric window).
- On Windows Docker, very large UDP ranges map slowly; keep ranges modest during development.

## Single-host RTP limitation

The AI server binds one UDP port per active call from `RTP_PORT_MIN`–`RTP_PORT_MAX`. Multiple simultaneous calls need enough free ports in that window and matching Docker publishes.

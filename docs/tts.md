# Text-to-speech (local Piper)

Upstream has **no** TTS surface (probed 2026-12-21: `/audio/speech`
with `tts-1`/`tts-1-hd`/`gpt-4o-mini-tts`/`muse-voice-1.0`/`muse-realtime-voice-1.0`
all 404; hosted `speech`/`tts`/`audio_speech`/`text_to_speech` tools
all 400 unknown). So `/v1/audio/speech` is synthesized **on-box** with
[Piper](https://github.com/rhasspy/piper) — same pattern as the
optional faster-whisper STT fallback.

## Enable

```bash
uv tool install piper-tts   # provides `piper` on PATH
# proxy env: SUB_PROXY_TTS=1 (rebuild/restart to apply)
```

Voices auto-download to `~/.config/muse-sub-proxy/piper-voices/` on
first use (HF `rhasspy/piper-voices`). OpenAI voice names map:
`alloy`/`onyx` → `en_US-lessac-medium`, `nova`/`shimmer`/`fable` →
`en_US-amy-medium`; Piper ids (`en_US-…`) pass through;
`SUB_PROXY_TTS_VOICE` sets the default. Unknown ids 502 honestly
(with the upstream 404 reason).

## API

`POST /v1/audio/speech {model, input, voice, response_format}` →
`mp3|wav|opus|aac|flac` (ffmpeg-converted; unknown formats fall back
to mp3). `speed` is accepted and ignored (Piper has no speed param
wired). Ledgered as `audio/speech` (chars, format, audio_secs, bytes).
Honest **501** when `SUB_PROXY_TTS≠1`, **502** with reason on failure.
Verified live on every listener (the sandbox listener runs a
copied Piper+CPython under `/opt` — its service user can't traverse
`~/.local`).

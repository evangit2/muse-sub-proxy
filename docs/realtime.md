# Realtime voice (WS)

`WS /v1/realtime?model=muse-realtime-voice-1.0` — OpenAI-Realtime-shaped:

- Client: `session.update` (instructions/tools/model — bare function
  defs normalized, `strict` stripped), `input_audio_buffer.append`
  (b64 PCM16), `input_audio_buffer.commit`, `response.create`,
  `conversation.item.create`.
- Server: `session.created` (echoes the **requested** model:
  `gpt-realtime-*`, `gpt-4o-*-transcribe`, …), `session.updated`,
  `conversation.item.created` (transcript), transcription
  delta/completed (`?intent=transcription`), `response.created/done`
  lifecycle, `response.function_call_arguments.done` for tool calls.
- Non-`muse-*` models map to `muse-ember-1.1` internally for audio
  understanding. `POST /v1/realtime/calls` (WebRTC) returns an honest
  **501** — no upstream WebRTC; WS is the supported path.
  `GET /v1/realtime/client_secrets` is a stub for client compatibility.

Limitation: **no spoken audio out** — responses carry transcript text
only (no `response.audio` deltas; upstream has no TTS — see
`docs/tts.md` for local speech synthesis). Ledger: `realtime/transcribe`
rows with tokens + `audio_secs`; ~170 in + ~700–1300 out tokens
(mostly reasoning) per 11s clip at minimal effort.

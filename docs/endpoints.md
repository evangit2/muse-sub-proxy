# Endpoints

All paths are under the proxy origin (`http://127.0.0.1:8920` by default).
Any Bearer token is accepted client-side; the real `LLM|…` key is injected
proxy-side (401 → cached key dropped, re-read once).

## Chat & tools

### `POST /v1/chat/completions`
OpenAI shape, `stream: true/false`. Returns token `usage` plus a
`subscription` quota block per call. Multimodal input (data-URLs only —
upstream fetches nothing): `image_url`/`input_image`,
`video_url`/`input_video`, `input_audio`/`audio_url`, `file`/`input_file`
forwarded upstream. Audio input is unreliable upstream (probed 1/6 runs
heard a tone) — prefer `/v1/audio/transcriptions` or the realtime WS.
With `tools`, calls go through the verbatim bridge; see
`docs/harnesses.md`. `max_output_tokens` defaults to 128000 (the genuine
client's cap); tool-mode default effort is `minimal`.

### `POST /v1/responses`
Native Responses passthrough for text-only and hosted-tool requests.
Requests carrying harness tool defs are translated (Codex shapes,
namespace names, custom `apply_patch`, `tool_choice` normalization) and
hosted tools (`web_search_preview`, `code_interpreter`,
`image_generation`) pass through alongside the mapped namespace; their
output items survive translation. `image_generation` is dropped for LLM
models (upstream 400s it there; use `/v1/images/*` or an image model).
`code_interpreter` mixed with developer functions auto-includes
`code_interpreter_call.outputs`. Translation failure falls back to
passthrough. `assetgen-*`/`sam-3.1` forward the upstream error verbatim.

### `POST /v1/messages` (Anthropic)
Claude Code shape: `system` (string or blocks), `messages` with
`text`/`thinking`/`tool_use`/`tool_result`/`image` blocks, `tools`
(`input_schema`), non-stream + Anthropic streaming events
(`message_start`/`content_block_*`/`message_delta`/`message_stop`).
Base64/url images become real `input_image` parts; thinking blocks are
preserved as context. See `docs/harnesses.md` for the Claude Code battery.

### Catalog & meter
- `GET /v1/models` — live ids; `GET /v1/models/{id}` — single-model shape.
- `GET /v1/usage` — latest quota snapshot; `GET /v1/usage/live` — on-demand
  live refresh (rate-limited/cached); `GET /v1/usage/summary` — ledger
  totals + meter. Details: `docs/usage.md`.

## Media & audio
- Images: `docs/media.md` · 3D: `docs/media.md` · Video: `docs/media.md`
- STT: `POST /v1/audio/transcriptions` (multipart) — see `docs/media.md`
- TTS: `POST /v1/audio/speech` (local Piper) — see `docs/tts.md`
- Realtime WS: `docs/realtime.md` · Search/scrape: `docs/search.md`

## Not served (probed upstream 2026-12-21 — honest errors, never faked)
Standalone `/v1/search|fetch|scrape` **upstream** (404 — the proxy's own
`/v1/search` is backed by hosted search, see `docs/search.md`) ·
`/v1/audio/speech` upstream (404; Piper fills it) · WebRTC
`POST /v1/realtime/calls` (**501**, use WS) · hosted `file_search`,
`computer_use_preview`, `local_shell` (400 not supported).

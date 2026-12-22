# Media: images, video, 3D, transcription

## Images
- `POST /v1/images/generations` — OpenAI shape; `muse-image-1.0` and
  `muse-image-2.0` (2.0 needs ≥512×512), b64 WebP passthrough.
- `POST /v1/images/edits` — JSON with `images:[{image_url}]` (data-URL).
- Or the Responses hosted `image_generation` tool (image top-level
  model only; returns `image_generation_call` with b64 `result`).

## Video
`POST /v1/videos` (Sora shape: `model`, `prompt`, `duration` ≥4s,
`reference_images:[{image_url}]`, async) → poll `GET /v1/videos/{id}` →
download `GET /v1/videos/{id}/content` (mp4). Verified: 4s
image-conditioned clip completed in ~20s (2.6 MB).

## 3D generation
Upstream REST exists (probed 2026-12-21): `POST /v1/3d/generation`
with `{model: assetgen-nano-1.0|pro-1.0, input:{image:{image_url}}}`,
poll `GET /v1/3d/{id}` (`status`/`progress`), download
`GET /v1/3d/{id}/artifacts/{aid}/content` (mesh GLB + thumbnail +
texture PNGs). Async (~20–60s); ledgered via the passthrough.

Gotchas: `input.output`/`formats`/`prompt` params 400 (unknown);
stringified `input` 400s (must be an object). The genuine CLI's
`asset_generation` wrapper does exactly those two wrong things — call
the REST shape directly. `sam-3.1` is catalog-only (no surface found).

## Transcription (STT)
`POST /v1/audio/transcriptions` — OpenAI multipart (`file`,
`model=whisper-1` or any muse LLM id, `response_format=json|text`),
implemented via LLM audio input (upstream voice transcribe is WS-only).
Verified on the JFK test clip, matching the CLI transcript. Optional
local route: `SUB_PROXY_WHISPER=1` uses faster-whisper tiny on-box.
Audio *input* via chat is unreliable upstream (probed 1/6 tone runs
heard) — use this endpoint or the realtime WS (`docs/realtime.md`).

## TTS
See `docs/tts.md` — upstream has no TTS surface; Piper fills it locally.

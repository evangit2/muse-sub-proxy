# muse-sub-proxy

Use your **Muse subscription** (`LLM|…` key) from any OpenAI-compatible
client — OpenCode, Hermes, Claude Code, Codex CLI, or a plain script.
Single-file, stdlib-only Python proxy (no CLI at runtime) talking REST
directly to `https://api.meta.ai/v1`.

```
your tool ──▶ muse-sub-proxy (:8920) ──▶ api.meta.ai
              /v1/*                       /v1/responses
```

## Quick start

You need one Meta API key (`LLM|…`). Get it via one `muse login`; after that
the CLI is unnecessary. The proxy resolves the key from (first hit wins):

1. `MUSE_SUB_API_KEY` env var
2. macOS keychain `ai.meta.dev.credentials` / account `meta`
   (one-time Always-Allow approval)
3. `~/.config/muse-sub-proxy/api_key.txt` (mode `0600`)

```bash
python3 proxy.py                        # 127.0.0.1:8920
curl -s localhost:8920/v1/models
```

Linux service examples:

```ini
# ~/.config/systemd/user/muse-sub-proxy.service
[Service]
ExecStart=/usr/bin/python3 /path/to/proxy.py
Environment=SUB_PROXY_PORT=8920
Environment=SUB_PROXY_HOST=127.0.0.1
Environment=SUB_PROXY_TTS=1          # optional, see docs/tts.md
Restart=always
```

macOS: `cp com.muse-sub-proxy.plist ~/Library/LaunchAgents/ && launchctl load …`

Any Bearer key works client-side (`sk-proxy-dummy`); real quota is enforced
upstream by Meta.

## Models (17 live on this sub)

Chat: `muse-spark-1.1/1.2/1.3` (+ `-contributor`), `muse-ember-1.0`,
`muse-ember-1.1`, `muse-wonder-1.0` (+contributor) · Media:
`muse-image-1.0/2.0`, `muse-video-2.0`, `muse-realtime-voice-1.0`,
`muse-voice-transcribe-1.0` · 3D (generation API only):
`assetgen-nano-1.0`, `assetgen-pro-1.0`; `sam-3.1` is catalog-only.
Full limits/reasoning ladders: [`docs/models.md`](docs/models.md).

## What's served

| Area | Endpoints | Notes |
|---|---|---|
| Chat | `POST /v1/chat/completions` (+SSE), `GET /v1/models`, `GET /v1/models/{id}` | streaming, tool bridge, multimodal in |
| Responses | `POST /v1/responses` | native passthrough + Codex translation; hosted `web_search`/`code_interpreter`/`image_generation` mixed in |
| Anthropic | `POST /v1/messages` | Claude Code shape (tools, thinking, images, streaming) |
| Realtime | `WS /v1/realtime`, `GET /v1/realtime/client_secrets` | voice turns + transcription intents |
| Images | `POST /v1/images/generations`, `/edits` | b64 passthrough |
| Video | `POST /v1/videos`, `GET /v1/videos/{id}[/content]` | async, mp4 download |
| 3D | `POST /v1/3d/generation`, `GET /v1/3d/{id}`, `…/artifacts/{aid}/content` | GLB/thumbnail/texture |
| Audio | `POST /v1/audio/transcriptions`, `POST /v1/audio/speech` | STT via LLM-audio; TTS via local Piper |
| Search/scrape | `GET\|POST /v1/search`, `POST /v1/web/search`, `POST\|GET /v1/web/fetch` (+`/extract`, `/scrape`) | SearXNG / Tavily shapes over hosted search |
| Meter | `GET /v1/usage`, `/v1/usage/live`, `/v1/usage/summary` | ledger + quota snapshots every 5 min |

Details per area: [`docs/endpoints.md`](docs/endpoints.md) ·
[`docs/harnesses.md`](docs/harnesses.md) ·
[`docs/search.md`](docs/search.md) ·
[`docs/media.md`](docs/media.md) ·
[`docs/tts.md`](docs/tts.md) ·
[`docs/realtime.md`](docs/realtime.md) ·
[`docs/usage.md`](docs/usage.md)

## Harnesses

| Harness | How | Status |
|---|---|---|
| OpenCode (here + this machine) | `muse-sub` provider + `websearch.provider=muse-sub` via `opencode-web-providers` plugin | ✅ live |
| Hermes | `providers.muse-sub.base_url`, `SEARXNG_URL=http://127.0.0.1:8920` | ✅ live |
| Claude Code | `ANTHROPIC_BASE_URL=http://127.0.0.1:8920` | ✅ 10/10 tool battery |
| Codex CLI | custom provider `wire_api="responses"` | ✅ exec + Live voice WS |
| Cline / any OpenAI client | chat completions + tool names mapped | ✅ best-effort shapes |

Tool-name mapping table and per-harness caveats:
[`docs/harnesses.md`](docs/harnesses.md).

## Not available (probed, honest 404/400/501 upstream)

Standalone REST search/scrape/embeddings · hosted TTS · WebRTC realtime
calls (501 — use WS) · hosted `file_search`/`computer_use`/`local_shell`
(400) · subscription management (Accounts Center web only).

## Updating / deploys

Three listeners run this file (localhost user service, Tailscale user
service, VM netns system service). Deploy = copy `proxy.py` +
`tools_muse.json` to each and restart; keep them byte-identical.

## Notes & license

MIT — not affiliated with Meta. Subscription use outside the Muse Code CLI
violates Meta's sub terms; you accept that risk. Private measurements
(quota calibration, stretch-guide numbers) were removed 2026-12-16 and
live only in the operator's notes.

Deep dives: [`docs/models.md`](docs/models.md) ·
[`docs/reverse-engineering.md`](docs/reverse-engineering.md) ·
[`docs/session-mechanics.md`](docs/session-mechanics.md)

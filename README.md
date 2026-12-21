# muse-sub-proxy (standalone)

Expose Meta API access through OpenAI-compatible endpoints. **No `muse` CLI anywhere** — pure Python stdlib talking direct REST to `https://api.meta.ai/v1`.

```
External tool (OpenCode/Hermes/etc)     muse-sub-proxy              Meta API
  POST /v1/chat/completions  --->  POST /v1/responses (Bearer LLM|) --->  Muse Spark / Wonder
  OpenAI JSON (+SSE)         <---  output_text translated     <---
```

## Setup

No CLI needed at runtime. You need one Meta API key (`LLM|...`), resolved as:

1. `MUSE_SUB_API_KEY` env var (Linux/portable), or
2. macOS keychain item `ai.meta.dev.credentials` / account `meta` (read via
   `security` CLI — one-time Always-Allow approval), or
3. `~/.config/muse-sub-proxy/api_key.txt` (mode 0600).

Run:

```
python3 proxy.py                        # :8920
SUB_PROXY_PORT=8921 python3 proxy.py    # custom port
curl -s localhost:8920/v1/models
```

LaunchAgent: `cp com.muse-sub-proxy.plist ~/Library/LaunchAgents/ && launchctl load ...`

## Endpoints

- `GET /v1/models` — live ids from Meta (statics are fallback only, so new
  models survive CLI/API updates with no proxy change; Wonder 1.0 ids are
  also in the fallback since 2026-10-12)
- `GET /v1/usage` — latest subscription quota snapshot (see below), persisted
  to `~/.config/muse-sub-proxy/usage.json` after every chat completion
- `POST /v1/chat/completions` — OpenAI chat format, `stream: true/false`.
  Both modes return the token `usage` object; both also carry an extra
  `subscription` block (quota snapshot for that exact call).
  Multimodal input (verified live 2026-12-13): text blocks pass through;
  `image_url`/`input_image`, `video_url`/`input_video`, `input_audio`/`audio_url`, and `file`/`input_file` (data-URLs only —
  upstream fetches nothing) are forwarded as `input_image`/`input_video`
  blocks. Ember reads images (test card `BLUE-42` extracted from pixels)
  and 1s video (`red` identified) via ember-1.0. Audio is deliberately NOT
  forwarded: upstream returns 200 but delivers bytes unreliably (1/6 runs
  heard a test tone, rest reported no audio). Unknown block types are
  dropped; text-only behavior is unchanged when no media blocks present.
- `GET /v1/usage/summary` — accurate token ledger: per-model/call totals
  (input/output/reasoning/cached, image counts + bytes, cost_usd) plus
  the current meter snapshot. Every ledger entry carries its timestamp,
  the last-known meter window/weekly, and cost_usd (ember-1.1 only, from user-verified $0.07/$0.002/$0.35 per
  1M rates; other models omit it rather than guess). Backed by
  append-only `~/.config/muse-sub-proxy/ledger.jsonl` (every request
  logged, including failures with their HTTP status — verified live
  2026-12-13). `GET /v1/usage` is unchanged (latest meter snapshot
  only). Round-the-clock continuity: `snapshots.jsonl` records
  window/weekly % every 5 min (`SUB_PROXY_SNAPSHOT_SECS`) plus a boot
  marker, so meter history exists even with zero traffic.
- `POST /v1/images/generations` — OpenAI shape; `muse-image-1.0` and
  `muse-image-2.0` (2.0 needs >=512x512), b64 WebP passthrough. Verified.
- `POST /v1/images/edits` — OpenAI shape with JSON `images:[{image_url}]`
  (data-URL); `muse-image-2.0` + `1.0` verified live 2026-12-19.
- `POST /v1/videos` — Sora shape (async): `model`, `prompt`, `duration`
  (>=4s), `reference_images:[{image_url}]`. Poll `GET /v1/videos/{id}`,
  download `GET /v1/videos/{id}/content` (mp4). Verified live: 4s
  image-conditioned video completed (~20s) and downloaded (2.6MB mp4).
- `POST /v1/responses` — native passthrough. LLM models (spark/wonder/
  ember) work; `assetgen-nano-1.0`/`pro-1.0` return upstream 400
  "does not support chat completions or responses" and `sam-3.1` 429 —
  probed 2026-12-19: no `/3d`, `/assets`, `/generations` REST surface
  exists upstream (405/404), so 3D stays CLI-tool-only. Proxy forwards
  the upstream error verbatim rather than faking a 3D response.
  Voice: upstream `muse voice transcribe` is WS-only, but the proxy now
  exposes OpenAI `POST /v1/audio/transcriptions` (multipart `file`,
  `model=whisper-1` or any muse LLM id, `response_format=json|text`)
  implemented via LLM audio input — verified live 2026-12-19 on the JFK
  test clip, matching the CLI transcript. Optional local faster-whisper
  route via `SUB_PROXY_WHISPER=1`. `POST /v1/audio/speech` returns an
  honest 501 (no upstream TTS surface; use local piper/espeak).
- `WS /v1/realtime?model=muse-realtime-voice-1.0` — OpenAI-Realtime-shaped
  WebSocket: `session.update`, `input_audio_buffer.append` (b64 PCM16),
  `input_audio_buffer.commit` -> `conversation.item.created` with
  `input_audio.transcript` + `response.done` (text). Verified live
  2026-12-19 streaming JFK clip in 100ms chunks. Limitation: no upstream
  TTS, so responses carry transcript text only, no `response.audio` deltas.
  Harness sessions: `session.update` may carry `instructions` + `tools`;
  tool calls return as `response.function_call_arguments.done` /
  `function_call` output items (chat harness tool bridge unchanged).
  Ledger: `realtime/transcribe` rows with tokens + `audio_secs`;
  `/v1/usage/summary` totals include `audio_secs`. Cost (measured
  2026-12-19): ~170 input + ~700-1300 output (mostly reasoning) tokens
  per 11s clip, ~7s wall; concurrent sessions fine.

## Tool calling (verbatim-definition bridge)

Upstream only accepts the exact tool JSON the genuine client sends:
bare/OpenAI-shaped defs get `403 client_attestation_denied`, but the
verbatim definitions pass (verified live 2026-12-13, including a full
`muse.bash` echo round-trip and opencode end-to-end runs). So this proxy
translates: `POST /v1/chat/completions` with OpenAI `tools` gets the
matching verbatim defs sent upstream (`tools_muse.json` in this repo),
and upstream `function_call` items come back as OpenAI `tool_calls` for
the harness to execute; harness `role: "tool"` results go back as
`function_call_output` items. Unmappable tools in a mixed request are
dropped from the upstream call and named in the ledger (`dropped_tools`),
never faked — the model works with what it sees (shell covers most gaps).

Mapped harness names (verified live 2026-12-13 unless noted):

| Harness | Names → CLI tools |
|---|---|
| opencode | `shell→bash` (`timeout→timeout_ms`, `workdir`, `description`), `read→read_file`, `write→write_file`, `edit→edit_file` (`oldString→find`, `newString→replace`), `glob`/`grep→search` (file-name searches go to `glob`, content searches to `grep`; absolute paths are made relative to the session's working directory), `skill→read_skill` (`name→id`), `subagent→subagent_spawn` (explore/general), `webfetch→web_fetch`, `websearch→web_search` — all verified live 2026-12-20 |
| Claude Code | `Bash`, `Read`, `Write`, `Edit`, `Glob`, `Grep`, `Skill`, `Task`/`Agent`, `WebFetch`, `WebSearch` (arg keys `file_path→path`, `old_string→find`, `new_string→replace`; Glob/Grep/Skill/Task shape-tested offline, not live-run) |
| Hermes Agent | `terminal`, `execute_code`, `read_file`, `write_file`, `patch`, `search_files`, `web_search`, `web_extract`, `memory`, `todo_list`, `skill_view`, `delegate_task` (per-tool arg adapters built from a live Hermes registry dump; verified live 2026-12-20 across gateway, CLI and container installs) |
| Cline | `run_commands→bash`, `read_files→read_file`, `fetch_web_content→web_fetch`, `search_codebase→search` (names per official docs; best-effort, harness-required args validated per call) |
| any | exact CLI names (`read_file`, `web_search`, …) pass through with arg filtering |

Anything else (opencode `question`, Cline `apply_patch`/`editor`/`ask_question`, …) is unmapped. OpenCode's `websearch` also needs a provider chosen once per machine (the consent prompt is auto-cancelled in non-interactive runs, which shows up as "Web search cancelled").
If a mapped call's required harness args can't be reconstructed after
translation, the proxy 400s naming the tool and the missing keys instead
of sending a broken call.
Default reasoning effort in tool mode is `minimal` (upstream default burns
thousands of reasoning tokens before any call); override per request with
`reasoning_effort`. `max_output_tokens` defaults to 128000 when the harness omits it (same as the genuine client; the previous 4K default plus heavy reasoning length-looped on big contexts - verified fixed: 232K input with explicit max effort now completes). Streamed tool responses arrive as one SSE chunk + DONE
(the proxy buffers upstream SSE before replaying).
Every upstream call carries a `prompt_cache_key` (`tbh:main:<uuid>`):
as of 2026-12-13 upstream 500s (`backend_unavailable`) bare ember
requests without one, while identical bodies with any key return 200.
The key is a namespace, not an auth proof — the proxy uses one stable
key per process (plus per-`sub_session` keys), which preserves
cross-request prefix caching (verified: identical repeat served
4724/4821 tokens from cache).

## OpenCode / Hermes example

```json
{
  "$schema": "https://opencode.ai/config.json",
  "provider": {
    "muse-sub": {
      "npm": "@ai-sdk/openai-compatible",
      "name": "Muse Sub",
      "options": { "baseURL": "http://127.0.0.1:8920/v1" },
      "models": {
        "muse-spark-1.2": { "name": "Muse Spark 1.2 (sub)", "limit": { "context": 1048576, "output": 131072 } }
      }
    }
  }
}
```

Hermes: provider entry `muse-sub` with `base_url: http://127.0.0.1:8920/v1`
(set via `hermes config set providers.muse-sub.base_url ...`).

## Muse Wonder (2026-10-12)

`muse-wonder-1.0` + `muse-wonder-1.0-contributor` are live upstream and
pass straight through — no proxy code change was needed beyond adding them
to the static fallback list. Verified live on a $5 sub key: both return
correct completions with a quota snapshot (`WONDER_SMOKE_OK` /
`WONDER_STD_OK`, minimal effort, ~40-46 tokens). Catalog limits: ~1M
context (`1007997`), 128K output, full effort ladder incl `max` on both
variants. No separate "Wonder Full" model id exists upstream on this tier
(`muse-wonder-full-*` guesses all 404) — Full is a subscription
entitlement, not a distinct id, so there is nothing extra to wire.

## Reverse-engineering notes (how we got here)

- Subscription page says "10–50 **prompts** every 5 hours" — weighted user
  prompts, each fanning out into dozens/hundreds of internal model calls.
- The `muse` launcher (`~/.local/bin/muse`, plain bash) contains the whole
  OAuth device flow in cleartext: `https://auth.meta.com` +
  `/oidc/device/authorization/` + `/oidc/device/token/`, public
  `client_id 1031625952748946`. No scopes accepted
  (`invalid_scope` if you try).
- A self-minted device token (`dca:...`) gets `invalid_api_key` on **every**
  `api.meta.ai` path — the raw OAuth token is NOT an API credential.
- `muse login` stores `{"api_key": "LLM|...", "access_token": "dca:..."}`
  in keychain service `ai.meta.dev.credentials`. The `LLM|` key is what
  actually authorizes `/v1/responses` + `/v1/models` (both verified 200).
- The mint endpoint for that key was never found (no exchange paths on either
  host; launcher handles downloads only). So onboarding a fresh machine still
  takes one Meta OAuth login to populate the key — after that the CLI is
  unnecessary: this proxy reads the key and talks REST directly.
- Keychain reads from a new binary trigger one macOS approval prompt;
  grant Always Allow once and `security find-generic-password` works headless.
- `muse serve`/`schema` show the CLI's MSP plane (`session/*`, `turn/*`),
  irrelevant once you go direct REST.
- **Usage: yes, via SSE.** `strings` on `muse-bin-*` shows
  `SubscriptionUsageSnapshot{window, weekly}` /
  `SubscriptionWindowSnapshot{window_duration_mins, used_percent, resets_at}` /
  `SubscriptionWeeklySnapshot{used_percent, resets_at}` sitting next to the
  Responses stream-event structs. MITM (`--base-url` at a logging forwarder +
  one `muse exec`) confirmed: every streamed `POST /v1/responses` ends with
  `event: response.subscription_usage`, e.g.
  `{"subscription":{"tier":"…","weekly":{"resets_at":…,"used_percent":0},
  "window":{"resets_at":…,"used_percent":1,"window_duration_mins":300}}}`.
  `window_duration_mins: 300` = the 5-hour prompt bucket. Trigger = `stream`
  alone — no special headers needed (verified: bare streamed call returns it,
  non-stream never does). The proxy therefore always streams upstream and
  exposes the snapshot per-call + via `GET /v1/usage`.
- Live meter WITHOUT spending: `POST https://api.meta.ai/muse-code/key`
  with body `{"onboard": false}` and the dca: device token as Bearer
  (NOT the LLM| API key) returns the full account record *including a live
  `subs_usage` block* (window/weekly % + resets) — this is the exact call
  `muse usage` makes (verified 2026-12-13 via MITM: the CLI ignores
  endpoint_transport and goes direct). The proxy exposes it as
  `GET /v1/usage/live` (rate-limited, cached between polls) and uses it for
  its 5-minute snapshots, so meter history is real round-the-clock data.
  (Correction of the old note below: a usage endpoint exists, just not
  under `/v1/` and not with the API key.)
  Old note, kept for the record: every `/v1/usage`, `/v1/billing`,
  `/v1/subscription`, `/v1/me`-style guess 404s; response headers carry no
  quota fields. Subscription *management* stays web-only (Accounts Center;
  `/upgrade` opens `accountscenter.meta.com/muse_code/` with an `ep=` tag;
  `/subscription` is retired). Bonus find: `GET https://api.meta.ai/muse-code/models`
  (note: NOT under `/v1/`) returns the model catalog with `muse-code` metadata
  (capabilities, limits, reasoning variants).

## Real session mechanics (MITM'd live sessions)

- One session = one UUID: `prompt_cache_key: tbh:main:<uuid>`, stable across
  prompts (`muse exec --session-id <uuid>` continues headlessly). No other
  endpoints during a run: `GET /muse-code/models` once, then only
  `POST /v1/responses` (streamed).
- Every turn re-sends everything (`store: false`, no `previous_response_id`):
  ~37KB `instructions` + ~33KB workspace-identity reminder + full history
  (user msgs, reasoning items, function_call/outputs, assistant msgs).
- Turn 1 full-price (~23K tokens uncached); turns 2+ ~99% prefix-cached.
  A follow-up prompt in the same session starts 99% cached (23.4/23.6K).
  Two full user prompts (6 turns, ~140K tokens) moved the meter 0 points.
- The meter counts uncached-weighted spend, not prompts: ~$0.06-0.09
  standard per window point. Cached tokens are ~free for quota. The session
  key itself creates no discount — exact byte prefixes do (changing one
  opening line zeroed the hit rate); automatic prefix cache works with or
  without the key.
- Calibration details removed 2026-12-16 (private measurements).
- Reasoning cost per trivial turn: minimal ≈ 40-170 output tokens,
  high ≈ 160-490. Output ($4.25/M) dominates small-call cost.

## Update-survival
`muse` CLI updates cannot break the proxy: it never executes, imports, or
reads version state from the CLI — only the `LLM|` key (keychain/env/file)
and `https://api.meta.ai` REST. Concretely:

- model list is fetched live (`/v1/models`), statics are fallback only;
- SSE parsing ignores unknown events; usage snapshot is optional — a missing
  `response.subscription_usage` degrades to "no quota data", never an error;
  if `response.completed` ever disappears the reply is rebuilt from deltas;
- HTTP 401 drops the cached key and re-reads once (key rotation / re-login
  needs no proxy restart);
- the only future breakage vector is Meta changing the REST contract itself,
  which would break the CLI too and show up immediately as upstream errors.

## Value test

Everyday $5 quota figures removed 2026-12-16 (private measurements).

## Stretch guide (verified measurements, 1.3-standard)

- `reasoning_effort: minimal` ≈ 9x output cut on light work (248→27 out
  tokens, correct answers). Biggest lever on small calls, where output
  ($4.25/M) dominates. Omit for max quality on hard code. Full ladder on
  1.3: minimal/low/medium/high/xhigh/**max** (verified live, `MAX_OK` with
  193 reasoning tokens on trivia); 1.2 tops out at xhigh. `none` and `ultra`
  both rejected upstream.
- `sub_session: <name>` chains follow-ups server-side: only the newest user
  message is re-sent (47 input tokens recalled full context). Pair with
  minimal effort — chained + default effort reasons over stored context and
  can blow output caps (509/512, empty reply).
- Keep prefixes byte-identical across calls (system first, unchanged
  context): prefix cache hits bill ~$0.15/M cached and don't move the quota
  meter (71.8K cached call: no tick).
- Model choice: contributor vs standard tradeoffs (training clause, `max`
  effort standard-only, RPM limits) — see private notes.

---
MIT — not affiliated with Meta. Subscription use outside the Muse Code CLI
violates Meta's sub terms; you accept that risk by running this.

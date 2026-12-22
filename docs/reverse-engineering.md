# Reverse-engineering notes (how we got here)

- Subscription page says "10–50 **prompts** every 5 hours" — weighted user
  prompts, each fanning out into dozens/hundreds of internal model calls.
- The `muse` launcher (`~/.local/bin/muse`, plain bash) contains the whole
  OAuth device flow in cleartext: `https://auth.meta.com` +
  `/oidc/device/authorization/` + `/oidc/device/token/`, public
  `client_id 1031625952748946`. No scopes accepted (`invalid_scope`).
- A self-minted device token (`dca:…`) gets `invalid_api_key` on **every**
  `api.meta.ai` path — the raw OAuth token is NOT an API credential.
- `muse login` stores `{"api_key": "LLM|…", "access_token": "dca:…"}` in the
  keychain service `ai.meta.dev.credentials`. The `LLM|` key authorizes
  `/v1/responses` + `/v1/models` (verified 200).
- The mint endpoint for that key was never found (no exchange paths on
  either host; the launcher handles downloads only). Onboarding a fresh
  machine still takes one Meta OAuth login to populate the key — after
  that the CLI is unnecessary: this proxy reads the key and talks REST.
- Keychain reads from a new binary trigger one macOS approval prompt;
  grant Always Allow once and `security find-generic-password` works headless.
- `muse serve`/`schema` show the CLI's MSP plane (`session/*`, `turn/*`),
  irrelevant once you go direct REST.
- **Usage via SSE:** `strings` on `muse-bin-*` shows
  `SubscriptionUsageSnapshot{window, weekly}` next to the Responses
  stream-event structs. MITM confirmed every streamed
  `POST /v1/responses` ends with `event: response.subscription_usage`.
  `window_duration_mins: 300` = the 5-hour prompt bucket. Trigger =
  `stream` alone (verified; non-stream never returns it). The proxy
  therefore always streams upstream and exposes the snapshot per-call +
  via `GET /v1/usage` (see `docs/usage.md`).
- **Live meter without spending:** `POST https://api.meta.ai/muse-code/key`
  with `{"onboard": false}` and the `dca:` token returns the full account
  record including `subs_usage` — the exact call `muse usage` makes
  (verified via MITM). Exposed as `GET /v1/usage/live`.
- Every `/v1/usage`, `/v1/billing`, `/v1/subscription`, `/v1/me`-style
  guess 404s; response headers carry no quota fields. Subscription
  *management* stays web-only (Accounts Center).
- Bonus find: `GET https://api.meta.ai/muse-code/models` (NOT under
  `/v1/`) returns the model catalog with `muse-code` metadata
  (capabilities, limits, reasoning variants).

## Sniffing a genuine session (2026-12-21)

Point the CLI at a logging forwarder and it reveals its whole wire
shape (`--base-url http://127.0.0.1:<port>`):

- One `GET /muse-code/models`, then only streamed `POST /responses`
  with a single `muse.*` namespace tool block (35 verbatim defs —
  refreshed into `tools_muse.json` from this capture).
- Web search/fetch are **client-executed** via `POST /muse-code/search`
  (not `/v1/*`) — which is why REST guesses 404.
- Image gen is **client-side** `POST /v1/images/generations`
  (hardcoded `muse-image-2.0`, `1536x1024`, `png`, `reasoning_strength: low`).
- 3D is `POST /v1/3d/generation` — but the CLI's own wrapper
  stringifies `input` and sends `output.formats`, both of which
  upstream 400s; the direct shape in `docs/media.md` works.
- One session = one UUID `prompt_cache_key: tbh:main:<uuid>`, stable
  across prompts (`muse exec --session-id` continues headlessly).
  Every turn re-sends everything (`store: false`).

## Update-survival

CLI updates cannot break the proxy: it never executes, imports, or
reads version state from the CLI — only the `LLM|` key and
`api.meta.ai` REST. Model list is fetched live; SSE parsing ignores
unknown events; usage snapshot is optional; HTTP 401 drops the cached
key and re-reads once (rotation needs no restart). The only future
breakage vector is Meta changing the REST contract itself, which
would break the CLI too.

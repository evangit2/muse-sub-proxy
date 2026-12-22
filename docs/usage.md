# Usage meter & ledger

## Endpoints
- `GET /v1/usage` — latest quota snapshot (`{subscription:{tier,window,weekly}}`),
  persisted to `~/.config/muse-sub-proxy/usage.json` after every call.
- `GET /v1/usage/live` — on-demand live refresh via
  `POST https://api.meta.ai/muse-code/key {"onboard":false}` with the
  `dca:` device token (the exact call `muse usage` makes; rate-limited/cached).
- `GET /v1/usage/summary` — ledger totals (per-model input/output/
  reasoning/cached, images+bytes, audio/video secs, cost) + meter.

## Ledger
Append-only JSONL at `~/.config/muse-sub-proxy/ledger.jsonl` — every
request (including failures with HTTP status), stamped with timestamp,
last-known meter window/weekly %, and `cost_usd` for ember-1.1 only
(user-verified $0.07/$0.002/$0.35 per 1M uncached/cached/output; other
models omit cost rather than guess). Non-token endpoints carry flagged
estimates (`cost_est=1`). `snapshots.jsonl` records window/weekly %
every 5 min (`SUB_PROXY_SNAPSHOT_SECS`) + a boot marker, so meter
history exists even with zero traffic.

Where the snapshot comes from: every streamed upstream response ends
with `event: response.subscription_usage` — the proxy always streams
upstream and captures it (missing snapshot degrades gracefully,
never an error). See `docs/reverse-engineering.md`.

## OpenMausBot meter
`openmausbot-muse-meter.py` in this repo feeds the OpenMausBot UI meter
panel from the ledger/snapshots (display-only; the panel never marks
the engine limited from stale proxy numbers).

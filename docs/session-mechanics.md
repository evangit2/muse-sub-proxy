# Real session mechanics (MITM'd live sessions)

- One session = one UUID: `prompt_cache_key: tbh:main:<uuid>`, stable
  across prompts (`muse exec --session-id <uuid>` continues headlessly).
  No other endpoints during a run: `GET /muse-code/models` once, then
  only `POST /v1/responses` (streamed).
- Every turn re-sends everything (`store: false`, no
  `previous_response_id`): ~37KB `instructions` + ~33KB
  workspace-identity reminder + full history (user msgs, reasoning
  items, function_call/outputs, assistant msgs).
- Turn 1 full-price (~23K tokens uncached); turns 2+ ~99%
  prefix-cached. A follow-up in the same session starts 99% cached
  (23.4/23.6K). Two full user prompts (6 turns, ~140K tokens) moved
  the meter 0 points.
- The meter counts uncached-weighted spend, not prompts (~$0.06–0.09
  standard per window point). Cached tokens are ~free for quota. The
  session key itself creates no discount — exact byte prefixes do
  (changing one opening line zeroed the hit rate); automatic prefix
  cache works with or without the key.
- Reasoning cost per trivial turn: minimal ≈ 40–170 output tokens,
  high ≈ 160–490. Output ($4.25/M at Ember rates) dominates small-call
  cost. Calibration details are private (removed 2026-12-16).

## Stretch guide (verified measurements, 1.3-standard)

- `reasoning_effort: minimal` ≈ 9× output cut on light work
  (248→27 output tokens, correct answers). Biggest lever on small
  calls. Omit for max quality on hard code. Full ladder on 1.3:
  minimal/low/medium/high/xhigh/**max** (verified, `MAX_OK`); 1.2 tops
  out at xhigh. `none` and `ultra` are rejected upstream.
- `sub_session: <name>` chains follow-ups server-side: only the newest
  user message is re-sent (47 input tokens recalled full context).
  Pair with minimal effort — chained + default effort reasons over
  stored context and can blow output caps.
- Keep prefixes byte-identical across calls (system first, unchanged
  context): prefix-cache hits bill ~$0.15/M cached and don't move the
  quota meter.
- Model choice (contributor vs standard tradeoffs, `max` standard-only,
  RPM limits): see private operator notes.

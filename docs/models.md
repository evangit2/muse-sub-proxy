# Models

Live list from `GET /v1/models` (upstream-fetched; statics are fallback only,
so new models survive CLI/API updates with no proxy change).

| Family | IDs | Notes |
|---|---|---|
| Spark | `muse-spark-1.1`, `1.2`, `1.3` (+ `-contributor`) | 1M ctx, 128K out; full effort ladder on 1.3 |
| Ember | `muse-ember-1.0`, `1.1` | default workhorse; $0.07/$0.002/$0.35 per 1M (user-verified rates, see `docs/usage.md`) |
| Wonder | `muse-wonder-1.0` (+contributor) | ~1M ctx, 128K out, incl. `max` effort ([details](#muse-wonder)) |
| Image | `muse-image-1.0`, `2.0` | gen + edits; 2.0 needs ≥512×512 |
| Video | `muse-video-2.0` | async; see `docs/media.md` |
| Voice | `muse-realtime-voice-1.0`, `muse-voice-transcribe-1.0` | WS only; see `docs/realtime.md` |
| 3D | `assetgen-nano-1.0`, `assetgen-pro-1.0` | generation API only (`/v1/3d/generation`); 400 on `/v1/responses` |
| Catalog | `sam-3.1` | listed, no usable REST surface (429 on responses) |

<a id="muse-wonder"></a>
## Muse Wonder (2026-10-12)

`muse-wonder-1.0` + `-contributor` are live and pass straight through — no
proxy code change beyond the static fallback list. Verified on a $5 sub
(`WONDER_SMOKE_OK`, ~40 tokens). Catalog limits: ~1M context (`1007997`),
128K output, full effort ladder incl. `max`. No separate "Wonder Full" id
exists (`muse-wonder-full-*` all 404) — Full is an entitlement, not an id.

Reasoning ladders, contributor vs standard tradeoffs, and per-model caps:
see private operator notes (not in this repo).

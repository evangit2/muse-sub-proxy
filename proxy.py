"""
muse-sub-proxy: expose a Meta subscription through OpenAI-compatible APIs.

Standalone: NO `muse` CLI anywhere in the loop. Pure Python + stdlib.

  External tool (OpenCode/Hermes/etc)
    -> POST /v1/chat/completions (OpenAI format) to this proxy
    -> proxied as POST https://api.meta.ai/v1/responses (Bearer LLM| key, stream=true)
    -> translated back to OpenAI chat.completion JSON (+SSE)

Credential: the Meta API key (``LLM|...``) minted by Meta OAuth login,
resolved in this order:
  1. ``MUSE_SUB_API_KEY`` env var (Linux/portable),
  2. macOS keychain item ``ai.meta.dev.credentials`` / account ``meta``
     (read via ``security`` CLI; one-time Always-Allow approval),
  3. ``~/.config/muse-sub-proxy/api_key.txt`` (0600 file fallback).

Onboarding a new machine currently takes one ``muse login`` (or any Meta
OAuth login that populates the keychain item) — the raw device flow only
yields a ``dca:`` token that api.meta.ai rejects, so the proxy does NOT
implement its own login. See README for the full reverse-engineering notes.

Env: SUB_PROXY_PORT (default 8920), SUB_PROXY_HOST (default 127.0.0.1 —
set to the Tailscale IP to serve the tailnet), SUB_PROXY_MODEL (default muse-spark-1.2),
MUSE_SUB_API_KEY.

Endpoints:
  GET  /v1/models          live model ids (upstream, fallback: static list)
  GET  /v1/usage           latest subscription quota snapshot (from chat
                            SSE events and/or live refreshes below)
  GET  /v1/usage/live     on-demand LIVE meter refresh (same
                            POST /muse-code/key call as `muse usage`;
                            rate-limited, cached in between)
  GET  /healthz
  GET  /v1/usage/summary   token ledger totals + meter snapshot
  POST /v1/chat/completions   (stream: true/false; text/image/video/audio/file)
  POST /v1/images/generations (OpenAI shape; muse-image-1.0/2.0)
  POST /v1/images/edits       (OpenAI shape; {images:[{image_url}]} JSON)
  POST /v1/videos             (Sora shape; muse-video-2.0, async)
  GET  /v1/videos/{id}        poll; GET /v1/videos/{id}/content -> mp4
  POST /v1/audio/transcriptions (OpenAI multipart; LLM-audio transcription,
                               optional local faster-whisper via SUB_PROXY_WHISPER=1)
  POST /v1/audio/speech       (501: no upstream TTS surface)
  POST /v1/responses          (native passthrough; assetgen/sam forward
                               upstream errors — no REST 3D surface exists)

 Always-on token tracking (all under ~/.config/muse-sub-proxy/):
  ledger.jsonl     every request (chat + images, success and failure):
                   ts, endpoint, model, input/output/reasoning/cached
                   tokens, finish, latency, meter, image counts/bytes
  snapshots.jsonl  LIVE meter snapshot (window/weekly %) — via /muse-code/key poll, every 5 min
                   (SUB_PROXY_SNAPSHOT_SECS) + one boot marker — history
                   exists even with zero traffic, since the meter only
                   moves when tokens are spent
  usage.json       latest meter snapshot (existing behavior)

Stretch knobs (all opt-in, all verified live):
  ``reasoning_effort`` request field (or SUB_PROXY_EFFORT env): e.g.
  "minimal" cut output ~9x on trivia vs upstream default; "none" is
  rejected upstream. Absent = upstream default (quality-first).
  1.3 also takes low/medium/high/xhigh/max; 1.2 tops out at xhigh
  (max rejected) — verified live against the upstream error strings.
  Wonder 1.0 (standard + contributor) takes the full ladder incl max
  (catalog variants + live minimal-effort smoke test, 2026-10-12).
  ``sub_session`` request field: name a server-side conversation. First call
  sends full history; follow-ups send only the newest user message plus
  previous_response_id (verified: 46 input tokens recalled full context).
  Stateless clients omitting it are unaffected.

Update-survival design (survives `muse` CLI updates untouched):
  - never shells out to, imports, or reads version state from the CLI;
  - model list is fetched live from upstream, never pinned;
  - SSE parsing is tolerant: unknown events ignored, usage snapshot optional,
    completion reconstructed from deltas if `response.completed` is absent;
  - on HTTP 401 the cached key is dropped and re-read once (survives key
    rotation/re-login without a proxy restart).
"""
import json
import os
import subprocess
import threading
import time
import uuid
import http.server
import socketserver
import urllib.request
import urllib.error

PORT = int(os.environ.get("SUB_PROXY_PORT", "8920"))
HOST = os.environ.get("SUB_PROXY_HOST", "127.0.0.1")
MODEL_DEFAULT = os.environ.get("SUB_PROXY_MODEL", "muse-spark-1.2")
UPSTREAM = "https://api.meta.ai/v1"
UA = "muse-sub-proxy/0.2"

MODELS = [m.strip() for m in os.environ.get(
    "SUB_PROXY_MODELS",
    "muse-spark-1.2,muse-spark-1.3,muse-spark-1.2-contributor,"
    "muse-spark-1.3-contributor,muse-wonder-1.0,"
    "muse-wonder-1.0-contributor,muse-ember-1.1,"
    "muse-ember-1.0,muse-image-1.0,muse-image-2.0,muse-video-2.0,"
    "assetgen-nano-1.0,assetgen-pro-1.0,sam-3.1,muse-spark-1.1,"
    "muse-realtime-voice-1.0,muse-voice-transcribe-1.0").split(",") if m.strip()]

CONF_DIR = os.path.expanduser("~/.config/muse-sub-proxy")
USAGE_PATH = os.path.join(CONF_DIR, "usage.json")
LEDGER_PATH = os.path.join(CONF_DIR, "ledger.jsonl")
SNAPSHOT_PATH = os.path.join(CONF_DIR, "snapshots.jsonl")
_usage_lock = threading.Lock()
_ledger_lock = threading.Lock()
_tls = threading.local()


def _timing_fields(out_tokens):
    """True TTFT + streaming TPS from this thread's last upstream SSE read.

    ttft_s: seconds from upstream request send to first non-empty text delta.
    tps: output tokens/sec of the streaming phase (first text -> end);
    falls back to the end-to-end rate when no text delta was seen (e.g.
    pure tool-call turns). Nulls when no SSE read happened on this thread.
    Consumes the stored timing so a later request can never reuse it.
    """
    t = getattr(_tls, "sse_timing", None)
    try:
        del _tls.sse_timing
    except AttributeError:
        pass
    if not t:
        return {"ttft_s": None, "tps": None}
    t_send, t_first, t_end = t
    ttft = round(t_first - t_send, 2) if t_first else None
    tps = None
    if out_tokens and t_first and t_end and t_end > t_first:
        tps = round(out_tokens / (t_end - t_first), 1)
    elif out_tokens and t_end and t_end > t_send:
        tps = round(out_tokens / (t_end - t_send), 1)
    return {"ttft_s": ttft, "tps": tps}

# opt-in server-side conversation chains: sub_session name -> last response id.
# Stateless clients are unaffected; only requests carrying "sub_session" use it.
_sessions = {}
_sessions_lock = threading.Lock()

# One stable cache namespace per proxy process. Upstream 500s ember
# requests with no prompt_cache_key at all; among working options, a
# single stable key best preserves cross-request prefix caching
# (fresh-random keys were observed missing on identical repeats).
PROXY_CACHE_KEY = "tbh:main:" + uuid.uuid4().hex

# Client-controllable reasoning knob: request field "reasoning_effort" or env.
# Upstream default (field absent) = quality-first. "minimal" cut output ~9x
# on trivia (248 -> 27 tokens) with correct answers; "none" is rejected
# upstream, "minimal" is the floor.
EFFORT_DEFAULT = os.environ.get("SUB_PROXY_EFFORT", "").strip()

# Default output budget when the harness doesn't set max_tokens. Matches the
# genuine client's 128000: a small cap (e.g. 4K) plus heavy reasoning turns
# into guaranteed length-loops on big contexts (verified: 4094 reasoning
# tokens, 0 text, "truncated after two continuations" downstream).
# Billed on actual tokens, not the cap, and overridable per request.
try:
    MAX_TOKENS_DEFAULT = int(os.environ.get("SUB_PROXY_MAX_TOKENS", "128000") or 128000)
except ValueError:
    MAX_TOKENS_DEFAULT = 128000

_key_cache = {"key": "", "at": 0}


def get_api_key(fresh=False):
    """Resolve the LLM| key. Cached 60s so keychain isn't hit per request."""
    if not fresh and _key_cache["key"] and time.time() - _key_cache["at"] < 60:
        return _key_cache["key"]
    key = (os.environ.get("MUSE_SUB_API_KEY", "").strip()
           or _keychain_key() or _file_key())
    if not key:
        raise RuntimeError("no API key: set MUSE_SUB_API_KEY, approve the "
                           "keychain item, or write ~/.config/muse-sub-proxy/api_key.txt")
    _key_cache.update(key=key, at=time.time())
    return key


def drop_key_cache():
    _key_cache.update(key="", at=0)


def _keychain_key():
    try:
        raw = subprocess.run(
            ["security", "find-generic-password", "-s", "ai.meta.dev.credentials",
             "-a", "meta", "-w"],
            capture_output=True, text=True, timeout=25)
        if raw.returncode != 0:
            return ""
        return json.loads(raw.stdout).get("api_key", "")
    except Exception:
        return ""


def _file_key():
    try:
        p = os.path.expanduser("~/.config/muse-sub-proxy/api_key.txt")
        with open(p) as f:
            return f.read().strip()
    except OSError:
        return ""


def save_usage(snapshot, model):
    """Persist the latest subscription quota snapshot (best-effort)."""
    try:
        os.makedirs(CONF_DIR, exist_ok=True)
        tmp = USAGE_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"subscription": snapshot, "model": model,
                       "updated_at": int(time.time())}, f)
        os.replace(tmp, USAGE_PATH)
    except OSError:
        pass


def load_usage():
    try:
        with open(USAGE_PATH) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


MUSE_AUTH_PATH = os.path.expanduser("~/.config/muse/auth.json")
LIVE_USAGE_MIN_INTERVAL = int(os.environ.get("SUB_PROXY_USAGE_MIN_INTERVAL", "60") or 60)
_live_usage_lock = threading.Lock()
_live_usage_at = 0


def _dca_token():
    """Device OAuth token from `muse login` (used ONLY for usage polling)."""
    try:
        with open(os.environ.get("MUSE_SUB_AUTH_JSON", MUSE_AUTH_PATH)) as f:
            d = json.load(f)
        return ((d.get("providers") or {}).get("meta") or {}).get("access_token", "") or ""
    except (OSError, ValueError):
        return ""


def refresh_live_usage(force=False):
    """Poll POST /muse-code/key for a live meter snapshot.

    Verified 2026-12-13: this is the same call `muse usage` makes. It takes
    the dca: device token (NOT the LLM| API key), body {"onboard": false}
    (never true — that path is untested), and returns subs_usage with the
    same window/weekly shape as the SSE subscription_usage event. Reads are
    side-effect free: repeated polls return the identical api_key, so this
    never rotates credentials. Rate-limited to one upstream call per
    LIVE_USAGE_MIN_INTERVAL seconds (SUB_PROXY_USAGE_MIN_INTERVAL, default
    60); excess callers get the cached snapshot with cached=true.
    Returns (snapshot_or_None, cached_bool).
    """
    global _live_usage_at
    now = int(time.time())
    with _live_usage_lock:
        if not force and now - _live_usage_at < LIVE_USAGE_MIN_INTERVAL:
            return load_usage(), True
        _live_usage_at = now
    key = _dca_token()
    if not key:
        return load_usage(), True
    try:
        req = urllib.request.Request(
            "https://api.meta.ai/muse-code/key", data=b'{"onboard":false}',
            headers={"Authorization": "Bearer " + key,
                     "x-api-version": "1.0.0",
                     "Content-Type": "application/json",
                     "Accept": "application/json",
                     "User-Agent": UA},
            method="POST")
        with urllib.request.urlopen(req, timeout=30) as r:
            j = json.loads(r.read().decode())
        sub = j.get("subs_usage")
        if not isinstance(sub, dict):
            return load_usage(), True
        prev = load_usage() or {}
        save_usage(sub, prev.get("model", MODEL_DEFAULT))
        return {"subscription": sub, "model": prev.get("model", MODEL_DEFAULT),
                "updated_at": now, "live": True}, False
    except Exception:
        return load_usage(), True


# Official Muse Ember 1.1 API prices in USD per 1M tokens, user-verified
# 2026-12-14. Applied ONLY to ember-1.1 entries; other models get no
# cost_usd (rates unknown - never guess).
EMBER_11_RATES = {"uncached": 0.07, "cached": 0.002, "output": 0.35}
# Per-unit estimates for non-token endpoints (no upstream price list exists;
# these are order-of-magnitude planning numbers, flagged cost_est=1 in ledger):
COST_ESTIMATES = {
    "image_gen_usd_per_image": 0.04,   # muse-image-1.0/2.0, 512px class
    "image_edit_usd_per_image": 0.04,
    "video_usd_per_output_sec": 0.10,  # muse-video-2.0 output seconds
    "audio_transcribe_usd_per_min": 0.006,  # LLM-audio route at ember rates, ~11s clip ~1.2k tok
}
def _cost_for(entry):
    """Return (cost_usd, cost_est_flag). Token cost only for ember-1.1 (user-verified rates)."""
    if entry.get("model") == "muse-ember-1.1" and (entry.get("input_tokens") or entry.get("output_tokens")):
        return None, 0  # computed in log_ledger
    ep = entry.get("endpoint", "")
    if ep == "images/generations" and entry.get("images"):
        return round(int(entry["images"]) * COST_ESTIMATES["image_gen_usd_per_image"], 6), 1
    if ep == "images/edits":
        return COST_ESTIMATES["image_edit_usd_per_image"], 1
    if ep == "videos" and entry.get("video_seconds"):
        return round(float(entry["video_seconds"]) * COST_ESTIMATES["video_usd_per_output_sec"], 6), 1
    if ep in ("audio/transcriptions", "realtime/transcribe") and entry.get("audio_secs"):
        return round(float(entry["audio_secs"]) / 60.0 * COST_ESTIMATES["audio_transcribe_usd_per_min"], 6), 1
    return None, 0


def log_ledger(entry):
    """Append one request record to the JSONL ledger (best-effort).

    Records tokens (input/output/reasoning/cached), finish reason, latency,
    meter percents and image counts. Failures are logged too (http + error,
    zero tokens) so the ledger stays an accurate record of sub usage.
    Every entry is stamped with the last-known meter window/weekly (no
    extra upstream call) and, for ember-1.1 only, cost_usd from
    EMBER_11_RATES — the building blocks for spend prediction later.
    """
    try:
        os.makedirs(CONF_DIR, exist_ok=True)
        entry = dict(entry)
        entry.setdefault("ts", int(time.time()))
        try:
            u = load_usage() or {}
            sub = u.get("subscription", {}) or {}
            entry["meter_window"] = (sub.get("window") or {}).get("used_percent")
            entry["meter_weekly"] = (sub.get("weekly") or {}).get("used_percent")
        except Exception:
            pass
        try:
            if entry.get("model") == "muse-ember-1.1":
                ci = int(entry.get("input_tokens") or 0)
                cc = int(entry.get("cached_tokens") or 0)
                co = int(entry.get("output_tokens") or 0)
                if ci or co:
                    r = EMBER_11_RATES
                    entry["cost_usd"] = round(max(ci - cc, 0) / 1e6 * r["uncached"]
                                             + cc / 1e6 * r["cached"]
                                             + co / 1e6 * r["output"], 6)
        except Exception:
            pass
        try:
            if "cost_usd" not in entry:
                c, est = _cost_for(entry)
                if c is not None:
                    entry["cost_usd"] = c; entry["cost_est"] = est
        except Exception:
            pass
        with _ledger_lock:
            with open(LEDGER_PATH, "a") as f:
                f.write(json.dumps(entry) + "\n")
    except OSError:
        pass


def read_summary():
    """Aggregate the ledger into per-model/call totals + meter snapshot."""
    per_model = {}
    totals = {"calls": 0, "errors": 0, "input_tokens": 0, "output_tokens": 0,
              "reasoning_tokens": 0, "cached_tokens": 0,
              "images": 0, "image_bytes": 0, "audio_secs": 0.0, "video_seconds": 0.0, "cost_usd": 0.0, "cost_est_usd": 0.0}
    first_ts = last_ts = None
    try:
        with open(LEDGER_PATH) as f:
            lines = f.readlines()
    except OSError:
        lines = []
    for line in lines:
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if not isinstance(e, dict):
            continue
        key = "%s/%s" % (e.get("endpoint", "?"), e.get("model", "?"))
        m = per_model.setdefault(key, {"calls": 0, "errors": 0, "input_tokens": 0,
                                       "output_tokens": 0, "reasoning_tokens": 0,
                                       "cached_tokens": 0, "images": 0, "audio_secs": 0.0, "video_seconds": 0.0, "cost_usd": 0.0, "cost_est_usd": 0.0})
        m["calls"] += 1
        totals["calls"] += 1
        ts = e.get("ts")
        if isinstance(ts, int):
            first_ts = ts if first_ts is None else min(first_ts, ts)
            last_ts = ts if last_ts is None else max(last_ts, ts)
        if isinstance(e.get("http"), int) and e["http"] // 100 != 2:
            m["errors"] += 1
            totals["errors"] += 1
            continue
        v = e.get("audio_secs", 0)
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            totals["audio_secs"] = totals.get("audio_secs", 0.0) + float(v)
            m["audio_secs"] = m.get("audio_secs", 0.0) + float(v)
        for k in ("input_tokens", "output_tokens", "reasoning_tokens",
                  "cached_tokens", "images"):
            v = e.get(k, 0)
            if isinstance(v, int):
                m[k] += v
                totals[k] += v
        v = e.get("image_bytes", 0)
        if isinstance(v, int):
            totals["image_bytes"] += v
        if e.get("cost_est"):
            m["cost_est_usd"] = m.get("cost_est_usd", 0.0) + float(e.get("cost_usd") or 0)
            totals["cost_est_usd"] = totals.get("cost_est_usd", 0.0) + float(e.get("cost_usd") or 0)
        if "cost_usd" in e:
            v = e["cost_usd"]
        elif e.get("model") == "muse-ember-1.1":
            # backfill: entries logged before cost tracking existed
            ci = e.get("input_tokens", 0) or 0
            cc = e.get("cached_tokens", 0) or 0
            co = e.get("output_tokens", 0) or 0
            v = (max(ci - cc, 0) / 1e6 * 0.07 + cc / 1e6 * 0.002
                 + co / 1e6 * 0.35) if (ci or co) else 0
        else:
            v = 0
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            m["cost_usd"] = m.get("cost_usd", 0.0) + float(v)
            totals["cost_usd"] = totals.get("cost_usd", 0.0) + float(v)
    return {"ledger_entries": len(lines), "first_ts": first_ts, "last_ts": last_ts,
            "totals": totals, "per_model": per_model, "meter": load_usage()}


def snapshot_once():
    """Append a timestamped meter snapshot (continuity record).

    The meter only moves when tokens are spent (no upstream meter endpoint
    exists), so this runs on a timer to keep a round-the-clock record of
    current window/weekly percents alongside the ledger size.
    """
    try:
        os.makedirs(CONF_DIR, exist_ok=True)
        try:
            with open(LEDGER_PATH) as f:
                n = sum(1 for _ in f)
        except OSError:
            n = 0
        snap, _ = refresh_live_usage()
        with _ledger_lock:
            with open(SNAPSHOT_PATH, "a") as f:
                f.write(json.dumps({"ts": int(time.time()), "meter": snap,
                                    "ledger_entries": n}) + "\n")
    except OSError:
        pass


def snapshot_loop():
    interval = int(os.environ.get("SUB_PROXY_SNAPSHOT_SECS", "300") or 300)
    while True:
        time.sleep(interval)
        snapshot_once()


def _authed_request(url, data=None, stream=False):
    """Build an upstream request. Returns (Request, key_is_fresh)."""
    headers = {"Authorization": "Bearer " + get_api_key(),
               "User-Agent": UA, "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if stream:
        headers["Accept"] = "text/event-stream"
    return urllib.request.Request(url, data=data, headers=headers,
                                  method="GET" if data is None else "POST")


def _read_error(e):
    try:
        return e.code, json.loads(e.read().decode())
    except Exception:
        return getattr(e, "code", 500), {"error": {"message": "http_error"}}


def upstream_stream(path, payload):
    """POST upstream with stream=true. Returns (status, resp_obj, sub_snapshot).

    resp_obj is the `response.completed` object when present, else a minimal
    object rebuilt from text deltas. sub_snapshot is the subscription quota
    dict from `response.subscription_usage`, or None.
    """
    payload = dict(payload, stream=True)
    data = json.dumps(payload).encode()
    try:
        req = _authed_request(UPSTREAM + path, data=data, stream=True)
        resp_obj, sub = _consume_sse(req)
        return 200, resp_obj, sub
    except urllib.error.HTTPError as e:
        if e.code == 401:  # key may have rotated -> re-read once, retry
            drop_key_cache()
            try:
                req = _authed_request(UPSTREAM + path, data=data, stream=True)
                resp_obj, sub = _consume_sse(req)
                return 200, resp_obj, sub
            except urllib.error.HTTPError as e2:
                return _read_error(e2) + (None,)
        return _read_error(e) + (None,)


def _consume_sse(req):
    """Read an SSE stream. Returns (resp_obj, sub_snapshot). Never raises
    on shape changes — unknown events are ignored."""
    resp_obj = None
    sub = None
    deltas = []
    usage = {}
    rid, model = "", ""
    cur_event = None
    t_send = time.time()
    t_first = None
    with urllib.request.urlopen(req, timeout=600) as r:
        for raw_line in r:
            line = raw_line.decode("utf-8", "replace").strip()
            if not line:
                cur_event = None
                continue
            if line.startswith("event:"):
                cur_event = line[6:].strip()
                continue
            if not line.startswith("data:"):
                continue
            data_s = line[5:].strip()
            if data_s == "[DONE]":
                break
            try:
                d = json.loads(data_s)
            except ValueError:
                continue
            if not isinstance(d, dict):
                continue
            etype = d.get("type", cur_event or "")
            if etype == "response.subscription_usage" or "subscription" in d:
                s = d.get("subscription")
                if isinstance(s, dict):
                    sub = s
            elif etype in ("response.completed", "response.incomplete",
                           "response.failed", "response.cancelled"):
                # terminal events all carry the full response object
                if isinstance(d.get("response"), dict):
                    resp_obj = d["response"]
                else:
                    resp_obj = {k: v for k, v in d.items() if k != "type"}
            elif etype in ("response.output_text.delta",):
                delta = d.get("delta", "")
                if isinstance(delta, str):
                    if delta and t_first is None:
                        t_first = time.time()
                    deltas.append(delta)
            # keep id/model hints if completed never arrives
            if not rid and isinstance(d.get("id"), str):
                rid = d["id"]
            if not model and isinstance(d.get("model"), str):
                model = d["model"]
    _tls.sse_timing = (t_send, t_first, time.time())
    if resp_obj is None:
        text = "".join(deltas)
        resp_obj = {"id": rid, "model": model, "usage": usage,
                    "output": [{"type": "message", "content": [
                        {"type": "output_text", "text": text}]}] if text else []}
    return resp_obj, sub


def upstream_get(path):
    try:
        with urllib.request.urlopen(_authed_request(UPSTREAM + path), timeout=30) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        if e.code == 401:
            drop_key_cache()
            try:
                with urllib.request.urlopen(
                        _authed_request(UPSTREAM + path), timeout=30) as r:
                    return r.status, json.loads(r.read().decode())
            except urllib.error.HTTPError as e2:
                return _read_error(e2)
        return _read_error(e)


def openai_content_to_items(content):
    """Translate OpenAI message content to /v1/responses content blocks.

    text -> input_text (verbatim); image_url -> input_image, video_url ->
    input_video, input_audio/audio_url -> input_audio, file/input_file ->
    input_file (data-URLs passed through; upstream fetches nothing, so use
    data: URLs). Audio reliability upstream was flaky 2026-12-13 (1/6 tone
    runs heard) — forwarded now, flagged in ledger as audio_input.
    """
    if isinstance(content, str):
        return [{"type": "input_text", "text": content}] if content.strip() else []
    parts = []
    for p in content or []:
        if not isinstance(p, dict):
            continue
        t = p.get("type", "text")
        if t in ("text", "input_text"):
            if str(p.get("text", "")).strip():
                parts.append({"type": "input_text", "text": p["text"]})
        elif t in ("image_url", "input_image"):
            u = p.get("image_url", "")
            if isinstance(u, dict):
                u = u.get("url", "")
            if isinstance(u, str) and u.strip():
                parts.append({"type": "input_image", "image_url": u})
        elif t in ("video_url", "input_video"):
            u = p.get("video_url", "")
            if isinstance(u, dict):
                u = u.get("url", "")
            if isinstance(u, str) and u.strip():
                parts.append({"type": "input_video", "video_url": u})
        elif t in ("input_audio", "audio_url"):
            u = p.get("audio_url", "") or p.get("input_audio", "")
            if isinstance(u, dict):
                u = u.get("url", "") or u.get("data", "")
            if isinstance(u, str) and u.strip():
                parts.append({"type": "input_audio", "audio_url": u})
        elif t in ("file", "input_file"):
            u = p.get("file", p.get("file_data", ""))
            fn = ""
            if isinstance(u, dict):
                fn, u = u.get("filename", ""), u.get("file_data", "") or u.get("data", "") or u.get("url", "")
            if isinstance(u, str) and u.strip():
                blk = {"type": "input_file", "file_data": u}
                if fn: blk["filename"] = fn
                parts.append(blk)
    return parts


def messages_to_multimodal_items(messages):
    """Message list -> /v1/responses items preserving image blocks.

    Returns [] when no message carries an image part (caller then uses the
    legacy flattened-string path, unchanged).
    """
    items, has_img = [], False
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = m.get("role", "user")
        if role == "system":
            role = "developer"
        parts = openai_content_to_items(m.get("content", ""))
        if any(p.get("type") in ("input_image", "input_video", "input_audio", "input_file") for p in parts):
            has_img = True
        if parts:
            items.append({"type": "message", "role": role, "content": parts})
    return items if has_img else []


def messages_to_input(messages):
    """Flatten OpenAI chat messages to a /responses input string."""
    parts = []
    for m in messages or []:
        role = m.get("role", "user")
        content = m.get("content", "")
        if isinstance(content, list):
            content = "\n".join(p.get("text", "") for p in content
                                if isinstance(p, dict) and p.get("type") == "text")
        if role == "system":
            parts.append("[System Instructions]\n%s\n[End System Instructions]" % content)
        elif role == "assistant":
            parts.append("[Previous assistant message]\n%s" % content)
        else:
            parts.append(str(content))
    return "\n\n".join(p for p in parts if p.strip())


def newest_user_text(messages):
    """Latest user message as plain text (for chained session turns)."""
    for m in reversed(messages or []):
        if m.get("role", "user") == "user":
            content = m.get("content", "")
            if isinstance(content, list):
                content = "\n".join(
                    p.get("text", "") for p in content
                    if isinstance(p, dict) and p.get("type") == "text")
            content = str(content).strip()
            if content:
                return content
    return ""


def response_text(resp):
    """Pull assistant text out of a /responses object."""
    texts = []
    for item in (resp or {}).get("output", []) or []:
        if isinstance(item, dict) and item.get("type") == "message":
            for c in item.get("content", []) or []:
                if isinstance(c, dict) and c.get("type") == "output_text":
                    texts.append(c.get("text", ""))
    return "".join(texts)


TOOLS_MUSE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools_muse.json")


def _load_verbatim_tools():
    try:
        with open(TOOLS_MUSE_PATH) as f:
            ns = json.load(f)
        return {t["name"]: t for t in (ns.get("tools") or [])
                if isinstance(t, dict) and t.get("name")}
    except (OSError, ValueError):
        return {}


VERBATIM_TOOLS = _load_verbatim_tools()

# Harness tool name -> (verbatim CLI tool name, {harness_arg: cli_arg}).
# Only listed tools are offered upstream; anything else is a 400.
# Upstream only accepts the EXACT tool JSON the genuine client sends
# (bare/OpenAI-shaped defs get 403 client_attestation_denied).
HARNESS_MAP = {
    # opencode (verified live end-to-end)
    "shell": ("bash", {}),
    "read": ("read_file", {}),
    "write": ("write_file", {}),
    "edit": ("edit_file", {"oldString": "find", "newString": "replace"}),
    # Hermes Agent (tool names from its registry; arg keys best-effort,
    # passthrough by default so unknown keys survive to the CLI schema)
    "terminal": ("bash", {"command": "command"}),
    "process_manage": ("bash_input", {}),
    "execute_code": ("bash", {"command": "command"}),
    "read_file": ("read_file", {"path": "path"}),
    "write_file": ("write_file", {"path": "path"}),
    "patch": ("edit_file", {"path": "path", "old_string": "find", "new_string": "replace"}),
    "search_files": ("search", {"path": "paths"}),
    "web_search": ("web_search", {}),
    "web_extract": ("web_fetch", {}),
    "vision_analyze": ("read_file", {"path": "path"}),
    "image_generate": ("read_file", {"path": "path"}),
    "skills_list": ("read_skill", {}),
    "skill_view": ("read_skill", {"name": "name"}),
    "skill_manage": ("read_skill", {}),
    "session_search": ("search", {"path": "paths"}),
    "todo_list": ("write_todos", {}),
    "cronjob_manage": ("cron_list", {}),
    "memory": ("read_memory", {}),
    "text_to_speech": ("read_file", {"path": "path"}),
    "clarify": ("read_file", {"path": "path"}),
    "computer_use": ("bash", {"command": "command"}),
    "delegate_task": ("subagent_spawn", {}),
    "browser_exec": ("bash", {"command": "command"}),
    "webfetch": ("web_fetch", {}),
    "websearch": ("web_search", {}),
    # Claude Code (tool names + arg keys verified against official agent SDK docs)
    "Bash": ("bash", {}),
    "Read": ("read_file", {"file_path": "path"}),
    "Write": ("write_file", {"file_path": "path"}),
    "Edit": ("edit_file", {"file_path": "path", "old_string": "find", "new_string": "replace"}),
    "WebFetch": ("web_fetch", {}),
    "WebSearch": ("web_search", {}),
    # OpenMausBot dropped tools (2026-12-14): model was told these exist,
    # proxy silently dropped them, turns stuck on retries. Map to nearest
    # verbatim equivalents; truly unmappable ones (question, subagent,
    # experimental_image_generate) stay dropped but are named in injected
    # instructions so the model stops reaching for them.
    "execute": ("bash", {"script": "command"}),
    "glob": ("search", {"path": "paths"}),
    "grep": ("search", {"path": "paths"}),
    "skill": ("read_skill", {}),
    # Cline (tool names verified against official docs; arg keys best-effort)
    "run_commands": ("bash", {}),
    "read_files": ("read_file", {}),
    "fetch_web_content": ("web_fetch", {}),
    "search_codebase": ("search", {}),
}


def _harness_tool_def(t):
    """Normalize an OpenAI-format tool def to (name, declared-props, required-props)."""
    if not isinstance(t, dict):
        return "", set(), set()
    f = t.get("function") if isinstance(t.get("function"), dict) else t
    if not isinstance(f, dict) or f.get("type", "function") != "function":
        return "", set(), set()
    name = f.get("name", "") or ""
    params = f.get("parameters") or {}
    props = params.get("properties") or {}
    req = params.get("required") or []
    return (name,
            set(props.keys()) if isinstance(props, dict) else set(),
            set(req) if isinstance(req, list) else set())


def map_tools(harness_tools):
    """Map harness tools to verbatim CLI defs.

    Returns (namespace_tools, forward, errors); forward maps the harness
    tool name to {"cli", "props", "to_cli", "to_harness"} and errors lists
    unmappable harness tool names.
    """
    fns, forward, errors = [], {}, []
    for t in harness_tools or []:
        name, props, req = _harness_tool_def(t)
        base = name[5:] if name.startswith("muse.") else name
        entry = HARNESS_MAP.get(base)
        if entry:
            cli_name, argmap = entry
        elif base in VERBATIM_TOOLS:
            cli_name, argmap = base, {}
        else:
            errors.append(name or "?")
            continue
        v = VERBATIM_TOOLS.get(cli_name)
        if v is None:
            errors.append(name or "?")
            continue
        if v not in fns:
            fns.append(v)
        cli_params = (v.get("parameters") or {})
        forward[name] = {"cli": cli_name, "props": props, "req": req,
                         "cli_props": set((cli_params.get("properties") or {}).keys()),
                         "cli_req": set(cli_params.get("required") or []),
                         "to_cli": dict(argmap),
                         "to_harness": {c: h for h, c in argmap.items()}}
    ns = [{"type": "namespace", "name": "muse",
           "description": "Muse Code tool set.", "tools": fns}]
    return ns, forward, errors


def messages_to_items(messages, forward):
    """OpenAI messages (+tool_calls/tool results) -> (instructions, items)."""
    instructions, items = [], []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = m.get("role", "user")
        raw_content = m.get("content", "")
        parts = openai_content_to_items(raw_content)
        content = "\n".join(p.get("text", "") for p in parts if p.get("type") == "input_text")
        has_media = any(p.get("type") in ("input_image", "input_video", "input_audio", "input_file") for p in parts)
        if role == "system":
            if content.strip():
                instructions.append(content)
        elif role == "assistant" and m.get("tool_calls"):
            if has_media:
                items.append({"type": "message", "role": "assistant",
                              "content": parts})
            elif content.strip():
                items.append({"type": "message", "role": "assistant",
                              "content": content})
            for tc in m["tool_calls"]:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function", {}) or {}
                entry = forward.get(fn.get("name", ""))
                if entry is None:
                    continue
                try:
                    args = json.loads(fn.get("arguments", "") or "{}")
                except ValueError:
                    args = {}
                if not isinstance(args, dict):
                    args = {}
                cli_args = {entry["to_cli"].get(k, k): v for k, v in args.items()}
                items.append({"type": "function_call",
                              "call_id": tc.get("id", ""),
                              "name": "muse." + entry["cli"],
                              "arguments": json.dumps(cli_args)})
        elif role == "tool":
            items.append({"type": "function_call_output",
                          "call_id": m.get("tool_call_id", ""),
                          "output": content})
            if has_media:
                items.append({"type": "message", "role": "user", "content":
                              [{"type": "input_text",
                                "text": "[tool result attachment]"}] +
                              [p for p in parts
                               if p.get("type") != "input_text"]})
        elif role == "assistant":
            if has_media:
                items.append({"type": "message", "role": "assistant",
                              "content": parts})
            elif content.strip():
                items.append({"type": "message", "role": "assistant",
                              "content": content})
        else:
            if has_media:
                items.append({"type": "message", "role": "user",
                              "content": parts})
            elif content.strip():
                items.append({"type": "message", "role": "user",
                              "content": content})
    return "\n\n".join(instructions), items


def response_calls(resp):
    """Pull function_call items out of a /v1/responses object."""
    calls = []
    for item in (resp or {}).get("output", []) or []:
        if isinstance(item, dict) and item.get("type") == "function_call":
            calls.append(item)
    return calls


def _req_knobs(req):
    """What the harness itself asked for (diagnostics, logged per call).
    Harness-silent fields stay null so the log distinguishes "harness
    asked X" from "proxy defaulted X"."""
    try:
        mt = req.get("max_tokens", None) if isinstance(req, dict) else None
        mt = mt if isinstance(mt, int) and mt > 0 else None
    except Exception:
        mt = None
    try:
        ef = (req.get("reasoning_effort", "") or "").strip() if isinstance(req, dict) else ""
    except Exception:
        ef = ""
    return {"req_max_tokens": mt, "req_effort": ef or "(not set)"}


def _parse_multipart(body, ctype):
    """Minimal multipart/form-data parser -> {field: (filename, bytes)}."""
    import re as _re
    m = _re.search(r"boundary=([^;]+)", ctype or "")
    if not m: return {}
    bnd = m.group(1).strip().strip('"').encode()
    out = {}
    for part in body.split(b"--" + bnd):
        if b"\r\n\r\n" not in part: continue
        head, data = part.split(b"\r\n\r\n", 1)
        data = data.rstrip(b"\r\n")
        nm = _re.search(rb'name="([^"]+)"', head); fn = _re.search(rb'filename="([^"]*)"', head)
        if nm: out[nm.group(1).decode()] = ((fn.group(1).decode() if fn else ""), data)
    return out



def _ws_accept(key):
    import hashlib as _h, base64 as _b
    return _b.b64encode(_h.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()

def _ws_read_frame(rfile):
    """Read one client WS frame -> (opcode, payload bytes). Handles masking, 16/64-bit lengths."""
    h = rfile.read(2)
    if len(h) < 2: return None, b""
    fin_op = h[0]; opcode = fin_op & 0x0F; masked = h[1] & 0x80; ln = h[1] & 0x7F
    if ln == 126:
        ln = int.from_bytes(rfile.read(2), "big")
    elif ln == 127:
        ln = int.from_bytes(rfile.read(8), "big")
    mask = rfile.read(4) if masked else b""
    data = b""
    while len(data) < ln:
        chunk = rfile.read(ln - len(data))
        if not chunk: break
        data += chunk
    if masked and mask:
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    return opcode, data

def _ws_send(wfile, payload, opcode=1):
    if isinstance(payload, str): payload = payload.encode()
    ln = len(payload); header = bytes([0x80 | opcode])
    if ln < 126: header += bytes([ln])
    elif ln < 65536: header += bytes([126]) + ln.to_bytes(2, "big")
    else: header += bytes([127]) + ln.to_bytes(8, "big")
    wfile.write(header + payload); wfile.flush()

def _pcm16_to_wav_b64dataurl(pcm: bytes, rate=24000):
    import io as _io, wave as _wave, base64 as _b64
    buf = _io.BytesIO(); w = _wave.open(buf, "wb"); w.setnchannels(1); w.setsampwidth(2); w.setframerate(rate)
    w.writeframes(pcm); w.close()
    return "data:audio/wav;base64," + _b64.b64encode(buf.getvalue()).decode()

class H(http.server.BaseHTTPRequestHandler):
    def handle_expect_100(self):
        self.send_response_only(100); self.end_headers(); return True

    protocol_version = "HTTP/1.1"

    def _send(self, code, body: bytes, ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


    def _realtime(self):
        """OpenAI-Realtime-shaped WS endpoint: /v1/realtime?model=...
        Client events: session.update, input_audio_buffer.append {audio:b64 PCM16},
        input_audio_buffer.commit, response.create.
        Server events: session.created/updated, conversation.item.created
        (audio transcript), response.done {text}. No upstream TTS: response
        carries transcript text only (documented limitation)."""
        key = self.headers.get("Sec-WebSocket-Key", "")
        if not key:
            self._send(400, b'{"error":"missing Sec-WebSocket-Key"}'); return
        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "websocket"); self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", _ws_accept(key)); self.end_headers()
        import base64 as _b64
        from urllib.parse import urlparse as _up2, parse_qs as _pq2
        self._rt_intent = (_pq2(_up2(self.path).query).get("intent") or [""])[0]
        buf = bytearray(); rate = 24000
        def send(obj): _ws_send(self.wfile, json.dumps(obj))
        from urllib.parse import urlparse as _up, parse_qs as _pq
        _q = _pq(_up(self.path).query)
        _intent = (_q.get("intent") or [""])[0]
        if _intent == "transcription":
            send({"type": "session.created", "session": {"id": "sess_" + uuid.uuid4().hex[:12], "object": "realtime.transcription_session",
                  "type": "transcription", "model": (_q.get("model") or ["muse-voice-transcribe-1.0"])[0],
                  "audio": {"input": {"format": {"type": "audio/pcm", "rate": rate}, "transcription": {"model": "muse-voice-transcribe-1.0"}, "turn_detection": None}}}})
        else:
            send({"type": "session.created", "session": {"id": "sess_" + uuid.uuid4().hex[:12], "model": "muse-realtime-voice-1.0", "modalities": ["text", "audio"], "input_audio_format": "pcm16", "sample_rate": rate}})
        try:
            while True:
                opcode, data = _ws_read_frame(self.rfile)
                if opcode is None: break
                if opcode == 8: break
                if opcode == 9: _ws_send(self.wfile, data, opcode=10); continue
                if opcode in (1, 2):
                    try: ev = json.loads(data.decode(errors="replace"))
                    except Exception: continue
                    et = ev.get("type", "")
                    if et == "session.update":
                        sess = (ev.get("session") or {})
                        self._rt_instructions = sess.get("instructions", "") or ""
                        self._rt_tools = sess.get("tools") or None
                        self._rt_model = sess.get("model") or "muse-ember-1.1"
                        send({"type": "session.updated", "session": sess})
                    elif et == "input_audio_buffer.append":
                        try: buf.extend(_b64.b64decode(ev.get("audio", "")))
                        except Exception: pass
                    elif et == "input_audio_buffer.commit":
                        send({"type": "input_audio_buffer.committed", "item_id": "item_" + uuid.uuid4().hex[:8], "previous_item_id": None})
                        # transcribe immediately and stream result back as a conversation item
                        self._rt_transcribe(bytes(buf), getattr(self, "_rt_instructions", ""), getattr(self, "_rt_tools", None), getattr(self, "_rt_model", "muse-ember-1.1")); buf.clear()
                    elif et == "response.create":
                        send({"type": "response.done", "response": {"id": "resp_" + uuid.uuid4().hex[:12], "status": "completed", "output": []}})
                    elif et == "conversation.item.create":
                        item = ev.get("item") or {}
                        content = item.get("content") or []
                        for c in content:
                            if c.get("type") == "input_audio" and c.get("audio"):
                                try: buf.extend(_b64.b64decode(c["audio"]))
                                except Exception: pass
                        if buf: self._rt_transcribe(bytes(buf), getattr(self, "_rt_instructions", ""), getattr(self, "_rt_tools", None), getattr(self, "_rt_model", "muse-ember-1.1")); buf.clear()
        except Exception:
            pass
        try: self.close_connection = True
        except Exception: pass

    def _rt_transcribe(self, pcm: bytes, instructions="", tools=None, model="muse-ember-1.1"):
        """Core used by both /v1/realtime WS and (optionally) harness sessions:
        PCM16 -> wav dataURL -> internal chat. Returns (text, usage_dict).
        If tools are supplied, tool_calls in the reply are returned verbatim
        for the harness to execute; ledger records them."""
        def send(obj): _ws_send(self.wfile, json.dumps(obj))
        if not pcm: return "", {}
        au = _pcm16_to_wav_b64dataurl(pcm)
        sys_text = instructions or "Transcribe this audio exactly as spoken. Output only the transcript."
        payload = {"model": model, "messages": [
            {"role": "system", "content": sys_text} if instructions else {"role": "user", "content": sys_text},
            {"role": "user", "content": [{"type": "input_audio", "audio_url": au}]}],
            "max_tokens": 8000, "reasoning_effort": "minimal"}
        if tools: payload["tools"] = tools
        text = ""; usage = {}; tool_calls = []
        try:
            req = urllib.request.Request("http://%s:%d/v1/chat/completions" % (HOST, PORT),
                data=json.dumps(payload).encode(), headers={"Content-Type": "application/json", "Authorization": "Bearer internal"})
            with urllib.request.urlopen(req, timeout=180) as r:
                j = json.loads(r.read().decode())
            msg = (j.get("choices", [{}])[0].get("message", {}) or {})
            text = msg.get("content", "") or ""
            usage = j.get("usage", {}) or {}
            tool_calls = msg.get("tool_calls") or []
        except Exception as e:
            log_ledger({"endpoint": "realtime/transcribe", "model": model, "http": 502, "error": str(e)[:200], "audio_bytes": len(pcm)})
            send({"type": "error", "error": {"message": str(e)[:300], "type": "server_error"}}); return "", {}
        log_ledger({"endpoint": "realtime/transcribe", "model": model, "http": 200,
                    "input_tokens": usage.get("input_tokens"), "output_tokens": usage.get("output_tokens"),
                    "reasoning_tokens": (usage.get("output_tokens_details") or {}).get("reasoning_tokens"),
                    "cached_tokens": (usage.get("input_tokens_details") or {}).get("cached_tokens"),
                    "audio_bytes": len(pcm), "audio_secs": round(len(pcm)/48000.0, 2),
                    "tool_calls": len(tool_calls)})
        item_id = "item_" + uuid.uuid4().hex[:8]
        if getattr(self, "_rt_intent", "") == "transcription":
            send({"type": "conversation.item.input_audio_transcription.delta", "item_id": item_id, "content_index": 0, "delta": text})
            send({"type": "conversation.item.input_audio_transcription.completed", "item_id": item_id, "content_index": 0, "transcript": text})
            return text, usage
        send({"type": "conversation.item.created", "item": {"id": item_id, "type": "message", "role": "user",
              "content": [{"type": "input_audio", "transcript": text}]}})
        out = [{"type": "message", "content": [{"type": "output_text", "text": text}]}]
        if tool_calls:
            for tc in tool_calls:
                fn = tc.get("function") or {}
                out.append({"type": "function_call", "call_id": tc.get("id"), "name": fn.get("name"), "arguments": fn.get("arguments")})
                send({"type": "response.function_call_arguments.done", "call_id": tc.get("id"), "name": fn.get("name"), "arguments": fn.get("arguments")})
        send({"type": "response.done", "response": {"id": "resp_" + uuid.uuid4().hex[:12], "status": "completed", "output": out, "usage": usage}})
        return text, usage

    def do_GET(self):
        if self.path == "/v1/usage/live" or self.path.startswith("/v1/usage/live?"):
            snap, cached = refresh_live_usage(force=("force=1" in self.path or "force=true" in self.path))
            if snap is None:
                self._send(503, b'{"error":"no usage data (no dca token and no captured snapshot)"}')
            else:
                out = dict(snap)
                out["cached"] = cached
                self._send(200, json.dumps(out).encode())
            return
        if self.path == "/v1/usage/summary" or self.path.startswith("/v1/usage/summary?"):
            self._send(200, json.dumps(read_summary()).encode())
            return
        if "usage" in self.path:
            u = load_usage()
            if u is None:
                self._send(200, b'{"error":"no usage captured yet - send a chat completion first"}')
            else:
                self._send(200, json.dumps(u).encode())
            return
        if "models" in self.path:
            try:
                _, up = upstream_get("/models")
                ids = [m.get("id") for m in (up.get("data", []) or [])
                       if isinstance(m, dict) and m.get("id")]
                names = ids or MODELS  # live list wins; statics are fallback
            except Exception:
                names = MODELS
            body = json.dumps({"object": "list", "data": [
                {"id": m, "object": "model", "created": 0, "owned_by": "meta"}
                for m in names]}).encode()
            self._send(200, body)
            return
        if self.path.startswith("/v1/videos/"):
            rest = self.path[len("/v1/videos/"):].split("?")[0].strip("/")
            parts = rest.split("/")
            if parts and parts[0]:
                self._video_get(parts[0], "/content" if len(parts) > 1 and parts[1] == "content" else "")
                return
        if self.path.startswith("/v1/realtime"):
            self._realtime(); return
        if self.path in ("/", "/healthz"):
            self._send(200, b'{"ok":true,"proxy":"muse-sub-proxy-standalone"}')
            return
        self._send(404, b'{"error":"not found"}')

    def do_POST(self):
        if "audio/transcriptions" in self.path:
            self._transcriptions(); return
        if "audio/speech" in self.path:
            self._speech(); return
        if "images/generations" in self.path:
            self._images()
            return
        if "images/edits" in self.path:
            self._passthrough("/images/edits", "images/edits")
            return
        if "videos" in self.path and "content" not in self.path:
            self._videos()
            return
        if "responses" in self.path or "assetgen" in self.path or "/3d" in self.path or "sam-" in self.path:
            # native Responses passthrough (standard shape clients): assetgen/sam
            # have no other REST surface; chat models also work here.
            self._passthrough("/responses", "responses")
            return
        if "chat/completions" not in self.path:
            self._send(404, b'{"error":"/v1/chat/completions and /v1/images/generations supported"}')
            return
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError:
            length = 0
        try:
            req = json.loads(self.rfile.read(length) if length else b"{}")
        except Exception:
            self._send(400, b'{"error":"invalid json"}')
            return
        model = req.get("model") or MODEL_DEFAULT
        prompt = messages_to_input(req.get("messages", []))
        mm_items = messages_to_multimodal_items(req.get("messages", []))
        _has_audio = any(isinstance(p, dict) and p.get("type") == "input_audio"
                         for it in mm_items for p in (it.get("content") or []))
        if not prompt and not mm_items:
            self._send(400, b'{"error":"empty prompt"}')
            return
        stream = bool(req.get("stream"))
        t0 = time.time()
        htools = req.get("tools") or []
        if htools or any(isinstance(m, dict) and (m.get("tool_calls") or m.get("role") == "tool")
                         for m in (req.get("messages", []) or [])):
            self._chat_tools(req, model, stream, t0, htools)
            return
        payload = {"model": model, "input": mm_items or prompt,
                   "max_output_tokens": req.get("max_tokens") or MAX_TOKENS_DEFAULT}
        effort = (req.get("reasoning_effort") or EFFORT_DEFAULT or "").strip()
        if effort:
            payload["reasoning"] = {"effort": effort}
        # Opt-in server-side session: follow-ups send only the newest user
        # message plus previous_response_id instead of the full history.
        # The cache key stays stable per session name (genuine clients keep
        # one key per session); stateless requests get a fresh random key.
        # (Upstream 500s bare requests without one on some models.)
        sess = (req.get("sub_session") or "").strip() if isinstance(
            req.get("sub_session"), str) else ""
        if sess:
            with _sessions_lock:
                entry = _sessions.get(sess)
                if not isinstance(entry, dict):
                    entry = {"resp": entry, "key": "tbh:main:" + uuid.uuid4().hex}
                    _sessions[sess] = entry
                cache_key = entry["key"]
        else:
            cache_key = PROXY_CACHE_KEY
        payload["prompt_cache_key"] = cache_key
        if sess:
            with _sessions_lock:
                prev = _sessions.get(sess, {}).get("resp") if isinstance(
                    _sessions.get(sess), dict) else _sessions.get(sess)
            if prev:
                delta = newest_user_text(req.get("messages", []))
                if delta:
                    payload["input"] = delta
                    payload["previous_response_id"] = prev
        try:
            _tls.sse_timing = None
            status, resp, sub = upstream_stream("/responses", payload)
        except RuntimeError as e:
            self._send(500, json.dumps({"error": str(e)}).encode())
            return
        except Exception as e:
            self._send(502, json.dumps({"error": "upstream: %s" % e}).encode())
            return
        if status // 100 != 2:
            log_ledger({"endpoint": "chat/completions", "model": model,
                        "stream": stream, "http": status,
                        "secs": round(time.time() - t0, 1),
                        "error": json.dumps(resp)[:200], **_req_knobs(req)})
            self._send(status, json.dumps(resp).encode())
            return
        if sess and isinstance(resp, dict) and resp.get("id"):
            with _sessions_lock:
                ent = _sessions.get(sess)
                if not isinstance(ent, dict):
                    ent = {"resp": None, "key": "tbh:main:" + uuid.uuid4().hex}
                ent["resp"] = resp["id"]
                _sessions[sess] = ent
        if sub is not None:
            save_usage(sub, resp.get("model", model))
        usage0 = resp.get("usage", {}) or {}
        details_in = usage0.get("input_tokens_details", {}) or {}
        details_out = usage0.get("output_tokens_details", {}) or {}
        log_ledger({"endpoint": "chat/completions", "model": resp.get("model", model),
                    "stream": stream, "http": status,
                    "finish": (resp.get("status") or "completed") if isinstance(resp, dict) else "?",
                    "secs": round(time.time() - t0, 1),
                    "input_tokens": usage0.get("input_tokens", 0) or 0,
                    "output_tokens": usage0.get("output_tokens", 0) or 0,
                    "reasoning_tokens": details_out.get("reasoning_tokens", 0) or 0,
                    "cached_tokens": details_in.get("cached_tokens", 0) or 0, **_timing_fields(usage0.get("output_tokens", 0) or 0), **_req_knobs(req)})
        text = response_text(resp)
        usage = usage0
        status = (resp.get("status") or "completed") if isinstance(resp, dict) else "completed"
        finish = "length" if status == "incomplete" else "stop"
        created = int(time.time())
        cid = resp.get("id", "chatcmpl-sub-%d" % created) or "chatcmpl-sub-%d" % created

        if not stream:
            out = {
                "id": cid, "object": "chat.completion", "created": created,
                "model": resp.get("model", model),
                "choices": [{"index": 0,
                             "message": {"role": "assistant", "content": text},
                             "finish_reason": finish}],
                "usage": usage,
            }
            if sub is not None:
                out["subscription"] = sub  # extra: quota snapshot for this call
            self._send(200, json.dumps(out).encode())
            return

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            head = {"id": cid, "object": "chat.completion.chunk", "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {"role": "assistant"},
                                 "finish_reason": None}]}
            self.wfile.write(("data: %s\n\n" % json.dumps(head)).encode())
            for i in range(0, len(text), 2000):
                chunk = {"id": cid, "object": "chat.completion.chunk",
                         "created": created, "model": model,
                         "choices": [{"index": 0,
                                      "delta": {"content": text[i:i + 2000]},
                                      "finish_reason": None}]}
                self.wfile.write(("data: %s\n\n" % json.dumps(chunk)).encode())
            tail = {"id": cid, "object": "chat.completion.chunk", "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
                    "usage": usage}
            if sub is not None:
                tail["subscription"] = sub
            self.wfile.write(("data: %s\n\ndata: [DONE]\n\n" % json.dumps(tail)).encode())
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _chat_tools(self, req, model, stream, t0, htools):
        """Chat with tool support via verbatim CLI tool definitions.

        Upstream only accepts the exact tool JSON the genuine client sends
        (bare/OpenAI-shaped defs get 403 client_attestation_denied), so
        harness tools are mapped to the verbatim set (see HARNESS_MAP) and
        function_call items are mapped back to OpenAI tool_calls for the
        harness to execute. Stateless: history is replayed every turn.
        """
        ns_tools, forward, errors = map_tools(htools)
        if not ns_tools[0]["tools"]:
            self._send(400, json.dumps({
                "error": "unmappable tools: %s. Mappable: shell, read, write, edit or exact CLI tool names"
                % ", ".join(errors or ["?"])}).encode())
            return
        dropped = errors  # harness tools with no verbatim equivalent; model never sees them
        rev = {}
        for hn, e in forward.items():
            rev.setdefault(e["cli"], hn)
        tc = req.get("tool_choice", "auto")
        if isinstance(tc, dict):
            self._send(400, b'{"error":"specific-function tool_choice not supported; use auto/required/none"}')
            return
        if tc not in ("auto", "required", "none"):
            tc = "auto"
        instructions, items = messages_to_items(req.get("messages", []), forward)
        if not items:
            self._send(400, b'{"error":"empty prompt"}')
            return
        effort = (req.get("reasoning_effort") or "").strip() or "minimal"
        payload = {"model": model, "input": items,
                   "max_output_tokens": req.get("max_tokens") or MAX_TOKENS_DEFAULT,
                   "store": False, "tools": ns_tools, "tool_choice": tc,
                   "reasoning": {"effort": effort, "summary": "auto"},
                   "include": ["reasoning.encrypted_content"],
                   "prompt_cache_key": PROXY_CACHE_KEY}
        if dropped:
            note = ("Tool availability in this session: the tools %s are NOT available "
                    "and will fail if called. Use shell/read/write/edit/search instead."
                    % ", ".join(sorted(set(dropped))))
            instructions = (instructions + "\n" + note) if instructions else note
        if instructions:
            payload["instructions"] = instructions
        try:
            _tls.sse_timing = None
            status, resp, sub = upstream_stream("/responses", payload)
        except RuntimeError as e:
            self._send(500, json.dumps({"error": str(e)}).encode())
            return
        except Exception as e:
            self._send(502, json.dumps({"error": "upstream: %s" % e}).encode())
            return
        if status // 100 != 2:
            log_ledger({"endpoint": "chat/completions", "model": model,
                        "stream": stream, "http": status, "tools": True,
                        "secs": round(time.time() - t0, 1),
                        "error": json.dumps(resp)[:200], **_req_knobs(req)})
            self._send(status, json.dumps(resp).encode())
            return
        if sub is not None:
            save_usage(sub, resp.get("model", model))
        usage0 = resp.get("usage", {}) or {}
        details_in = usage0.get("input_tokens_details", {}) or {}
        details_out = usage0.get("output_tokens_details", {}) or {}
        calls = response_calls(resp)
        if calls:
            ocs = []
            for c in calls:
                cname = c.get("name", "")
                short = cname[5:] if cname.startswith("muse.") else cname
                hn = rev.get(short, short)
                entry = forward.get(hn)
                try:
                    args = json.loads(c.get("arguments", "") or "{}")
                except ValueError:
                    args = {}
                if not isinstance(args, dict):
                    args = {}
                if entry is not None:
                    inv, props = entry["to_harness"], entry["props"]
                    # CLI arg -> harness arg, keep only harness-declared props
                    hargs = {inv.get(k, k): v for k, v in args.items()}
                    args = {k: v for k, v in hargs.items() if k in props or not props}
                    # If filtering dropped everything (harness declared only
                    # wrapper args like execute.code), fall back unfiltered.
                    if not args and hargs:
                        args = hargs
                ocs.append({"id": c.get("call_id", ""), "type": "function",
                            "function": {"name": hn,
                                         "arguments": json.dumps(args)}})
            # Fail loudly (not silently) if required harness args are missing
            # after translation — e.g. a rename the harness doesn't declare.
            # Fill synthetic defaults for mapped tools the upstream schema
            # requires but the harness doesn't declare (bash.description)
            # or the model omitted; a 400 here wedges the harness turn.
            _defaults = {"description": "run", "command": "true", "code": "true",
                         "pattern": "**/*", "name": "", "path": "."}
            for o in ocs:
                try:
                    a = json.loads(o["function"]["arguments"])
                except ValueError:
                    a = {}
                if not isinstance(a, dict):
                    a = {}
                changed = False
                _e = forward.get(o["function"]["name"]) or {}
                _inv = _e.get("to_harness", {})
                # execute wrapper: code must carry the bash command/script value
                if o["function"]["name"] == "execute" and "code" in _e.get("props", set()):
                    if a.get("code") in (None, "true", ""):
                        a["code"] = a.get("command") or a.get("script") or a.get("code") or "true"
                        changed = True
                for ck in _e.get("cli_req", set()):
                    hk = _inv.get(ck, ck)
                    if hk not in a:
                        # value model emitted under an alias of same cli arg
                        _src = next((a[k] for k, v in _e.get("to_cli", {}).items() if v == ck and k in a), None)
                        # also: model may emit cli arg name itself (command) which passes through as-is
                        if _src is None and ck in a:
                            _src = a[ck]
                        a[hk] = _src if _src is not None else _defaults.get(hk, _defaults.get(ck, "run" if ck == "description" else ""))
                        changed = True
                for k in _e.get("req", set()):
                    if k not in a:
                        a[k] = _defaults.get(k, "")
                        changed = True
                # bash verbatim requires description even if harness doesn't
                if changed:
                    o["function"]["arguments"] = json.dumps(a)
            bad = []
            for o in ocs:
                entry = forward.get(o["function"]["name"])
                if entry is None:
                    continue
                try:
                    a = json.loads(o["function"]["arguments"])
                except ValueError:
                    a = {}
                _want = set(entry["req"]) | {entry.get("to_harness", {}).get(c, c) for c in entry.get("cli_req", set())}
                missing = sorted(_want - set(a.keys() if isinstance(a, dict) else []))
                if missing:
                    bad.append("%s missing %s" % (o["function"]["name"], ",".join(missing)))
            if bad:
                log_ledger({"endpoint": "chat/completions", "model": model,
                            "stream": stream, "http": 400, "tools": True, "finish": "error", **_req_knobs(req),
                            "error": "untranslatable args: %s" % "; ".join(bad)})
                self._send(400, json.dumps({
                    "error": "cannot translate tool args for this harness: %s" % "; ".join(bad)}).encode())
                return
            log_ledger({"endpoint": "chat/completions", "model": resp.get("model", model),
                        "stream": stream, "http": status, "tools": True,
                        "tool_calls": [o["function"]["name"] for o in ocs],
                        "dropped_tools": dropped,
                        "finish": (resp.get("status") or "completed") if isinstance(resp, dict) else "?",
                        **_req_knobs(req),
                        "secs": round(time.time() - t0, 1),
                        "input_tokens": usage0.get("input_tokens", 0) or 0,
                        "output_tokens": usage0.get("output_tokens", 0) or 0,
                        "reasoning_tokens": details_out.get("reasoning_tokens", 0) or 0,
                        "cached_tokens": details_in.get("cached_tokens", 0) or 0, **_timing_fields(usage0.get("output_tokens", 0) or 0)})
            created = int(time.time())
            cid = resp.get("id", "chatcmpl-sub-%d" % created) or "chatcmpl-sub-%d" % created
            if not stream:
                out = {"id": cid, "object": "chat.completion", "created": created,
                       "model": resp.get("model", model),
                       "choices": [{"index": 0,
                                    "message": {"role": "assistant", "content": None,
                                                "tool_calls": ocs},
                                    "finish_reason": "tool_calls"}],
                       "usage": usage0}
                if sub is not None:
                    out["subscription"] = sub
                self._send(200, json.dumps(out).encode())
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                chunk = {"id": cid, "object": "chat.completion.chunk",
                         "created": created, "model": resp.get("model", model),
                         "choices": [{"index": 0,
                                      "delta": {"role": "assistant", "content": None,
                                                "tool_calls": [
                                                    {"index": i, "id": o["id"],
                                                     "type": "function",
                                                     "function": {"name": o["function"]["name"],
                                                                  "arguments": o["function"]["arguments"]}}
                                                    for i, o in enumerate(ocs)]},
                                      "finish_reason": "tool_calls"}],
                         "usage": usage0}
                if sub is not None:
                    chunk["subscription"] = sub
                self.wfile.write(("data: %s\n\ndata: [DONE]\n\n" % json.dumps(chunk)).encode())
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        log_ledger({"endpoint": "chat/completions", "model": resp.get("model", model),
                    "stream": stream, "http": status, "tools": True,
                    "secs": round(time.time() - t0, 1),
                    "input_tokens": usage0.get("input_tokens", 0) or 0,
                    "output_tokens": usage0.get("output_tokens", 0) or 0,
                    "reasoning_tokens": details_out.get("reasoning_tokens", 0) or 0,
                    "cached_tokens": details_in.get("cached_tokens", 0) or 0, **_timing_fields(usage0.get("output_tokens", 0) or 0), **_req_knobs(req)})
        text = response_text(resp)
        usage = usage0
        status_s = (resp.get("status") or "completed") if isinstance(resp, dict) else "completed"
        finish = "length" if status_s == "incomplete" else "stop"
        created = int(time.time())
        cid = resp.get("id", "chatcmpl-sub-%d" % created) or "chatcmpl-sub-%d" % created
        if not stream:
            out = {"id": cid, "object": "chat.completion", "created": created,
                   "model": resp.get("model", model),
                   "choices": [{"index": 0,
                                "message": {"role": "assistant", "content": text},
                                "finish_reason": finish}],
                   "usage": usage}
            if sub is not None:
                out["subscription"] = sub
            self._send(200, json.dumps(out).encode())
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            head = {"id": cid, "object": "chat.completion.chunk", "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {"role": "assistant"},
                                 "finish_reason": None}]}
            self.wfile.write(("data: %s\n\n" % json.dumps(head)).encode())
            for i in range(0, len(text), 2000):
                chunk = {"id": cid, "object": "chat.completion.chunk",
                         "created": created, "model": model,
                         "choices": [{"index": 0,
                                      "delta": {"content": text[i:i + 2000]},
                                      "finish_reason": None}]}
                self.wfile.write(("data: %s\n\n" % json.dumps(chunk)).encode())
            tail = {"id": cid, "object": "chat.completion.chunk", "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
                    "usage": usage}
            if sub is not None:
                tail["subscription"] = sub
            self.wfile.write(("data: %s\n\ndata: [DONE]\n\n" % json.dumps(tail)).encode())
        except (BrokenPipeError, ConnectionResetError):
            pass



    def _passthrough(self, upstream_path, endpoint, timeout=600):
        """Forward JSON verbatim upstream (401-retry once), ledger it."""
        t0 = time.time()
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError:
            length = 0
        raw = self.rfile.read(length) if length else b"{}"
        try:
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError
        except Exception:
            self._send(400, b'{"error":"invalid json"}'); return
        model = body.get("model") or ""
        data = json.dumps(body).encode()
        def _call():
            req = _authed_request(UPSTREAM + upstream_path, data=data)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read(), dict(r.headers)
        try:
            st, out, hdrs = _call()
        except urllib.error.HTTPError as e:
            if e.code == 401:
                drop_key_cache()
                try: st, out, hdrs = _call()
                except urllib.error.HTTPError as e2:
                    ec, eb = _read_error(e2)
                    log_ledger({"endpoint": endpoint, "model": model, "http": ec, "secs": round(time.time()-t0,1), "error": json.dumps(eb)[:200]})
                    self._send(ec, json.dumps(eb).encode()); return
                except Exception as e3:
                    log_ledger({"endpoint": endpoint, "model": model, "http": 503, "secs": round(time.time()-t0,1), "error": str(e3)[:200]})
                    self._send(503, json.dumps({"error": str(e3)}).encode()); return
            else:
                ec, eb = _read_error(e)
                log_ledger({"endpoint": endpoint, "model": model, "http": ec, "secs": round(time.time()-t0,1), "error": json.dumps(eb)[:200]})
                self._send(ec, json.dumps(eb).encode()); return
        except Exception as e:
            log_ledger({"endpoint": endpoint, "model": model, "http": 502, "secs": round(time.time()-t0,1), "error": str(e)[:200]})
            self._send(502, json.dumps({"error": str(e)}).encode()); return
        extra = {}
        try:
            j = json.loads(out)
            if isinstance(j, dict):
                u = j.get("usage") or {}
                extra = {"video_seconds": (j.get("seconds") or u.get("output_video_seconds")), "duration_secs": round(time.time()-t0,1),
                         "input_tokens": u.get("input_tokens"), "output_tokens": u.get("output_tokens"),
                         "input_video_seconds": u.get("input_video_seconds"), "input_images": u.get("input_images")}
        except Exception: pass
        log_ledger({"endpoint": endpoint, "model": model, "http": st, "secs": round(time.time()-t0,1), **extra})
        ct = hdrs.get("Content-Type", "application/json")
        clen = hdrs.get("Content-Length")
        self.send_response(st); self.send_header("Content-Type", ct)
        if clen: self.send_header("Content-Length", clen)
        self.send_header("Connection", "close"); self.end_headers(); self.wfile.write(out)

    def _videos(self):
        """OpenAI Sora-shape video gen: POST /v1/videos (create) — upstream
        POST /v1/videos, poll GET /v1/videos/{id}, GET .../content (mp4)."""
        if self.command == "POST":
            self._passthrough("/videos", "videos"); return
        self._send(405, b'{"error":"use POST /v1/videos"}')

    def _video_get(self, vid, suffix=""):
        t0 = time.time()
        def _call():
            req = _authed_request(UPSTREAM + "/videos/" + vid + suffix)
            return urllib.request.urlopen(req, timeout=600)
        try:
            r = _call()
        except urllib.error.HTTPError as e:
            if e.code == 401:
                drop_key_cache()
                try: r = _call()
                except urllib.error.HTTPError as e2:
                    ec, eb = _read_error(e2); self._send(ec, json.dumps(eb).encode()); return
                except Exception as e3: self._send(502, json.dumps({"error": str(e3)}).encode()); return
            else:
                ec, eb = _read_error(e); self._send(ec, json.dumps(eb).encode()); return
        except Exception as e:
            self._send(502, json.dumps({"error": str(e)}).encode()); return
        ct = r.headers.get("Content-Type", "application/json"); clen = r.headers.get("Content-Length")
        self.send_response(r.status); self.send_header("Content-Type", ct)
        if clen: self.send_header("Content-Length", clen)
        self.send_header("Connection", "close"); self.end_headers()
        while True:
            chunk = r.read(65536)
            if not chunk: break
            self.wfile.write(chunk)
        log_ledger({"endpoint": "videos"+suffix, "model": "muse-video-2.0", "http": r.status, "secs": round(time.time()-t0,1), "video_id": vid})


    def _transcriptions(self):
        """OpenAI POST /v1/audio/transcriptions. Multipart file -> LLM audio
        transcription via chat (upstream has no REST ASR; CLI voice is WS).
        Falls back to local faster-whisper if SUB_PROXY_WHISPER=1."""
        t0 = time.time()
        try: length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError: length = 0
        body = self.rfile.read(length) if length else b""
        fields = _parse_multipart(body, self.headers.get("Content-Type", ""))
        f = fields.get("file")
        if not f or not f[1]:
            self._send(400, b'{"error":{"message":"missing file field","type":"invalid_request_error"}}'); return
        fname, data = f
        model = (fields.get("model", ("", b"muse-ember-1.1"))[1] or b"muse-ember-1.1").decode(errors="replace")
        if model.startswith("muse-voice") or model.startswith("muse-realtime") or model.startswith("whisper"):
            model = os.environ.get("SUB_PROXY_TRANSCRIBE_MODEL", "muse-ember-1.1")
        text = ""
        if os.environ.get("SUB_PROXY_WHISPER") == "1":
            try:
                import io as _io, subprocess as _sp, tempfile as _tf
                with _tf.NamedTemporaryFile(suffix=".audio", delete=False) as tf:
                    tf.write(data); path = tf.name
                # faster-whisper CLI-less path: use python -m if installed, else ffmpeg->wav + whisper module
                out = _sp.run(["python3", "-c",
                    "import sys;from faster_whisper import WhisperModel;m=WhisperModel('tiny',device='cpu');segs,_=m.transcribe(sys.argv[1]);print(' '.join(s.text for s in segs))",
                    path], capture_output=True, text=True, timeout=300)
                text = out.stdout.strip()
            except Exception as e:
                text = ""
        if not text:
            import base64 as _b64
            ext = (fname.rsplit(".",1)[-1].lower() if "." in fname else "wav")
            mime = {"wav":"audio/wav","mp3":"audio/mpeg","m4a":"audio/mp4","ogg":"audio/ogg","webm":"audio/webm","flac":"audio/flac"}.get(ext, "audio/wav")
            au = "data:%s;base64,%s" % (mime, _b64.b64encode(data).decode())
            payload = {"model": model, "messages": [{"role": "user", "content": [
                {"type": "text", "text": "Transcribe this audio exactly as spoken. Output only the transcript, no commentary."},
                {"type": "input_audio", "audio_url": au}]}], "max_tokens": 2000}
            # internal chat path: reuse by direct upstream call shape used in _chat via _authed_request + SSE parse is complex;
            # simplest: loopback to self chat endpoint on same port
            usage = {}
            try:
                req = urllib.request.Request("http://%s:%d/v1/chat/completions" % (HOST, PORT),
                    data=json.dumps(payload).encode(),
                    headers={"Content-Type":"application/json","Authorization":"Bearer internal"})
                with urllib.request.urlopen(req, timeout=300) as r:
                    j = json.loads(r.read().decode())
                text = (j.get("choices",[{}])[0].get("message",{}) or {}).get("content","") or ""
                usage = j.get("usage", {}) or {}
            except Exception as e:
                log_ledger({"endpoint": "audio/transcriptions", "model": model, "http": 502, "secs": round(time.time()-t0,1), "error": str(e)[:200]})
                self._send(502, json.dumps({"error": {"message": str(e)[:200], "type": "server_error"}}).encode()); return
        # OpenAI response_format json (default) / text / verbose_json(simplified)
        fmt = (fields.get("response_format", ("", b"json"))[1] or b"json").decode(errors="replace")
        _dur = 0.0
        try:
            import subprocess as _sp2
            _o = _sp2.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", "/dev/stdin"], input=data, capture_output=True, timeout=20)
            _dur = float(_o.stdout.decode().strip() or 0)
        except Exception:
            _dur = round(len(data) / 32000.0, 2)
        log_ledger({"endpoint": "audio/transcriptions", "model": model, "http": 200, "secs": round(time.time()-t0,1), "audio_bytes": len(data), "audio_secs": _dur,
                    "input_tokens": (usage.get("input_tokens") if 'usage' in dir() else None), "output_tokens": (usage.get("output_tokens") if 'usage' in dir() else None)})
        if fmt == "text":
            self._send(200, text.encode(), ctype="text/plain"); return
        self._send(200, json.dumps({"text": text}).encode())

    def _speech(self):
        """OpenAI POST /v1/audio/speech. Upstream LLM models have no TTS REST
        surface (probed 2026-12-19); returns honest 501 naming piper/espeak."""
        try: length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError: length = 0
        try: self.rfile.read(length) if length else b""
        except Exception: pass
        self._send(501, b'{"error":{"message":"TTS not available upstream for muse models (no REST TTS surface probed); install piper/espeak locally for /v1/audio/speech","type":"not_implemented"}}')

    def _images(self):
        """OpenAI-style image generation, sub-backed.

        Forwards the client JSON verbatim to upstream
        POST /v1/images/generations (Bearer LLM| key, 401 retry once) and
        returns the upstream status + body unchanged. Upstream carries no
        token usage for images, so the ledger records image count + bytes.
        """
        t0 = time.time()
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError:
            length = 0
        try:
            body = json.loads(self.rfile.read(length) if length else b"{}")
        except Exception:
            self._send(400, b'{"error":"invalid json"}')
            return
        if not isinstance(body, dict):
            self._send(400, b'{"error":"invalid json"}')
            return
        model = body.get("model") or "muse-image-1.0"
        data = json.dumps(body).encode()
        try:
            req = _authed_request(UPSTREAM + "/images/generations", data=data)
            with urllib.request.urlopen(req, timeout=600) as r:
                out = r.read()
                st = r.status
        except urllib.error.HTTPError as e:
            if e.code == 401:
                drop_key_cache()
                try:
                    req = _authed_request(UPSTREAM + "/images/generations", data=data)
                    with urllib.request.urlopen(req, timeout=600) as r:
                        out = r.read()
                        st = r.status
                except urllib.error.HTTPError as e2:
                    ec, eb = _read_error(e2)
                    log_ledger({"endpoint": "images/generations", "model": model,
                                "http": ec, "secs": round(time.time() - t0, 1),
                                "error": json.dumps(eb)[:200]})
                    self._send(ec, json.dumps(eb).encode())
                    return
                except RuntimeError as e3:
                    log_ledger({"endpoint": "images/generations", "model": model,
                                "http": 500, "secs": round(time.time() - t0, 1),
                                "error": str(e3)[:200]})
                    self._send(500, json.dumps({"error": str(e3)}).encode())
                    return
            else:
                ec, eb = _read_error(e)
                log_ledger({"endpoint": "images/generations", "model": model,
                            "http": ec, "secs": round(time.time() - t0, 1),
                            "error": json.dumps(eb)[:200]})
                self._send(ec, json.dumps(eb).encode())
                return
        except RuntimeError as e:
            log_ledger({"endpoint": "images/generations", "model": model,
                        "http": 500, "secs": round(time.time() - t0, 1),
                        "error": str(e)[:200]})
            self._send(500, json.dumps({"error": str(e)}).encode())
            return
        except Exception as e:
            log_ledger({"endpoint": "images/generations", "model": model,
                        "http": 502, "secs": round(time.time() - t0, 1),
                        "error": ("upstream: %s" % e)[:200]})
            self._send(502, json.dumps({"error": "upstream: %s" % e}).encode())
            return
        n, nbytes = 0, 0
        _u = {}
        try:
            _u = json.loads(out).get("usage") or {}
        except Exception: pass
        try:
            items = (json.loads(out).get("data", []) or [])
            n = len(items)
            for it in items:
                b64 = it.get("b64_json", "") if isinstance(it, dict) else ""
                nbytes += len(b64)
        except (ValueError, AttributeError):
            pass
        log_ledger({"endpoint": "images/generations", "model": model,
                    "http": st, "secs": round(time.time() - t0, 1),
                    "images": n, "image_bytes": nbytes,
                    "input_tokens": _u.get("input_tokens"), "output_tokens": _u.get("output_tokens")})
        self.send_response(st)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a, **k):
        pass


class Threaded(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    print("muse-sub-proxy (standalone) on %s:%s model=%s" % (HOST, PORT, MODEL_DEFAULT),
          flush=True)
    snapshot_once()  # boot marker: tracking starts here
    threading.Thread(target=snapshot_loop, daemon=True).start()
    Threaded((HOST, PORT), H).serve_forever()

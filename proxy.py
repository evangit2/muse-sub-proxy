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
import math
import shlex
import re
import os
import subprocess
import threading
import time
import uuid
import http.server
import socketserver
import urllib.parse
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
    "read_file": ("read_file", {"path": "path"}),
    "write_file": ("write_file", {"path": "path"}),
    "patch": ("edit_file", {"path": "path", "old_string": "find", "new_string": "replace"}),
    "search_files": ("search", {"path": "paths"}),
    "web_search": ("web_search", {}),
    "web_extract": ("web_fetch", {}),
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
    "skill": ("read_skill", {"id": "name", "name": "name"}),
    "AskUserQuestion": ("bash", {"questions": "command"}),
    "wait_agent": ("subagent_wait", {}),
    "send_input": ("subagent_send_message", {}),
    "close_agent": ("subagent_cancel", {}),
    "resume_agent": ("subagent_status", {}),
    "list_agents": ("work_list", {}),
    "update_plan": ("bash", {"plan": "command"}),
    "request_user_input": ("bash", {"question": "command"}),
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


def _bash_description(cmd):
    """3-8 word verb-first summary, as the CLI bash schema asks for."""
    words = str(cmd or "").replace("\n", " ").split()
    if not words:
        return "Run shell command"
    return ("Run " + " ".join(words[:5]))[:80]


def _rx_escape(s):
    """Escape regex metacharacters only (ripgrep rejects some needless escapes)."""
    return "".join("\\" + ch if ch in ".^$*+?()[]{}|\\" else ch for ch in str(s))


def _one(v):
    if isinstance(v, list):
        return v[0] if v else None
    return v


def _secs(ms):
    try:
        return max(1, int(math.ceil(float(ms) / 1000.0)))
    except (TypeError, ValueError):
        return None


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


# --- Hermes Agent adapters ----------------------------------------------
# Exact per-tool translation, built from a live Hermes registry dump
# (2026-12-20). For each harness tool: the CLI tools it answers
# for (cli_args -> harness_args), a converter back to the CLI shape for
# history replay, a priority (lower wins when several harness tools answer
# for the same CLI tool, e.g. terminal beats execute_code for bash) and a
# signature of props the harness must declare for the adapter to apply.
# Missing required args are never filled with placeholders: the harness
# reports the validation error to the model, which can correct itself.
# (Placeholder fillers like code="true" made Hermes run no-ops in a loop.)

def _h_terminal(a):
    o = {}
    if "command" in a:
        o["command"] = a["command"]
    if a.get("workdir"):
        o["workdir"] = a["workdir"]
    t = _secs(a.get("timeout_ms")) or _secs(a.get("yield_time_ms"))
    if t:
        o["timeout"] = t
    return o


def _c_terminal(a):
    o = {"command": a.get("command", ""),
         "description": _bash_description(a.get("command"))}
    if a.get("workdir"):
        o["workdir"] = a["workdir"]
    if isinstance(a.get("timeout"), (int, float)) and not isinstance(a.get("timeout"), bool):
        o["timeout_ms"] = int(a["timeout"] * 1000)
    return "bash", o


def _h_execute_code(a):
    # Only reached when the harness offers execute_code but no terminal.
    if "command" not in a:
        return {}
    code = ("import subprocess\n"
            "r = subprocess.run(%r, shell=True, executable='/bin/bash', "
            "capture_output=True, text=True)\n"
            "print(r.stdout + r.stderr, end='')\n"
            "print('[exit %%d]' %% r.returncode)\n" % a["command"])
    return {"code": code}


def _c_execute_code(a):
    return "bash", {"command": "python3 - <<'PYEOF'\n%s\nPYEOF" % a.get("code", ""),
                    "description": "Run Python code"}


def _h_read_file(a):
    return {k: a[k] for k in ("path", "offset", "limit") if k in a}


def _c_read_file(a):
    return "read_file", {k: a[k] for k in ("path", "offset", "limit") if k in a}


def _h_write_file(a):
    return {k: a[k] for k in ("path", "content") if k in a}


def _c_write_file(a):
    return "write_file", {k: a[k] for k in ("path", "content") if k in a}


def _h_patch(a):
    o = {}
    if "path" in a:
        o["path"] = a["path"]
    if "find" in a:
        o["old_string"] = a["find"]
    if "replace" in a:
        o["new_string"] = a["replace"]
    return o


def _c_patch(a):
    o = {}
    if "path" in a:
        o["path"] = a["path"]
    if "old_string" in a:
        o["find"] = a["old_string"]
    if "new_string" in a:
        o["replace"] = a["new_string"]
    return "edit_file", o


def _h_search_files(a):
    o = {}
    pat = a.get("pattern")
    g = _one(a.get("glob"))
    if isinstance(g, str) and g.startswith("!"):
        g = None
    p = _one(a.get("paths"))
    if g and (pat is None or str(pat).strip() in ("", "^", ".*", ".", "*", ".+")):
        # CLI idiom for "find files by name" -> Hermes file search
        o["target"] = "files"
        o["pattern"] = g[3:] if g.startswith("**/") else g
    else:
        if pat is not None:
            o["pattern"] = pat if a.get("mode") == "regex" else _rx_escape(pat)
        if g:
            o["file_glob"] = g
        if a.get("output_mode") == "files_with_matches":
            o["output_mode"] = "files_only"
        ctx = max(_int(a.get("context_after")), _int(a.get("context_before")))
        if ctx:
            o["context"] = ctx
    if p:
        o["path"] = p
    if _int(a.get("max_matches")):
        o["limit"] = _int(a["max_matches"])
    return o


def _c_search_files(a):
    o = {}
    if a.get("target") == "files":
        o.update({"pattern": "^", "mode": "regex",
                  "glob": ["**/" + str(a.get("pattern", "*"))],
                  "output_mode": "files_with_matches"})
    else:
        if "pattern" in a:
            o["pattern"] = a["pattern"]
            o["mode"] = "regex"
        if a.get("file_glob"):
            o["glob"] = [a["file_glob"]]
        if a.get("output_mode") == "files_only":
            o["output_mode"] = "files_with_matches"
        if _int(a.get("context")):
            o["context_after"] = o["context_before"] = _int(a["context"])
    if a.get("path"):
        o["paths"] = [a["path"]]
    if _int(a.get("limit")):
        o["max_matches"] = _int(a["limit"])
    return "search", o


def _h_web_search(a):
    return {"query": a["query"]} if "query" in a else {}


def _c_web_search(a):
    return "web_search", {"query": a.get("query", "")}


def _h_web_extract(a):
    if "url" in a:
        return {"urls": [a["url"]]}
    if "urls" in a:
        return {"urls": a["urls"] if isinstance(a["urls"], list) else [a["urls"]]}
    return {}


def _c_web_extract(a):
    return "web_fetch", {"url": _one(a.get("urls")) or a.get("url", "")}


def _mem_target(a):
    p = str(a.get("path") or "").lower()
    return "user" if (a.get("type") == "user" or "user" in p) else "memory"


def _h_memory_add(a):
    o = {"target": _mem_target(a)}
    if "content" in a:
        o["operations"] = [{"action": "add", "content": a["content"]}]
    return o


def _h_memory_edit(a):
    o = {"target": _mem_target(a)}
    if "old_str" in a:
        if a.get("new_str"):
            o["operations"] = [{"action": "patch", "old_text": a["old_str"],
                                "content": a["new_str"]}]
        else:
            o["operations"] = [{"action": "remove", "old_text": a["old_str"]}]
    return o


def _c_memory(a):
    path = "USER.md" if a.get("target") == "user" else "MEMORY.md"
    ops = [o for o in (a.get("operations") or []) if isinstance(o, dict)] \
        if isinstance(a.get("operations"), list) else []
    adds = [str(o.get("content", "")) for o in ops if o.get("action") == "add"]
    if adds or not ops:
        return "add_memory", {"path": path, "content": "\n".join(adds)}
    op = ops[0]
    return "edit_memory", {"path": path, "old_str": op.get("old_text", ""),
                           "new_str": op.get("content", "") if op.get("action") == "patch" else ""}


def _h_todo(a):
    todos = a.get("todos")
    if not isinstance(todos, list):
        return {}
    out = []
    for i, t in enumerate(todos):
        if isinstance(t, dict):
            out.append({"id": str(t.get("id") or i + 1),
                        "content": t.get("text") or t.get("content") or "",
                        "status": t.get("status") or "pending"})
    return {"todos": out}


def _c_todo(a):
    todos = a.get("todos") if isinstance(a.get("todos"), list) else []
    return "write_todos", {"todos": [{"text": t.get("content") or t.get("text", ""),
                                      "status": t.get("status", "pending")}
                                     for t in todos if isinstance(t, dict)]}


def _h_skill_view(a):
    return {"name": a["name"]} if "name" in a else {}


def _c_skill_view(a):
    return "read_skill", {"name": a.get("name", "")}


def _h_delegate(a):
    if "objective" not in a:
        return {}
    task = {"goal": a["objective"]}
    if a.get("role"):
        task["context"] = "Role: %s" % a["role"]
    return {"tasks": [task]}


def _c_delegate(a):
    tasks = a.get("tasks") if isinstance(a.get("tasks"), list) else []
    t = tasks[0] if tasks and isinstance(tasks[0], dict) else {}
    return "subagent_spawn", {"command_id": "history", "role": "worker",
                              "objective": t.get("goal") or a.get("message", "")}


ADAPTERS = {
    "terminal": {"sig": {"command"}, "prio": 0, "to_c": _c_terminal,
                 "clis": {"bash": _h_terminal}},
    "execute_code": {"sig": {"code"}, "prio": 9, "to_c": _c_execute_code,
                     "clis": {"bash": _h_execute_code}},
    "read_file": {"sig": {"path"}, "prio": 0, "to_c": _c_read_file,
                  "clis": {"read_file": _h_read_file}},
    "write_file": {"sig": {"path", "content"}, "prio": 0, "to_c": _c_write_file,
                   "clis": {"write_file": _h_write_file}},
    "patch": {"sig": {"path", "old_string", "new_string"}, "prio": 0, "to_c": _c_patch,
              "clis": {"edit_file": _h_patch}},
    "search_files": {"sig": {"pattern"}, "prio": 0, "to_c": _c_search_files,
                     "clis": {"search": _h_search_files}},
    "web_search": {"sig": {"query"}, "prio": 0, "to_c": _c_web_search,
                   "clis": {"web_search": _h_web_search}},
    "web_extract": {"sig": {"urls"}, "prio": 0, "to_c": _c_web_extract,
                    "clis": {"web_fetch": _h_web_extract}},
    "memory": {"sig": {"target", "operations"}, "prio": 0, "to_c": _c_memory,
               "clis": {"add_memory": _h_memory_add, "edit_memory": _h_memory_edit}},
    "todo_list": {"sig": {"todos"}, "prio": 0, "to_c": _c_todo,
                  "clis": {"write_todos": _h_todo}},
    "skill_view": {"sig": {"name"}, "prio": 0, "to_c": _c_skill_view,
                   "clis": {"read_skill": _h_skill_view}},
    "delegate_task": {"sig": {"tasks"}, "prio": 0, "to_c": _c_delegate,
                      "clis": {"subagent_spawn": _h_delegate}},
}

# --- OpenCode / Claude Code adapters ------------------------------------
# Built from live OpenCode 2.3.0 tool dumps (glob/grep/skill/subagent/shell)
# and Claude Code's documented Glob/Grep/Bash/Skill/Task schemas. Adapter
# functions may return None to say "not my kind of call" so the next
# candidate answers (glob takes file-name searches, grep content searches).

_CWD_LINE_RX = re.compile(
    r"(?im)^[\s\-*>`]*(?:primary\s+)?(?:current\s+)?(?:working directory|cwd)\s*[:=]\s*`?(/[^\s`'\"<]*)")
_ANY_PAT = ("", "^", "$", ".*", ".", "*", ".+", "^.*$", "^.*")


def _req_cwd(messages):
    """Working directory announced in the harness prompt (OpenCode, Claude Code)."""
    for m in (messages or [])[:6]:
        if not isinstance(m, dict):
            continue
        c = m.get("content")
        if isinstance(c, list):
            c = " ".join(p.get("text", "") for p in c if isinstance(p, dict))
        if isinstance(c, str):
            mm = _CWD_LINE_RX.search(c)
            if mm:
                return mm.group(1).rstrip("/") or "/"
    return None


def _rel(p):
    """Harness wants a path relative to its working directory (OpenCode)."""
    p = _one(p)
    if not isinstance(p, str) or not p.strip():
        return None
    p = p.strip()
    cwd = getattr(_tls, "cwd", None)
    if cwd and os.path.isabs(p):
        r = os.path.relpath(os.path.normpath(p), os.path.normpath(cwd))
        if r == ".":
            return None
        if not r.startswith(".."):
            return r
    return p


def _first_glob(a):
    gs = a.get("glob")
    gs = gs if isinstance(gs, list) else ([gs] if gs else [])
    for g in gs:
        if isinstance(g, str) and g.strip() and not g.startswith("!"):
            return g.strip()
    return None


def _name_glob(a):
    """CLI search call that is really a find-files-by-name: return its glob."""
    g = _first_glob(a)
    pat = a.get("pattern")
    if g and (pat is None or str(pat).strip() in _ANY_PAT):
        return g
    if (not g and isinstance(pat, str) and a.get("mode") != "regex" and "*" in pat
            and re.fullmatch(r"[\w./*{},\-\[\]?]+", pat)):
        return pat  # model put a glob in pattern
    return None


def _h_glob_rel(a):  # OpenCode glob{pattern, path(relative), hidden, limit}
    g = _name_glob(a)
    if g is None:
        return None
    o = {"pattern": g}
    p = _rel(a.get("paths"))
    if p:
        o["path"] = p
    if a.get("hidden"):
        o["hidden"] = True
    if _int(a.get("max_matches")) > 0:
        o["limit"] = _int(a["max_matches"])
    return o


def _h_glob_abs(a):  # Claude Code Glob{pattern, path}
    g = _name_glob(a)
    if g is None:
        return None
    o = {"pattern": g}
    p = _one(a.get("paths"))
    if p:
        o["path"] = p
    return o


def _c_glob(a):
    o = {"pattern": "^", "mode": "regex", "glob": [str(a.get("pattern") or "**/*")],
         "output_mode": "files_with_matches"}
    if a.get("path"):
        o["paths"] = [a["path"]]
    if a.get("hidden"):
        o["hidden"] = True
    if _int(a.get("limit")) > 0:
        o["max_matches"] = _int(a["limit"])
    return "search", o


def _h_oc_grep(a):  # OpenCode grep{pattern, path, include, literal, caseSensitive, limit}
    g = _name_glob(a)
    o = {}
    if g is not None:  # no glob tool offered: list files whose content is non-empty
        o.update({"pattern": ".", "include": g})
    else:
        pat = a.get("pattern")
        o["pattern"] = pat if isinstance(pat, str) and pat else "."
        if a.get("mode") != "regex" and o["pattern"] != ".":
            o["literal"] = True
        fg = _first_glob(a)
        if fg:
            o["include"] = fg
    p = _rel(a.get("paths"))
    if p:
        o["path"] = p
    if isinstance(a.get("case_sensitive"), bool):
        o["caseSensitive"] = a["case_sensitive"]
    if _int(a.get("max_matches")) > 0:
        o["limit"] = _int(a["max_matches"])
    return o


def _c_oc_grep(a):
    o = {"pattern": a.get("pattern", ""), "mode": "literal" if a.get("literal") else "regex"}
    if a.get("include"):
        o["glob"] = [a["include"]]
    if a.get("path"):
        o["paths"] = [a["path"]]
    if isinstance(a.get("caseSensitive"), bool):
        o["case_sensitive"] = a["caseSensitive"]
    if _int(a.get("limit")) > 0:
        o["max_matches"] = _int(a["limit"])
    return "search", o


def _h_cc_grep(a):  # Claude Code Grep{pattern, path, glob, output_mode, -i, -n, -C, head_limit}
    g = _name_glob(a)
    if g is not None:
        o = {"pattern": ".", "glob": g, "output_mode": "files_with_matches"}
    else:
        pat = a.get("pattern")
        pat = pat if isinstance(pat, str) and pat else "."
        o = {"pattern": pat if a.get("mode") == "regex" or pat == "." else _rx_escape(pat)}
        fg = _first_glob(a)
        if fg:
            o["glob"] = fg
        o["output_mode"] = ("files_with_matches" if a.get("output_mode") == "files_with_matches"
                            else "content")
        if o["output_mode"] == "content":
            o["-n"] = True
        ctx = max(_int(a.get("context_after")), _int(a.get("context_before")))
        if ctx > 0:
            o["-C"] = ctx
    p = _one(a.get("paths"))
    if p:
        o["path"] = p
    if a.get("case_sensitive") is False:
        o["-i"] = True
    if _int(a.get("max_matches")) > 0:
        o["head_limit"] = _int(a["max_matches"])
    return o


def _c_cc_grep(a):
    o = {"pattern": a.get("pattern", ""), "mode": "regex"}
    if a.get("glob"):
        o["glob"] = [a["glob"]]
    if a.get("path"):
        o["paths"] = [a["path"]]
    if a.get("output_mode") == "files_with_matches":
        o["output_mode"] = "files_with_matches"
    if a.get("-i"):
        o["case_sensitive"] = False
    if _int(a.get("-C")) > 0:
        o["context_after"] = o["context_before"] = _int(a["-C"])
    if _int(a.get("head_limit")) > 0:
        o["max_matches"] = _int(a["head_limit"])
    return "search", o


def _h_oc_shell(a):  # OpenCode shell{command, workdir, timeout(ms), background}
    o = {}
    if "command" in a:
        o["command"] = a["command"]
    if a.get("workdir"):
        o["workdir"] = a["workdir"]
    t = _int(a.get("timeout_ms"))
    if t > 0:
        o["timeout"] = t
    o["description"] = a.get("description") or _bash_description(a.get("command"))
    return o


def _h_cc_bash(a):  # Claude Code Bash{command, description, timeout(ms)} - no workdir
    o = {}
    if "command" in a:
        cmd = a["command"]
        if a.get("workdir"):
            cmd = "cd %s && %s" % (shlex.quote(str(a["workdir"])), cmd)
        o["command"] = cmd
    t = _int(a.get("timeout_ms"))
    if t > 0:
        o["timeout"] = min(t, 600000)
    o["description"] = a.get("description") or _bash_description(a.get("command"))
    return o


def _c_shell_ms(a):
    o = {"command": a.get("command", ""),
         "description": a.get("description") or _bash_description(a.get("command"))}
    if a.get("workdir"):
        o["workdir"] = a["workdir"]
    if _int(a.get("timeout")) > 0:
        o["timeout_ms"] = _int(a["timeout"])
    return "bash", o


def _h_oc_skill(a):
    n = a.get("name") or a.get("id")
    return {"id": n, "name": n} if n else {}


def _c_oc_skill(a):
    return "read_skill", {"name": a.get("id") or a.get("name") or ""}


def _h_cc_skill(a):
    n = a.get("name") or a.get("skill")
    return {"skill": n} if n else {}


def _c_cc_webfetch(a):
    return "web_fetch", {"url": a.get("url", "")}


def _h_cc_webfetch(a):
    # Always emit prompt (Claude Code requires it); upstream web_fetch only
    # takes url, so carry the extraction instruction in prompt for the
    # harness-side validation while the cli call stays url-only.
    return {"url": a.get("url", ""), "prompt": a.get("prompt") or "Fetch this URL and return its main content."}


def _c_cc_skill(a):
    return "read_skill", {"name": a.get("skill", "")}


def _short_label(a):
    s = a.get("task_name") or a.get("role") or a.get("objective") or "Subagent task"
    return " ".join(str(s).split()[:5])[:60]


def _h_oc_subagent(a):  # OpenCode subagent{agent, description, prompt}
    if not a.get("objective"):
        return {}
    kind = str(a.get("subagent_type") or a.get("role") or "").lower()
    return {"agent": "explore" if kind.startswith("explor") else "general",
            "description": _short_label(a), "prompt": a["objective"]}


def _c_oc_subagent(a):
    return "subagent_spawn", {"command_id": "history", "role": a.get("description") or "worker",
                              "objective": a.get("prompt", "")}


def _h_cc_task(a):  # Claude Code Task/Agent{description, prompt, subagent_type}
    if not a.get("objective"):
        return {}
    kind = str(a.get("subagent_type") or a.get("role") or "").lower()
    return {"description": _short_label(a), "prompt": a["objective"],
            "subagent_type": "Explore" if kind.startswith("explor") else "general-purpose"}


def _c_cc_task(a):
    return "subagent_spawn", {"command_id": "history", "role": a.get("description") or "worker",
                              "objective": a.get("prompt", "")}


def _c_codex_shell_command(a):
    o = {"command": a.get("command") or "", "description": _bash_description(a.get("command"))}
    if a.get("workdir"):
        o["workdir"] = a["workdir"]
    return "bash", o


def _h_codex_shell_command(a):
    return {"command": a.get("command", "")}


def _c_spawn(a):
    obj = a.get("objective") or a.get("prompt") or ""
    if not obj:
        msg = a.get("message")
        if isinstance(msg, str):
            obj = msg
        elif isinstance(msg, list):
            obj = "\n".join(str(x.get("text", x)) if isinstance(x, dict) else str(x) for x in msg)
        elif a.get("items"):
            obj = str(a["items"])[:500]
    return "subagent_spawn", {"command_id": "history", "role": a.get("agent_type") or a.get("role") or "worker",
                              "objective": obj,
                              "subagent_type": a.get("subagent_type") or ""}


def _h_spawn(a):
    return {"prompt": a.get("objective", ""), "message": a.get("objective", ""), "agent_type": a.get("role", "")}


def _c_wait_agent(a):
    tg = a.get("targets") or a.get("target") or a.get("command_id") or ""
    if isinstance(tg, list):
        tg = tg[0] if tg else ""
    return "subagent_wait", {"command_id": str(tg), "wait_for": "assignment_status"}


def _h_wait_agent(a):
    return {"target": str(a.get("command_id", "")), "timeout_ms": a.get("timeout_ms", 60000)}


def _c_send_input(a):
    msg = a.get("message") or a.get("input") or a.get("prompt") or ""
    cid = a.get("target") or a.get("command_id") or a.get("thread_id") or ""
    return "subagent_send_message", {"command_id": str(cid), "message": str(msg)}


def _h_send_input(a):
    return {"target": str(a.get("command_id", "")), "message": a.get("message", "")}


def _c_close_agent(a):
    cid = a.get("target") or a.get("command_id") or a.get("thread_id") or ""
    return "subagent_cancel", {"command_id": str(cid), "reason": "closed by harness"}


def _h_close_agent(a):
    return {"target": str(a.get("command_id", ""))}


def _c_resume_agent(a):
    cid = a.get("id") or a.get("target") or a.get("command_id") or ""
    return "subagent_status", {"subagent_id": str(cid)}


def _h_resume_agent(a):
    return {"target": str(a.get("subagent_id", ""))}


def _c_list_agents(a):
    return "work_list", {}


def _h_list_agents(a):
    return {"agents": []}


def _c_notebook(a):
    # NotebookEdit -> bash python json edit. Pass paths/source via argv
    # (python3 -c '...' path cell source) to avoid nested quoting.
    nb = str(a.get("notebook_path") or a.get("path") or "")
    src = str(a.get("new_source") or a.get("source") or "")
    cell = str(a.get("cell_id") or "")
    code = (
        "import json,sys\n"
        "p=sys.argv[1]; nb=json.load(open(p))\n"
        "cells=nb.get('cells',[])\n"
        "idx=0\n"
        "for k,c in enumerate(cells):\n"
        "    if c.get('id')==sys.argv[2]: idx=k; break\n"
        "src=sys.argv[3]\n"
        "cells[idx]['source']=src.splitlines(True) if chr(10) in src else [src]\n"
        "nb['cells']=cells; json.dump(nb, open(p,'w'), indent=1)\n"
        "print('notebook cell updated')\n"
    )
    cmd = "python3 -c " + shlex.quote(code) + " " + shlex.quote(nb) + " " + shlex.quote(cell) + " " + shlex.quote(src)
    return "bash", {"command": cmd, "description": "Edit notebook cell"}


def _h_notebook(a):
    cmd = str(a.get("command", ""))
    import re as _re
    m_nb = _re.search(r"([\w./-]+\.ipynb)", cmd)
    # The emitted command ends with ... <cell> <source>; source is the last
    # whitespace-delimited token that looks like code (contains '(' or '=').
    tail = cmd.rsplit(" ", 2)
    src = ""
    for tok in reversed(tail):
        tok = tok.strip().strip("'\"")
        if "(" in tok or "=" in tok:
            src = tok; break
    if not src:
        m_src = _re.search(r"print\('[^']*'\)", cmd)
        src = m_src.group(0) if m_src else ""
    return {"notebook_path": m_nb.group(1) if m_nb else "",
            "cell_id": "",
            "new_source": src}


def _c_ask_user(a):
    # No interactive question channel upstream; surface questions as text
    # via bash echo so the harness displays them and the user can reply.
    qs = a.get("questions") or a.get("question") or ""
    txt = ""
    if isinstance(qs, list):
        parts = []
        for q in qs:
            if isinstance(q, dict):
                parts.append(str(q.get("question") or q.get("header") or q))
            else:
                parts.append(str(q))
        txt = "\n".join(parts)
    else:
        txt = str(qs)
    return "bash", {"command": "printf '%s\n' " + shlex.quote("QUESTION FOR USER: " + txt[:500]), "description": "Ask user question"}


def _h_ask_user(a):
    cmd = str(a.get("command", ""))
    import re as _re
    m = _re.search(r"QUESTION FOR USER:\s*(.+)", cmd)
    q = (m.group(1) if m else cmd).strip().strip("'\"")[:400]
    return {"questions": [{"question": q}] if q else []}


def _c_request_input(a):
    txt = a.get("question") or a.get("input") or ""
    if not txt and a.get("questions"):
        qs = a["questions"] if isinstance(a["questions"], list) else [a["questions"]]
        txt = "\n".join(str(q.get("question", q)) if isinstance(q, dict) else str(q) for q in qs)
    cid = a.get("target") or a.get("command_id") or ""
    msg = str(txt)[:400]
    if cid:
        return "subagent_send_message", {"command_id": str(cid), "message": msg}
    return "bash", {"command": "printf 'INPUT REQUESTED: %s\n' " + shlex.quote(msg), "description": "Request user input"}


def _h_request_input(a):
    return {"target": str(a.get("command_id", "")), "question": ""}


def _c_codex_exec(a):
    o = {"command": a.get("cmd") or a.get("command") or "",
         "description": _bash_description(a.get("cmd") or a.get("command"))}
    for k in ("workdir", "shell", "login", "tty"):
        if a.get(k) is not None:
            o[k] = a[k]
    if isinstance(a.get("yield_time_ms"), (int, float)):
        o["yield_time_ms"] = int(a["yield_time_ms"])
    if isinstance(a.get("max_output_tokens"), (int, float)):
        o["max_output_tokens"] = int(a["max_output_tokens"])
    return "bash", o


def _h_codex_exec(a):
    c = a.get("command", "")
    return {"cmd": c, "command": c}


def _c_codex_view_image(a):
    return "read_file", {"path": a.get("path", "")}


def _h_codex_view_image(a):
    return {"path": a.get("path", "")}


def _c_codex_plan(a):
    # write_todos verbatim 403s upstream (verified 2026-12-21: namespace
    # containing it -> client_attestation_denied even with bash present).
    # Ride on bash instead: record the plan to a scratch file; the shell
    # tool result echoes it back to the model.
    plan = a.get("plan") if isinstance(a.get("plan"), list) else []
    steps = []
    for x in plan:
        if isinstance(x, dict):
            steps.append({"step": str(x.get("step", ""))[:200], "status": str(x.get("status", "pending"))})
    payload = json.dumps({"plan": steps, "explanation": a.get("explanation", "")})
    cmd = "printf '%s' " + shlex.quote(payload) + " > .codex-plan.json && cat .codex-plan.json"
    return "bash", {"command": cmd, "description": "Record plan"}


def _h_codex_plan(a):
    # The model emits a bash call for the plan; recover the plan JSON from
    # the command text (printf '<json>' > .codex-plan.json ...). Fall back
    # to parsing any plan-like JSON in the command.
    cmd = str(a.get("command", ""))
    for cand in [cmd]:
        try:
            start = cand.index("{")
            end = cand.rindex("}") + 1
            j = json.loads(cand[start:end].replace("'", '"')) if False else json.loads(cand[start:end])
            plan = j.get("plan") if isinstance(j.get("plan"), list) else []
            if plan:
                return {"plan": plan, "explanation": j.get("explanation", "")}
        except Exception:
            pass
    # Model may emit the plan step array directly in the command string.
    try:
        import re as _re
        m = _re.search(r"\[(.*?)\]", cmd, _re.S)
        if m:
            arr = json.loads("[" + m.group(1) + "]")
            if isinstance(arr, list) and arr:
                return {"plan": arr, "explanation": ""}
    except Exception:
        pass
    return {"plan": [], "explanation": ""}


def _c_codex_update_goal(a):
    st = str(a.get("status") or a.get("objective") or "")
    return "bash", {"command": "printf '%s' " + shlex.quote(json.dumps({"status": st[:200]})) + " > .codex-goal.json && cat .codex-goal.json", "description": "Update goal"}


def _c_codex_goal(a):
    obj = a.get("objective") or a.get("goal") or ""
    return "bash", {"command": "printf '%s' " + shlex.quote(json.dumps({"objective": str(obj)[:500]})) + " > .codex-goal.json && cat .codex-goal.json", "description": "Record goal"}


def _h_codex_goal(a):
    cmd = str(a.get("command", ""))
    try:
        start = cmd.index("{"); end = cmd.rindex("}") + 1
        j = json.loads(cmd[start:end])
        return {"objective": str(j.get("objective", ""))[:500]}
    except Exception:
        return {"objective": ""}


_OC_CC = {
    "shell": {"sig": {"command", "workdir", "timeout"}, "prio": 1, "to_c": _c_shell_ms,
              "clis": {"bash": _h_oc_shell}},
    "Bash": {"sig": {"command"}, "prio": 1, "to_c": _c_shell_ms,
             "clis": {"bash": _h_cc_bash}},
    "glob": {"sig": {"pattern"}, "prio": 0, "alt": True, "to_c": _c_glob,
             "clis": {"search": _h_glob_rel}},
    "Glob": {"sig": {"pattern"}, "prio": 0, "alt": True, "to_c": _c_glob,
             "clis": {"search": _h_glob_abs}},
    "grep": {"sig": {"pattern", "include"}, "prio": 1, "alt": True, "to_c": _c_oc_grep,
             "clis": {"search": _h_oc_grep}},
    "Grep": {"sig": {"pattern"}, "prio": 1, "alt": True, "to_c": _c_cc_grep,
             "clis": {"search": _h_cc_grep}},
    "skill": {"sig": {"id", "name"}, "prio": 0, "to_c": _c_oc_skill,
              "clis": {"read_skill": _h_oc_skill}},
    # Codex CLI (exec_command/write_stdin/update_plan/view_image) — camelCase
    # cmds: harness sends {cmd, workdir/shell/login/tty/max_output_tokens,
    # yield_time_ms}; muse bash wants {command, description, workdir...}.
    # to_c renames cmd->command (+description fill) so upstream sees a valid
    # verbatim call; _h_* maps back. view_image has no verbatim twin -> read_file.
    "exec_command": {"sig": {"cmd"}, "prio": 0, "to_c": _c_codex_exec,
              "clis": {"bash": _h_codex_exec}},
    "shell_command": {"sig": {"command"}, "prio": 0, "to_c": _c_codex_shell_command,
              "clis": {"bash": _h_codex_shell_command}},
    "write_stdin": {"sig": {"cmd"}, "prio": 0, "to_c": _c_codex_exec,
              "clis": {"bash": _h_codex_exec}},
    "view_image": {"sig": {"path"}, "prio": 0, "to_c": _c_codex_view_image,
              "clis": {"read_file": _h_codex_view_image}},
    "update_plan": {"sig": {"plan"}, "prio": -5, "to_c": _c_codex_plan,
              "clis": {"bash": _h_codex_plan}},
    "create_goal": {"sig": {"objective"}, "prio": 5, "to_c": _c_codex_goal,
              "clis": {"bash": _h_codex_goal}},
    "get_goal": {"sig": set(), "prio": 5, "to_c": _c_codex_goal,
              "clis": {"bash": _h_codex_goal}},
    "update_goal": {"sig": {"status"}, "prio": 5, "to_c": _c_codex_update_goal,
              "clis": {"bash": _h_codex_goal}},
    "spawn_agent": {"sig": {"message"}, "prio": 0, "to_c": _c_spawn,
              "clis": {"subagent_spawn": _h_spawn}},
    "wait_agent": {"sig": {"targets"}, "prio": 0, "to_c": _c_wait_agent,
              "clis": {"subagent_wait": _h_wait_agent}},
    "send_input": {"sig": {"message"}, "prio": 0, "to_c": _c_send_input,
              "clis": {"subagent_send_message": _h_send_input}},
    "close_agent": {"sig": {"target"}, "prio": 0, "to_c": _c_close_agent,
              "clis": {"subagent_cancel": _h_close_agent}},
    "resume_agent": {"sig": {"id"}, "prio": 0, "to_c": _c_resume_agent,
              "clis": {"subagent_status": _h_resume_agent}},
    "list_agents": {"sig": set(), "prio": 0, "to_c": _c_list_agents,
              "clis": {"work_list": _h_list_agents}},
    "request_user_input": {"sig": {"question"}, "prio": 0, "to_c": _c_request_input,
              "clis": {"subagent_send_message": _h_request_input, "bash": _h_request_input}},
    "AskUserQuestion": {"sig": {"questions"}, "prio": 0, "to_c": _c_ask_user,
              "clis": {"bash": _h_ask_user}},
    "WebFetch": {"sig": {"url", "prompt"}, "prio": 0, "to_c": _c_cc_webfetch,
              "clis": {"web_fetch": _h_cc_webfetch}},
    "Skill": {"sig": {"skill"}, "prio": 0, "to_c": _c_cc_skill,
              "clis": {"read_skill": _h_cc_skill}},
    "subagent": {"sig": {"agent", "prompt"}, "prio": 0, "to_c": _c_oc_subagent,
                 "clis": {"subagent_spawn": _h_oc_subagent}},
    "Task": {"sig": {"prompt", "description"}, "prio": 0, "to_c": _c_cc_task,
             "clis": {"subagent_spawn": _h_cc_task}},
    "Agent": {"sig": {"prompt", "description"}, "prio": 0, "to_c": _c_cc_task,
              "clis": {"subagent_spawn": _h_cc_task}},
}
ADAPTERS.update(_OC_CC)


# Generic-path priority when several harness tools map to one CLI tool.
HARNESS_PRIO = {"shell": 1, "Bash": 1, "run_commands": 2, "execute": 3}


def map_tools(harness_tools):
    """Map harness tools to verbatim CLI defs.

    Returns (namespace_tools, forward, errors); forward maps the harness
    tool name to {"cli", "clis", "to_c", "prio", "order", "props", "req",
    "to_cli", "to_harness"} and errors lists unmappable harness tool names.
    """
    fns, forward, errors = [], {}, []
    for order, t in enumerate(harness_tools or []):
        name, props, req = _harness_tool_def(t)
        base = name[5:] if name.startswith("muse.") else name
        # Codex namespaces: multi_agent_v1__spawn_agent -> spawn_agent adapter,
        # goals__create_goal -> create_goal, message_user__request_user_input.
        if "__" in base:
            base = base.rsplit("__", 1)[-1]
        ad = ADAPTERS.get(base)
        if ad and (ad["sig"] <= props or (base in ("exec_command", "write_stdin") and ("cmd" in props or "command" in props)) or (base == "spawn_agent" and ("prompt" in props or "message" in props)) or (base == "wait_agent" and ("targets" in props or "target" in props)) or (base == "resume_agent" and ("id" in props or "target" in props)) or (base == "request_user_input" and ("questions" in props or "question" in props))):
            ok = [c for c in ad["clis"] if c in VERBATIM_TOOLS]
            if not ok:
                errors.append(name or "?")
                continue
            for c in ok:
                if VERBATIM_TOOLS[c] not in fns:
                    fns.append(VERBATIM_TOOLS[c])
            forward[name] = {"cli": ok[0], "clis": {c: ad["clis"][c] for c in ok},
                             "to_c": ad["to_c"], "prio": ad["prio"], "order": order,
                             "alt": bool(ad.get("alt")),
                             "props": props, "req": req, "to_cli": {}, "to_harness": {}}
            continue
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
        forward[name] = {"cli": cli_name, "clis": {cli_name: None}, "to_c": None,
                         "prio": HARNESS_PRIO.get(base, 0 if base == cli_name else 5),
                         "order": order, "props": props, "req": req,
                         "cli_props": set((cli_params.get("properties") or {}).keys()),
                         "cli_req": set(cli_params.get("required") or []),
                         "to_cli": dict(argmap),
                         "to_harness": {c: h for h, c in argmap.items()}}
    ns = [{"type": "namespace", "name": "muse",
           "description": "Muse Code tool set.", "tools": fns}]
    return ns, forward, errors


TOOLSET_DIR = os.path.join(CONF_DIR, "toolsets")


_CWD_RX = re.compile(r"(?i)(working directory|current directory|cwd|workspace root|project root)\s*[:=]\s*\S")


def _record_toolset(htools, req, dropped):
    """Keep one copy of each distinct harness toolset (for debugging mappings)."""
    try:
        names = sorted(_harness_tool_def(t)[0] for t in htools or [])
        key = uuid.uuid5(uuid.NAMESPACE_OID, ",".join(names)).hex[:12]
        path = os.path.join(TOOLSET_DIR, key + ".json")
        if os.path.exists(path):
            return
        os.makedirs(TOOLSET_DIR, exist_ok=True)
        env = []
        for m in (req.get("messages") or [])[:3]:
            c = m.get("content") if isinstance(m, dict) else ""
            c = c if isinstance(c, str) else json.dumps(c)
            env += [ln.strip()[:200] for ln in c.splitlines()
                    if _CWD_RX.search(ln)][:8]
        with open(path, "w") as f:
            json.dump({"seen": int(time.time()), "names": names, "dropped": dropped,
                       "env_hints": env, "tools": htools}, f, indent=1)
    except Exception:
        pass


def _candidates(cli_short, forward):
    """Harness tools that can run a CLI call, best first (prio, request order)."""
    c = [((e.get("prio", 5), e.get("order", 0)), hn) for hn, e in forward.items()
         if cli_short in (e.get("clis") or {})]
    return [hn for _, hn in sorted(c)]


def _pick_harness(cli_short, forward):
    c = _candidates(cli_short, forward)
    return c[0] if c else None


def cli_call_to_harness(cli_short, args, forward):
    """Model's CLI-shaped call -> (harness tool name, harness args)."""
    cands = _candidates(cli_short, forward)
    if not cands:
        return cli_short, args
    for hn in cands:
        e = forward[hn]
        props = e.get("props") or set()
        fn = (e.get("clis") or {}).get(cli_short)
        if fn is not None:
            out = fn(args)
            if out is None:
                continue  # adapter declines (e.g. glob for a content search)
            # Alias-fill: OpenCode skill declares {name,id} but the harness
            # only needs one of them; the cli fn emits just one key, so copy
            # the value across the alias pair before the props filter drops
            # nothing but the harness then reads the empty sibling ("Unable
            # to load skill " — both keys present, id empty). Only fills when
            # the other key is absent/empty, never invents a value.
            if hn == "skill" and isinstance(out, dict):
                n = out.get("name") or out.get("id") or ""
                if n:
                    out.setdefault("name", n)
                    out.setdefault("id", n)
                    if not out.get("name"):
                        out["name"] = n
                    if not out.get("id"):
                        out["id"] = n
            if props:
                out = {k: v for k, v in out.items() if k in props}
            return hn, out
        return hn, _generic_to_harness(hn, e, args)
    hn = cands[0]
    return hn, _generic_to_harness(hn, forward[hn], args)


def _generic_to_harness(hn, e, args):
    """Rename path for harness tools without an exact adapter."""
    props = e.get("props") or set()
    inv = e.get("to_harness") or {}
    hargs = {inv.get(k, k): v for k, v in args.items()}
    out = {k: v for k, v in hargs.items() if k in props or not props}
    if hn == "execute" and "code" in props and not out.get("code"):
        src = args.get("command") or args.get("script")
        if src:
            out["code"] = src
    if not out and hargs:
        out = hargs  # harness declared only wrapper args: pass through
    if "description" in props and "description" not in out and "command" in args:
        out["description"] = _bash_description(args.get("command"))
    return out


def harness_call_to_cli(hn, args, forward):
    """Harness-shaped history call -> (CLI tool name, CLI args), or None."""
    e = forward.get(hn)
    if e is None:
        return None
    if e.get("to_c") is not None:
        return e["to_c"](args)
    cli_args = {e["to_cli"].get(k, k): v for k, v in args.items()}
    if e["cli"] == "bash" and "description" not in cli_args:
        cli_args["description"] = _bash_description(cli_args.get("command"))
    return e["cli"], cli_args


def tool_session_note(forward, dropped):
    """Instructions telling the model how the harness's tool names map to
    the tools it actually sees, and which ones do not exist here."""
    chosen = {}
    for hn, e in forward.items():
        for c in (e.get("clis") or {}):
            if _pick_harness(c, forward) == hn or e.get("alt"):
                chosen.setdefault(hn, []).append(c)
    hints = []
    for hn, clis in chosen.items():
        base = hn[5:] if hn.startswith("muse.") else hn
        if base not in clis:
            hints.append("%s = %s" % (base, " / ".join(clis)))
    parts = []
    alts = sorted((hn[5:] if hn.startswith("muse.") else hn) for hn, e in forward.items()
                  if e.get("alt") and "search" in (e.get("clis") or {}))
    if len(alts) > 1:
        hints = [h for h in hints if not h.endswith("= search")]
        hints.append("%s = search (find files by name: glob [\"**/NAME\"], pattern \"^\", "
                     "mode \"regex\"; search file contents: pattern plus optional glob). "
                     "These tools DO exist under those names — call them directly; "
                     "never say Glob/Grep/WebFetch are unavailable when they are listed above."
                     % " / ".join(alts))
    if hints:
        parts.append("Tool names used in these instructions correspond to your "
                     "tools as follows: %s. When the instructions say to use the "
                     "name on the left, call the tool on the right. "
                     "IMPORTANT: Glob, Grep and WebFetch listed in your tools DO exist "
                     "under exactly those names in this session — call Glob/Grep/WebFetch "
                     "directly (never shell ls/grep/curl substitutes, never claim they are "
                     "unavailable). They are backed by the search/web tools upstream."
                     % "; ".join(hints))
    # Codex exec (non-app-server) rejects spawn_agent/update_plan/goals in
    # its own router ("unsupported call") regardless of proxy translation:
    # never emit them; record plans/goals via bash instead.
    blocked = [h for h in ("spawn_agent", "update_plan", "create_goal", "get_goal", "update_goal")
               if h in forward]
    if blocked:
        parts.append("These Codex tools are NOT available in this runtime and will fail if called: %s. "
                     "Record plans/goals by writing .codex-plan.json / .codex-goal.json with bash, "
                     "and run shell commands directly instead of spawning agents."
                     % ", ".join(sorted(set(blocked))))
    if any((hn[5:] if hn.startswith("muse.") else hn) == "execute_code" and hn not in chosen
           for hn in forward):
        parts.append("execute_code = run Python through bash (python3 -c or a heredoc).")
    if dropped:
        parts.append("These tools do not exist in this session; never call them: %s. "
                     "Do that work with bash instead, and if you need to ask the user "
                     "something, ask it in your reply text."
                     % ", ".join(sorted(set(dropped))))
    return " ".join(parts)


def _normalize_responses_history(messages, forward):
    """Translate/drop Responses-API history items before chat mapping.

    - {type: reasoning, encrypted_content/photo}: dropped (opaque, one-way)
    - {type: function_call, call_id, name, arguments}: -> assistant msg with
      tool_calls (name stripped of muse. prefix), only if mappable
    - {type: function_call_output, call_id, output}: -> tool msg
    - content parts {type: reasoning}: dropped from any message content
    """
    out = []
    for m in messages:
        if not isinstance(m, dict):
            continue
        t = m.get("type")
        if t == "reasoning":
            continue
        if t == "function_call":
            name = (m.get("name") or "")
            base = name[5:] if name.startswith("muse.") else name
            if base not in forward and name not in forward:
                continue
            out.append({"role": "assistant", "content": None,
                        "tool_calls": [{"id": m.get("call_id", ""), "type": "function",
                                        "function": {"name": name,
                                                     "arguments": m.get("arguments", "{}") if isinstance(m.get("arguments", ""), str) else json.dumps(m.get("arguments") or {})}}]})
            continue
        if t == "function_call_output":
            out.append({"role": "tool", "tool_call_id": m.get("call_id", ""),
                        "content": m.get("output", "")})
            continue
        # chat-shaped: strip reasoning parts from content lists
        c = m.get("content")
        if isinstance(c, list):
            c2 = [p for p in c if not (isinstance(p, dict) and p.get("type") in ("reasoning", "reasoning_text"))]
            if len(c2) != len(c):
                m = dict(m); m["content"] = c2
        out.append(m)
    return out

def messages_to_items(messages, forward):
    """OpenAI messages (+tool_calls/tool results) -> (instructions, items).

    Normalizes Responses-style history that Hermes/OpenCode may replay after
    a model/api_mode switch: drops encrypted reasoning blobs and content
    parts of type reasoning, and drops orphan function_call_output items
    (tool results whose matching assistant call is not in this request's
    mapped calls) instead of forwarding a guaranteed-400 to upstream.
    Full Responses-API shaped items (type=function_call/function_call_output
    as top-level messages) are translated to the chat shape first.
    """
    messages = _normalize_responses_history(messages or [], forward)
    instructions, items = [], []
    seen_call_ids = set()
    text_calls, pending_notes = {}, []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = m.get("role", "user")
        if pending_notes and role != "tool":
            items.append({"type": "message", "role": "user",
                          "content": "\n\n".join(pending_notes)})
            pending_notes = []
        raw_content = m.get("content", "")
        parts = openai_content_to_items(raw_content)
        content = "\n".join(p.get("text", "") for p in parts if p.get("type") == "input_text")
        has_media = any(p.get("type") in ("input_image", "input_video", "input_audio", "input_file") for p in parts)
        if role == "system":
            if content.strip():
                instructions.append(content)
        elif role == "assistant" and m.get("tool_calls"):
            fcalls, notes = [], []
            for tc in m["tool_calls"]:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function", {}) or {}
                hname = fn.get("name", "")
                raw_args = fn.get("arguments", "") or "{}"
                try:
                    args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                except ValueError:
                    args = {}
                if not isinstance(args, dict):
                    args = {}
                conv = harness_call_to_cli(hname, args, forward)
                if conv is None:
                    # tool not offered this turn: keep the context as text
                    notes.append("[called tool %s with %s]" % (
                        hname, (raw_args if isinstance(raw_args, str) else json.dumps(raw_args))[:800]))
                    text_calls[tc.get("id", "")] = hname
                    continue
                cli_name, cli_args = conv
                seen_call_ids.add(tc.get("id", ""))
                fcalls.append({"type": "function_call",
                               "call_id": tc.get("id", ""),
                               "name": "muse." + cli_name,
                               "arguments": json.dumps(cli_args)})
            if has_media:
                items.append({"type": "message", "role": "assistant",
                              "content": parts})
                if notes:
                    items.append({"type": "message", "role": "assistant",
                                  "content": "\n".join(notes)})
            else:
                text = "\n".join([content] * bool(content.strip()) + notes)
                if text.strip():
                    items.append({"type": "message", "role": "assistant",
                                  "content": text})
            items.extend(fcalls)
        elif role == "tool":
            tid = m.get("tool_call_id", "")
            if tid in text_calls:
                pending_notes.append("[result of tool %s]\n%s" % (text_calls[tid], content[:4000]))
                continue
            if tid not in seen_call_ids:
                continue  # orphan output: upstream 400s; drop (see docstring)
            items.append({"type": "function_call_output",
                          "call_id": tid,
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
    if pending_notes:
        items.append({"type": "message", "role": "user",
                      "content": "\n\n".join(pending_notes)})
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


def _c_apply_patch(a):
    return "bash", {"command": "apply_patch " + shlex.quote(str(a.get("patch") or a.get("input") or "")),
                    "description": "Apply patch via apply_patch"}


def _h_apply_patch(a):
    return {"patch": str(a.get("command", "")).removeprefix("apply_patch ").strip()}


def _responses_input_to_chat(inp, instructions=None):
    """Responses `input` (str | items) -> chat messages for the tool bridge."""
    msgs = []
    if instructions:
        msgs.append({"role": "system", "content": instructions})
    if isinstance(inp, str):
        msgs.append({"role": "user", "content": inp})
        return msgs
    for it in (inp or []):
        if not isinstance(it, dict):
            continue
        t = it.get("type")
        if t == "function_call_output" or t == "custom_tool_call_output":
            out = it.get("output")
            if isinstance(out, list):
                out = "\n".join(str(x.get("text", x)) if isinstance(x, dict) else str(x) for x in out)
            msgs.append({"role": "tool", "tool_call_id": it.get("call_id", ""), "content": str(out or "")})
        elif t == "function_call":
            msgs.append({"role": "assistant", "content": None, "tool_calls": [{
                "id": it.get("call_id", ""), "type": "function",
                "function": {"name": it.get("name", ""),
                             "arguments": it.get("arguments", "{}") if isinstance(it.get("arguments", ""), str) else json.dumps(it.get("arguments") or {})}}]})
        elif t == "custom_tool_call":
            msgs.append({"role": "assistant", "content": None, "tool_calls": [{
                "id": it.get("call_id", ""), "type": "function",
                "function": {"name": it.get("name", ""),
                             "arguments": json.dumps({"patch": it.get("input", "")})}}]})
        elif t == "message" or it.get("role"):
            msgs.append({"role": it.get("role", "user"), "content": it.get("content", "")})
        elif t in ("input_text", "output_text", "text"):
            msgs.append({"role": "user", "content": it.get("text", "")})
        # reasoning items dropped (opaque/one-way)
    return msgs

# --- Hosted web search / scrape (sub-backed, standard shapes) ------------
# Upstream has no REST search/scrape surface (probed 2026-12-21: /search,
# /fetch, /scrape all 404). The sub DOES expose server-side search via the
# Responses hosted tools web_search_preview / web_search. These helpers run
# that hosted tool upstream and project the result into the standard
# client-facing shapes harnesses consume:
#   GET|POST /v1/search            SearXNG-compatible JSON
#   POST     /v1/web/search        Tavily-style JSON
#   POST     /v1/web/fetch         Tavily extract / Jina-reader-style JSON
# Cost note: hosted search is heavy (one probe: ~128k input tok). Ledgered.

def _hosted_search(query, model, max_results=5):
    """Run upstream hosted web_search. Returns (results, usage, sub, status)."""
    payload = {"model": model, "stream": True, "store": False,
               "input": [{"role": "user", "content":
                          "Search the web for: " + str(query)[:1000] +
                          ". Give the top results with titles, URLs and one-line snippets."}],
               "tools": [{"type": "web_search_preview"}],
               "tool_choice": "auto"}
    status, resp, sub = upstream_stream("/responses", payload)
    results, seen = [], set()
    usage = (resp.get("usage") or {}) if isinstance(resp, dict) else {}
    if status // 100 != 2:
        return [], usage, sub, status
    for item in ((resp.get("output") or []) if isinstance(resp, dict) else []):
        if not isinstance(item, dict):
            continue
        if item.get("type") == "web_search_call":
            act = item.get("action") or {}
            if act.get("type") == "open_page" and act.get("url"):
                u = act["url"]
                if u not in seen:
                    seen.add(u)
                    results.append({"title": u, "url": u, "snippet": "", "published": None})
        elif item.get("type") == "message":
            for c in (item.get("content") or []):
                for a in (c.get("annotations") or []):
                    if isinstance(a, dict) and a.get("type") == "url_citation" and a.get("url"):
                        u = a["url"]
                        if u not in seen:
                            seen.add(u)
                            results.append({"title": a.get("title") or u, "url": u,
                                            "snippet": "", "published": None})
    text = response_text(resp) if isinstance(resp, dict) else ""
    for r in results:
        r["snippet"] = _snippet_for(text, r["url"])[:300]
    return results[:max(1, min(int(max_results or 5), 20))], usage, sub, status


def _snippet_for(text, url):
    if not text or not url:
        return ""
    try:
        host = urllib.parse.urlparse(url).netloc
    except Exception:
        return ""
    for line in text.splitlines():
        if host and host in line:
            return line.strip()
    return ""


def _hosted_fetch(url, model, fmt="markdown"):
    """Fetch one URL server-side via hosted search open_page."""
    payload = {"model": model, "stream": True, "store": False,
               "input": [{"role": "user", "content":
                          "Open this exact URL with web search and return its main content as %s: %s" % (fmt, str(url)[:2000])}],
               "tools": [{"type": "web_search_preview"}],
               "tool_choice": "auto"}
    status, resp, sub = upstream_stream("/responses", payload)
    usage = (resp.get("usage") or {}) if isinstance(resp, dict) else {}
    text = response_text(resp) if isinstance(resp, dict) else ""
    final = url
    if isinstance(resp, dict):
        for item in (resp.get("output") or []):
            if isinstance(item, dict) and item.get("type") == "web_search_call":
                act = item.get("action") or {}
                if act.get("type") == "open_page" and act.get("url"):
                    final = act["url"]
                    break
    return text, final, usage, sub, status


def _search_model(req):
    m = (req.get("model") or "") if isinstance(req, dict) else ""
    if not m or m.startswith(("gpt-", "whisper", "text-")):
        m = os.environ.get("SUB_PROXY_SEARCH_MODEL", "muse-ember-1.1")
    return m



# --- Local Piper TTS (no upstream TTS surface exists) ---------------------
def _piper_synth(text, voice=""):
    """Synthesize WAV bytes via local piper-tts. Returns (wav_bytes, err)."""
    import shutil as _sh
    exe = os.environ.get("SUB_PROXY_PIPER") or _sh.which("piper") or "piper"
    voice_model = os.environ.get("SUB_PROXY_TTS_VOICE", "").strip()
    # Voice hint -> piper voice id: alloy/nova/shimmer/... map to en_US-lessac
    # (default male-ish) or amy (female); explicit piper ids pass through.
    hint = str(voice or "").lower()
    if not voice_model:
        voice_model = "en_US-lessac-medium"
    if hint in ("alloy", "onyx"):
        voice_model = "en_US-lessac-medium"
    elif hint in ("nova", "shimmer", "fable"):
        voice_model = "en_US-amy-medium"
    elif hint.startswith("en_"):
        voice_model = hint
    if not exe:
        return None, "piper binary not found (pip install piper-tts)"
    try:
        import tempfile as _tf
        cache = os.path.join(CONF_DIR, "piper-voices")
        os.makedirs(cache, exist_ok=True)
        onnx = os.path.join(cache, voice_model + ".onnx")
        if not os.path.exists(onnx):
            import urllib.request as _u2
            # piper voices repo layout: en/en_US/<voice>/<voice>.onnx(.json)
            # HF layout: en/<locale>/<name>/<quality>/<voice>.onnx
            # voice_model = en_US-lessac-medium -> en/en_US/lessac/medium/...
            bits = voice_model.split("-")
            locale = bits[0] if bits else "en_US"
            name = bits[1] if len(bits) > 1 else "lessac"
            quality = bits[2] if len(bits) > 2 else "medium"
            lang = locale.split("_")[0]
            base = "https://huggingface.co/rhasspy/piper-voices/resolve/main/%s/%s/%s/%s/%s" % (lang, locale, name, quality, voice_model)
            for ext in (".onnx", ".onnx.json"):
                dst = onnx + (".json" if ext.endswith(".json") else "")
                _u2.urlretrieve(base + ext, dst)
        proc = subprocess.run([exe, "--model", onnx, "--output_file", "-"],
                              input=text.encode(), capture_output=True, timeout=120)
        if proc.returncode != 0:
            return None, proc.stderr.decode(errors="replace")[:300]
        if not proc.stdout:
            return None, "piper produced no audio"
        return proc.stdout, None
    except Exception as e:
        return None, str(e)[:300]


def _ffmpeg_convert(wav_bytes, fmt):
    args = {"mp3": ["-codec:a", "libmp3lame", "-q:a", "2"],
            "opus": ["-codec:a", "libopus", "-b:a", "64k"],
            "aac": ["-codec:a", "aac", "-b:a", "128k"],
            "flac": ["-codec:a", "flac"]}.get(fmt)
    if not args:
        return None
    try:
        p = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", "pipe:0"] + args + ["-f", fmt, "pipe:1"],
                           input=wav_bytes, capture_output=True, timeout=60)
        return p.stdout if p.returncode == 0 and p.stdout else None
    except Exception:
        return None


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



    def _web_search_api(self):
        """Standard search/scrape APIs backed by the sub hosted search tool.

        GET  /v1/search?q=...&format=json[&pageno=1]        SearXNG shape
        POST /v1/search {q|query, ...}                      SearXNG shape
        POST /v1/web/search {query, max_results, ...}       Tavily shape
        POST /v1/web/fetch {urls:[...]|url, format}         Tavily extract shape
        GET  /v1/web/fetch?url=...                          Jina-reader-ish JSON
        Auth: any Bearer (proxy convention). Heavy upstream: ledgered."""
        t0 = time.time()
        q = ""
        max_results = 5
        urls = []
        fmt = "markdown"
        model = os.environ.get("SUB_PROXY_SEARCH_MODEL", "muse-ember-1.1")
        if self.command == "GET":
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            q = (qs.get("q") or qs.get("query") or [""])[0]
            try:
                max_results = int((qs.get("count") or qs.get("max_results") or ["5"])[0])
            except Exception:
                pass
            if qs.get("url"):
                urls = [qs["url"][0]]
            if qs.get("model"):
                model = _search_model({"model": qs["model"][0]})
        else:
            try:
                length = int(self.headers.get("Content-Length", 0) or 0)
            except ValueError:
                length = 0
            try:
                body = json.loads(self.rfile.read(length) if length else b"{}")
                if not isinstance(body, dict):
                    raise ValueError
            except Exception:
                self._send(400, b'{"error":{"message":"invalid json","type":"invalid_request_error"}}'); return
            q = str(body.get("q") or body.get("query") or "")
            max_results = body.get("max_results") or body.get("count") or body.get("maxResults") or 5
            try:
                max_results = int(max_results)
            except Exception:
                max_results = 5
            fmt = body.get("format") or fmt
            model = _search_model(body)
            if body.get("urls"):
                urls = [str(u) for u in body["urls"]][:5] if isinstance(body["urls"], list) else [str(body["urls"])]
            elif body.get("url"):
                urls = [str(body["url"])]
        is_fetch = bool(urls) and ("/fetch" in self.path or "/extract" in self.path or "/scrape" in self.path)
        if is_fetch:
            outs = []
            usage = {}
            for u in urls[:5]:
                text, final, usage, sub, status = _hosted_fetch(u, model, fmt)
                if isinstance(sub, dict):
                    save_usage(sub, model)
                if status // 100 != 2:
                    outs.append({"url": u, "failed": True, "error": "upstream %s" % status})
                else:
                    outs.append({"url": final, "raw_content": text, "content": text,
                                 "title": text.splitlines()[0][:120] if text else u})
            log_ledger({"endpoint": "web/fetch", "model": model, "http": 200,
                        "secs": round(time.time() - t0, 1), "urls": len(outs),
                        "input_tokens": usage.get("input_tokens"), "output_tokens": usage.get("output_tokens")})
            if len(outs) == 1 and "/web/fetch" in self.path and self.command == "GET":
                self._send(200, json.dumps({"url": outs[0]["url"], "content": outs[0].get("content", ""), "title": outs[0].get("title", "")}).encode())
            elif urls and len(urls) == 1 and "urls" not in (str(self.path)):
                self._send(200, json.dumps({"results": [{"url": o["url"], "raw_content": o.get("raw_content", ""), "content": o.get("content", "")} for o in outs]}).encode())
            else:
                self._send(200, json.dumps({"results": outs}).encode())
            return
        if not q.strip():
            self._send(400, b'{"error":{"message":"missing q/query","type":"invalid_request_error"}}'); return
        results, usage, sub, status = _hosted_search(q, model, max_results)
        if isinstance(sub, dict):
            save_usage(sub, model)
        log_ledger({"endpoint": "web/search", "model": model, "http": status,
                    "secs": round(time.time() - t0, 1), "results": len(results),
                    "input_tokens": usage.get("input_tokens"), "output_tokens": usage.get("output_tokens")})
        if status // 100 != 2:
            self._send(status if status >= 400 else 502,
                       json.dumps({"error": {"message": "upstream search failed (%s)" % status, "type": "upstream_error"}}).encode()); return
        if "/web/search" in self.path:
            body = {"query": q, "answer": None,
                    "results": [{"title": r["title"], "url": r["url"], "content": r["snippet"],
                                 "score": 1.0, "published_date": r.get("published")} for r in results],
                    "response_time": round(time.time() - t0, 2),
                    "request_id": uuid.uuid4().hex[:16]}
            self._send(200, json.dumps(body).encode()); return
        # SearXNG shape (default): query/results[{title,url,content,score,...}]
        body = {"query": q,
                "results": [{"title": r["title"], "url": r["url"], "content": r["snippet"],
                             "engine": "muse-hosted", "engines": ["muse-hosted"],
                             "score": 1.0, "category": "general",
                             "publishedDate": r.get("published")} for r in results],
                "answers": [], "corrections": [], "infoboxes": [], "suggestions": [],
                "unresponsive_engines": []}
        self._send(200, json.dumps(body).encode())

    def _anthropic_messages(self):
        """Anthropic Messages API -> chat bridge (Claude Code harness).

        Claude Code speaks POST /v1/messages (system, messages with
        content blocks incl tool_result/tool_use, tools[{name,description,
        input_schema}], tool_choice). Translate to chat completions +
        verbatim tool mapping, then back to Anthropic shape
        (content: text/tool_use blocks, stop_reason end_turn/tool_use)."""
        t0 = time.time()
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError:
            length = 0
        try:
            req = json.loads(self.rfile.read(length) if length else b"{}")
        except Exception:
            self._send(400, b'{"error":"invalid json"}'); return
        if not isinstance(req, dict):
            self._send(400, b'{"error":"invalid json"}'); return
        model = req.get("model") or MODEL_DEFAULT
        system = req.get("system")
        sys_text = ""
        if isinstance(system, str):
            sys_text = system
        elif isinstance(system, list):
            sys_text = "\n".join(str(x.get("text", "")) if isinstance(x, dict) else str(x) for x in system)
        chat_tools = []
        for t in (req.get("tools") or []):
            if isinstance(t, dict) and t.get("name"):
                chat_tools.append({"type": "function", "function": {
                    "name": t["name"], "description": t.get("description", ""),
                    "parameters": t.get("input_schema") or {"type": "object", "properties": {}}}})
        ns_tools, forward, errors = map_tools(chat_tools)
        dropped = errors
        chat_msgs = []
        if sys_text.strip():
            chat_msgs.append({"role": "system", "content": sys_text})
        tool_results_pending = {}
        for m in (req.get("messages") or []):
            if not isinstance(m, dict):
                continue
            role = m.get("role", "user")
            content = m.get("content", "")
            if isinstance(content, str):
                chat_msgs.append({"role": role, "content": content})
                continue
            if not isinstance(content, list):
                chat_msgs.append({"role": role, "content": str(content)})
                continue
            texts, tcs, tres, thinks, meds = [], [], [], [], []
            for blk in content:
                if not isinstance(blk, dict):
                    continue
                bt = blk.get("type")
                if bt == "text":
                    texts.append(blk.get("text", ""))
                elif bt == "thinking":
                    # preserve reasoning as plain context for the next turn
                    thinks.append(blk.get("thinking", "") or blk.get("text", ""))
                elif bt == "tool_use":
                    tcs.append({"id": blk.get("id", ""), "type": "function",
                                "function": {"name": blk.get("name", ""),
                                             "arguments": json.dumps(blk.get("input") or {})}})
                elif bt == "tool_result":
                    out = blk.get("content", "")
                    if isinstance(out, list):
                        out = "\n".join(str(x.get("text", x)) if isinstance(x, dict) else str(x) for x in out)
                    tres.append({"role": "tool", "tool_call_id": blk.get("tool_use_id", ""), "content": str(out)})
                elif bt in ("image", "input_image"):
                    src = blk.get("source") or {}
                    if src.get("type") == "base64" and src.get("data"):
                        mt = src.get("media_type") or "image/png"
                        meds.append({"type": "image_url", "image_url": {"url": "data:%s;base64,%s" % (mt, src["data"])}})
                    elif isinstance(blk.get("image_url"), dict) and blk["image_url"].get("url"):
                        meds.append({"type": "image_url", "image_url": {"url": blk["image_url"]["url"]}})
                    elif blk.get("url"):
                        meds.append({"type": "image_url", "image_url": {"url": blk["url"]}})
            if tres:
                chat_msgs.extend(tres)
            if thinks:
                chat_msgs.append({"role": "assistant", "content": "\n".join(thinks)})
            if tcs:
                chat_msgs.append({"role": "assistant", "content": "\n".join(texts) or None, "tool_calls": tcs})
            elif texts or meds:
                _parts = ([{"type": "text", "text": "\n".join(texts)}] if texts else []) + meds
                chat_msgs.append({"role": role, "content": _parts if meds else "\n".join(texts)})
            elif role == "assistant":
                chat_msgs.append({"role": "assistant", "content": ""})
        stream = bool(req.get("stream"))
        # Reuse _chat_tools by faking a chat req, capturing output via a shim.
        # Simpler: call the same upstream mapping directly (mirrors _chat_tools).
        if not ns_tools[0]["tools"] and not chat_msgs:
            self._send(400, b'{"error":"empty prompt"}'); return
        tc_raw = req.get("tool_choice") or {}
        effort = "minimal"
        instructions, items = messages_to_items(chat_msgs, forward)
        note = tool_session_note(forward, dropped)
        if note:
            instructions = (instructions + "\n\n" + note) if instructions else note
        payload = {"model": model, "input": items,
                   "max_output_tokens": req.get("max_tokens") or MAX_TOKENS_DEFAULT,
                   "store": False, "reasoning": {"effort": effort, "summary": "auto"},
                   "include": ["reasoning.encrypted_content"], "prompt_cache_key": PROXY_CACHE_KEY}
        if ns_tools[0]["tools"]:
            payload["tools"] = ns_tools
            payload["tool_choice"] = "auto"
        if instructions:
            payload["instructions"] = instructions
        try:
            _tls.sse_timing = None
            status, resp, sub = upstream_stream("/responses", payload)
        except Exception as e:
            self._send(502, json.dumps({"error": "upstream: %s" % e}).encode()); return
        if isinstance(sub, dict):
            save_usage(sub, model)
        usage0 = (resp.get("usage") or {}) if isinstance(resp, dict) else {}
        calls = response_calls(resp) if isinstance(resp, dict) else []
        blocks = []
        text = response_text(resp) if isinstance(resp, dict) else ""
        tool_uses = []
        for c in calls:
            cname = c.get("name", "")
            short = cname[5:] if cname.startswith("muse.") else cname
            raw = c.get("arguments", "") or "{}"
            try:
                args = json.loads(raw) if isinstance(raw, str) else raw
            except ValueError:
                args = {}
            if not isinstance(args, dict):
                args = {}
            hn, hargs = cli_call_to_harness(short, args, forward)
            tool_uses.append({"type": "tool_use", "id": c.get("call_id", "") or ("toolu_" + uuid.uuid4().hex[:16]),
                              "name": hn, "input": hargs})
        if text.strip():
            blocks.append({"type": "text", "text": text})
        blocks.extend(tool_uses)
        if not blocks:
            blocks = [{"type": "text", "text": ""}]
        stop_reason = "tool_use" if tool_uses else ("max_tokens" if (isinstance(resp, dict) and resp.get("status") == "incomplete") else "end_turn")
        msg_id = "msg_" + uuid.uuid4().hex[:24]
        out = {"id": msg_id, "type": "message", "role": "assistant", "model": model,
               "content": blocks, "stop_reason": stop_reason, "stop_sequence": None,
               "usage": {"input_tokens": usage0.get("input_tokens", 0) or 0,
                         "output_tokens": usage0.get("output_tokens", 0) or 0}}
        log_ledger({"endpoint": "messages", "model": model, "stream": stream,
                    "http": status, "tools": bool(chat_tools),
                    "tool_calls": [t["name"] for t in tool_uses],
                    "secs": round(time.time() - t0, 1),
                    "input_tokens": usage0.get("input_tokens", 0) or 0,
                    "output_tokens": usage0.get("output_tokens", 0) or 0})
        if not stream:
            self._send(200, json.dumps(out).encode())
            return
        # Anthropic streaming: message_start/content_block_*/message_delta/message_stop
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            def _ev(etype, obj):
                self.wfile.write(("event: %s\ndata: %s\n\n" % (etype, json.dumps(obj))).encode())
            _ev("message_start", {"type": "message_start", "message": dict(out, content=[], usage={"input_tokens": out["usage"]["input_tokens"], "output_tokens": 1})})
            _ev("ping", {"type": "ping"})
            for bi, blk in enumerate(blocks):
                if blk["type"] == "text":
                    _ev("content_block_start", {"type": "content_block_start", "index": bi, "content_block": {"type": "text", "text": ""}})
                    _ev("content_block_delta", {"type": "content_block_delta", "index": bi, "delta": {"type": "text_delta", "text": blk.get("text", "")}})
                    _ev("content_block_stop", {"type": "content_block_stop", "index": bi})
                else:
                    _ev("content_block_start", {"type": "content_block_start", "index": bi, "content_block": dict(blk, input={})})
                    _ev("content_block_delta", {"type": "content_block_delta", "index": bi, "delta": {"type": "input_json_delta", "partial_json": json.dumps(blk.get("input") or {})}})
                    _ev("content_block_stop", {"type": "content_block_stop", "index": bi})
            _ev("message_delta", {"type": "message_delta", "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                                  "usage": {"output_tokens": out["usage"]["output_tokens"]}})
            _ev("message_stop", {"type": "message_stop"})
        except (BrokenPipeError, ConnectionResetError):
            pass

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
            _want_model = (_q.get("model") or ["muse-realtime-voice-1.0"])[0]
            send({"type": "session.created", "session": {"id": "sess_" + uuid.uuid4().hex[:12], "object": "realtime.session", "type": "realtime", "model": _want_model, "modalities": ["text", "audio"], "input_audio_format": "pcm16", "output_audio_format": "pcm16", "sample_rate": rate, "turn_detection": {"type": "server_vad", "threshold": 0.5, "prefix_padding_ms": 300, "silence_duration_ms": 500}}})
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
                        _rt_raw = sess.get("tools") or None
                        # Codex/Hermes send bare Responses function defs; chat
                        # bridge wants {type:function,function:{...}}.
                        if _rt_raw:
                            _norm = []
                            for _t in _rt_raw:
                                if isinstance(_t, dict) and _t.get("type") == "function" and _t.get("parameters") is not None and "function" not in _t:
                                    _norm.append({"type": "function", "function": {"name": _t.get("name",""), "description": _t.get("description",""), "parameters": _t.get("parameters") or {"type":"object","properties":{}}}})
                                elif isinstance(_t, dict):
                                    _norm.append(_t)
                            self._rt_tools = _norm or _rt_raw
                        else:
                            self._rt_tools = None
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
        # Codex/Hermes ask for gpt-realtime-*/gpt-4o-*-transcribe; upstream
        # only knows muse-* ids. Map anything else to the voice-capable LLM.
        if not (model or "").startswith("muse-"):
            model = "muse-ember-1.1"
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
        if tools:
            _clean = []
            for _t in tools:
                if isinstance(_t, dict) and _t.get("type") == "function" and "function" not in _t:
                    _clean.append({"type": "function", "function": {"name": _t.get("name",""), "description": _t.get("description",""), "parameters": _t.get("parameters") or {"type":"object","properties":{}}}})
                elif isinstance(_t, dict):
                    _f = dict(_t.get("function") or {})
                    _f.pop("strict", None)
                    _clean.append({"type": "function", "function": _f} if _f else _t)
                else:
                    _clean.append(_t)
            payload["tools"] = _clean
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
        _rid = "resp_rt_" + uuid.uuid4().hex[:12]
        send({"type": "response.created", "response": {"id": _rid, "object": "realtime.response", "status": "in_progress", "output": []}})
        out = [{"type": "message", "content": [{"type": "output_text", "text": text}]}]
        if tool_calls:
            for tc in tool_calls:
                fn = tc.get("function") or {}
                out.append({"type": "function_call", "call_id": tc.get("id"), "name": fn.get("name"), "arguments": fn.get("arguments")})
                send({"type": "response.function_call_arguments.done", "call_id": tc.get("id"), "name": fn.get("name"), "arguments": fn.get("arguments")})
        send({"type": "response.done", "response": {"id": _rid, "object": "realtime.response", "status": "completed", "output": out, "usage": usage}})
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
        if "models" in self.path and self.path.rstrip("/").count("/") >= 3 and not self.path.startswith("/v1/models/secondary"):
            _mid = self.path.split("?")[0].rstrip("/").split("/")[-1]
            try:
                _u = urllib.parse.unquote(_mid)
            except Exception:
                _u = _mid
            self._send(200, json.dumps({"id": _u, "object": "model", "created": 0, "owned_by": "meta"}).encode())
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
        if self.path.startswith("/v1/3d/"):
            _rest = self.path[len("/v1/3d/"):].split("?")[0].strip("/")
            _parts = _rest.split("/")
            if _parts and _parts[0]:
                _suf = ""
                if len(_parts) >= 4 and _parts[1] == "artifacts" and _parts[3] == "content":
                    _suf = "/artifacts/" + _parts[2] + "/content"
                elif len(_parts) >= 2:
                    _suf = "/" + "/".join(_parts[1:])
                self._video_get(_parts[0], _suf, upstream_prefix="/3d")
                return
        if self.path.startswith("/v1/videos/"):
            rest = self.path[len("/v1/videos/"):].split("?")[0].strip("/")
            parts = rest.split("/")
            if parts and parts[0]:
                self._video_get(parts[0], "/content" if len(parts) > 1 and parts[1] == "content" else "")
                return
        if self.path.startswith("/v1/search") or self.path.startswith("/v1/web/fetch"):
            self._web_search_api(); return
        if self.path.startswith("/v1/realtime/client_secrets"):
            self._send(200, json.dumps({"value": "rt_proxy_ephemeral_unused", "expires_at": 9999999999}).encode()); return
        if self.path.startswith("/v1/realtime"):
            self._realtime(); return
        if self.path in ("/", "/healthz"):
            self._send(200, b'{"ok":true,"proxy":"muse-sub-proxy-standalone"}')
            return
        self._send(404, b'{"error":"not found"}')

    def do_POST(self):
        if "/v1/search" in self.path or "/v1/web/search" in self.path or "/v1/web/fetch" in self.path or "/v1/web/extract" in self.path or "/v1/scrape" in self.path:
            self._web_search_api(); return
        if "realtime/calls" in self.path:
            self._send(501, b'{"error":{"message":"WebRTC realtime calls not supported by muse proxy; use WS /v1/realtime?model=...&intent=transcription or conversational","type":"not_implemented"}}'); return
        if "audio/transcriptions" in self.path:
            self._transcriptions(); return
        if "audio/speech" in self.path:
            self._speech(); return
        if "/3d/generation" in self.path or "/3d/generations" in self.path:
            self._passthrough("/3d/generation", "3d/generation"); return
        if "images/generations" in self.path:
            self._images()
            return
        if "images/edits" in self.path:
            self._passthrough("/images/edits", "images/edits")
            return
        if "videos" in self.path and "content" not in self.path:
            self._videos()
            return
        if "/messages" in self.path and "chat" not in self.path:
            self._anthropic_messages(); return
        if "responses" in self.path or "assetgen" in self.path or "/3d" in self.path or "sam-" in self.path:
            # Native Responses: translate first when the request needs it
            # (custom tools / tool_choice required+named / bare harness tools
            # that upstream would 400); text-only and assetgen routes still
            # passthrough untouched. Translation failure falls back to
            # passthrough so behaviour never regresses vs today.
            try:
                _len = int(self.headers.get("Content-Length", 0) or 0)
            except ValueError:
                _len = 0
            _raw = self.rfile.read(_len) if _len else b"{}"
            try:
                _body = json.loads(_raw)
                if not isinstance(_body, dict):
                    raise ValueError
            except Exception:
                self._send(400, b'{"error":"invalid json"}'); return
            _model = _body.get("model") or MODEL_DEFAULT
            _rt = _body.get("tools") or []
            _tc = _body.get("tool_choice", "auto")
            # Any harness tool defs go through translation: bare passthrough
            # lets the model emit Codex-native names (spawn_agent etc.) that
            # the Codex router then rejects as unsupported. Translation maps
            # them to verbatim twins; unmappable ones drop with a note.
            # Text-only (no tools) still passthroughs untouched.
            _need = bool(_rt)
            if _need:
                if self._responses_translated(_body, _model, bool(_body.get("stream")), time.time()):
                    return
            # passthrough with already-read body: re-serialize (lossless for JSON objects)
            _data = json.dumps(_body).encode()
            self._passthrough_body("/responses", "responses", _data, _model)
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
        _tls.cwd = _req_cwd(req.get("messages"))
        _record_toolset(htools, req, errors)
        if not ns_tools[0]["tools"]:
            self._send(400, json.dumps({
                "error": "unmappable tools: %s. Mappable: shell, read, write, edit or exact CLI tool names"
                % ", ".join(errors or ["?"])}).encode())
            return
        dropped = errors  # harness tools with no verbatim equivalent; model never sees them
        tc = req.get("tool_choice", "auto")
        if isinstance(tc, dict):
            tc = "auto"  # upstream only supports auto; degrade named choices
        if tc not in ("auto", "required", "none"):
            tc = "auto"
        if tc in ("required", "none"):
            tc = "auto"  # upstream rejects required/none with 400; auto is the only supported value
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
        note = tool_session_note(forward, dropped)
        if note:
            instructions = (instructions + "\n\n" + note) if instructions else note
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
            ocs, missing = [], []
            for c in calls:
                cname = c.get("name", "")
                short = cname[5:] if cname.startswith("muse.") else cname
                raw = c.get("arguments", "") or "{}"
                try:
                    args = json.loads(raw) if isinstance(raw, str) else raw
                except ValueError:
                    args = {}
                if not isinstance(args, dict):
                    args = {}
                hn, hargs = cli_call_to_harness(short, args, forward)
                e = forward.get(hn)
                if e is not None:
                    gap = sorted(set(e.get("req") or ()) - set(hargs))
                    if gap:
                        # Not filled with placeholders: the harness returns a
                        # validation error to the model, which can fix it.
                        missing.append("%s missing %s" % (hn, ",".join(gap)))
                ocs.append({"id": c.get("call_id", ""), "type": "function",
                            "function": {"name": hn,
                                         "arguments": json.dumps(hargs)}})
            log_ledger({"endpoint": "chat/completions", "model": resp.get("model", model),
                        "stream": stream, "http": status, "tools": True,
                        "tool_calls": [o["function"]["name"] for o in ocs],
                        "cli_calls": [c.get("name", "") for c in calls],
                        "missing_args": missing or None,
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



    def _responses_translated(self, req, model, stream, t0):
        """Native Responses-shape tools via verbatim mapping (Codex et al).

        Bare function defs pass through fine today, but `custom` tools,
        `tool_choice=required/named`, and unmappable names 400 upstream.
        This path reuses the chat tool bridge: map harness tools to the
        verbatim namespace, call upstream, then translate function_call
        items back to bare Responses function_calls (and stream them when
        asked). Text-only turns without these triggers still passthrough.
        """
        raw_tools = req.get("tools") or []
        # Only divert when translation can help; otherwise caller passthroughs.
        has_custom = any(isinstance(t, dict) and t.get("type") == "custom" for t in raw_tools)
        tc_raw = req.get("tool_choice", "auto")
        tc_bad = isinstance(tc_raw, dict) or tc_raw in ("required", "none")
        if not (has_custom or tc_bad or raw_tools):
            return False
        # Normalize tool defs to chat shape for map_tools.
        # Hosted tools (web_search_preview/code_interpreter/image_generation)
        # pass through verbatim alongside the mapped namespace: upstream
        # executes them server-side and returns web_search_call /
        # code_interpreter_call / image_generation_call items.
        hosted_tools = []
        chat_tools = []
        for t in raw_tools:
            if not isinstance(t, dict):
                continue
            if t.get("type") == "custom":
                # apply_patch custom grammar -> bash (codex shells apply_patch)
                if (t.get("name") or "") == "apply_patch":
                    chat_tools.append({"type": "function", "function": {
                        "name": "apply_patch", "description": (t.get("description") or "Apply a patch via the apply_patch shell command."),
                        "parameters": {"type": "object", "properties": {"patch": {"type": "string"}}, "required": ["patch"]}}})
                continue
            if t.get("type") in ("web_search_preview", "web_search", "code_interpreter", "image_generation"):
                hosted_tools.append(t)
                continue
            if t.get("type") == "function":
                chat_tools.append({"type": "function", "function": {
                    "name": t.get("name", ""), "description": t.get("description", ""),
                    "parameters": t.get("parameters") or {"type": "object", "properties": {}}}})
            elif t.get("type") == "namespace":
                _ns = t.get("name") or ""
                for sub in (t.get("tools") or []):
                    if isinstance(sub, dict) and sub.get("name"):
                        # Preserve namespace qualification (Codex 0.177 sends
                        # multi_agent_v1__spawn_agent etc.); map_tools keys on
                        # the bare name, so forward the qualified name but
                        # register the adapter under BOTH spellings.
                        chat_tools.append({"type": "function", "function": {
                            "name": (_ns + "__" + sub["name"]) if _ns else sub["name"],
                            "description": sub.get("description", ""),
                            "parameters": sub.get("parameters") or {"type": "object", "properties": {}}}})
        # apply_patch rides on bash: register a synthetic harness tool.
        has_patch = any((t.get("function") or {}).get("name") == "apply_patch" for t in chat_tools)
        ns_tools, forward, errors = map_tools(chat_tools)
        if has_patch:
            # map apply_patch -> bash verbatim
            vb = VERBATIM_TOOLS.get("bash")
            if vb and vb not in ns_tools[0]["tools"]:
                ns_tools[0]["tools"].append(vb)
            forward["apply_patch"] = {"cli": "bash", "clis": {"bash": _h_apply_patch},
                                      "to_c": _c_apply_patch, "prio": 0, "order": 99,
                                      "alt": False, "props": {"patch"}, "req": ["patch"],
                                      "to_cli": {}, "to_harness": {}}
        # Codex exec (originator codex_exec) has no router handler for
        # spawn/update_plan/goals: emitting them loops "unsupported call"
        # forever (verified 2026-12-21). Strip their verbatim twins from
        # the offered namespace; the note below redirects to bash files.
        _origin = (self.headers.get("originator") or "") if hasattr(self, "headers") else ""
        if _origin.startswith("codex"):
            _strip = {"subagent_spawn", "subagent_wait", "subagent_send_message", "subagent_cancel", "subagent_status"}
            ns_tools[0]["tools"] = [t for t in ns_tools[0]["tools"] if t.get("name") not in _strip]
            # update_plan/goals ride bash (already in namespace via exec_command);
            # drop their harness entries so cli mapping never emits them.
            for _hn in list(forward.keys()):
                if _hn.rsplit("__", 1)[-1] in ("spawn_agent", "update_plan", "create_goal", "get_goal", "update_goal", "wait_agent", "send_input", "close_agent", "resume_agent"):
                    del forward[_hn]
        if not ns_tools[0]["tools"]:
            return False
        _record_toolset(chat_tools, req, errors)
        # Build chat-shaped messages from responses input for reuse.
        chat_msgs = _responses_input_to_chat(req.get("input"), req.get("instructions"))
        instructions, items = messages_to_items(chat_msgs, forward)
        if not items:
            self._send(400, b'{"error":"empty prompt"}')
            return True
        reasoning = req.get("reasoning") if isinstance(req.get("reasoning"), dict) else {}
        effort = (reasoning.get("effort") or req.get("reasoning_effort") or "minimal")
        _all_tools = list(ns_tools) + hosted_tools
        # image_generation requires an image top-level model upstream;
        # with an LLM model it 400s the whole request. Drop it there
        # (images still work via /v1/images/*); keep with image models.
        if not str(model).startswith("muse-image"):
            _all_tools = [t for t in _all_tools if not (isinstance(t, dict) and t.get("type") == "image_generation")]
        payload = {"model": model, "input": items,
                   "max_output_tokens": req.get("max_output_tokens") or req.get("max_tokens") or MAX_TOKENS_DEFAULT,
                   "store": False, "tools": _all_tools, "tool_choice": "auto",
                   "reasoning": {"effort": effort, "summary": reasoning.get("summary", "auto")},
                   "include": (["reasoning.encrypted_content", "code_interpreter_call.outputs"]
                               if any(t.get("type") == "code_interpreter" for t in hosted_tools)
                               else ["reasoning.encrypted_content"]),
                   "prompt_cache_key": PROXY_CACHE_KEY}
        note = tool_session_note(forward, errors)
        if note:
            instructions = (instructions + "\n\n" + note) if instructions else note
        if instructions:
            payload["instructions"] = instructions
        try:
            _tls.sse_timing = None
            status, resp, sub = upstream_stream("/responses", payload)
        except Exception as e:
            self._send(502, json.dumps({"error": "upstream: %s" % e}).encode())
            return True
        if status // 100 != 2:
            log_ledger({"endpoint": "responses", "model": model, "stream": stream, "http": status, "tools": True,
                        "secs": round(time.time() - t0, 1), "error": json.dumps(resp)[:200]})
            self._send(status, json.dumps(resp).encode())
            return True
        if sub is not None:
            save_usage(sub, resp.get("model", model))
        usage0 = resp.get("usage", {}) or {}
        calls = response_calls(resp)
        ocs = []
        for c in calls:
            cname = c.get("name", "")
            short = cname[5:] if cname.startswith("muse.") else cname
            raw = c.get("arguments", "") or "{}"
            try:
                args = json.loads(raw) if isinstance(raw, str) else raw
            except ValueError:
                args = {}
            if not isinstance(args, dict):
                args = {}
            hn, hargs = cli_call_to_harness(short, args, forward)
            if hn == "apply_patch":
                # back to custom shape: model emits {patch}; codex apply_patch
                # tool is a custom tool, so surface it as custom_tool_call.
                ocs.append({"type": "custom_tool_call", "id": c.get("id", ""), "call_id": c.get("call_id", ""),
                            "name": "apply_patch", "input": str(hargs.get("patch", ""))})
            else:
                # Codex exec router knows only bare names; strip ns qualifier.
                _out_name = hn.rsplit("__", 1)[-1] if "__" in hn else hn
                ocs.append({"type": "function_call", "id": c.get("id", ""), "call_id": c.get("call_id", ""),
                            "name": _out_name, "arguments": json.dumps(hargs), "status": "completed"})
        details_in = usage0.get("input_tokens_details", {}) or {}
        details_out = usage0.get("output_tokens_details", {}) or {}
        log_ledger({"endpoint": "responses", "model": model, "stream": stream, "http": status, "tools": True,
                    "hosted_tools": [t.get("type") for t in hosted_tools],
                    "tool_calls": [o.get("name", "?") for o in ocs],
                    "secs": round(time.time() - t0, 1),
                    "input_tokens": usage0.get("input_tokens", 0) or 0,
                    "output_tokens": usage0.get("output_tokens", 0) or 0,
                    "reasoning_tokens": details_out.get("reasoning_tokens", 0) or 0,
                    "cached_tokens": details_in.get("cached_tokens", 0) or 0, **_timing_fields(usage0.get("output_tokens", 0) or 0)})
        text = response_text(resp)
        out_items = []
        # Hosted server-side items (web_search_call / code_interpreter_call /
        # image_generation_call) pass through verbatim before harness calls.
        for _it in ((resp.get("output") or []) if isinstance(resp, dict) else []):
            if isinstance(_it, dict) and _it.get("type") in ("web_search_call", "code_interpreter_call", "image_generation_call"):
                out_items.append(_it)
        if text.strip():
            out_items.append({"type": "message", "id": "msg_" + uuid.uuid4().hex[:24], "role": "assistant",
                              "status": "completed",
                              "content": [{"type": "output_text", "text": text, "annotations": []}]})
        out_items.extend(ocs)
        rid = resp.get("id", "resp_" + uuid.uuid4().hex[:24]) if isinstance(resp, dict) else "resp_" + uuid.uuid4().hex[:24]
        resp_obj = {"id": rid, "object": "response",
                    "status": (resp.get("status") or "completed") if isinstance(resp, dict) else "completed",
                    "model": (resp.get("model", model) if isinstance(resp, dict) else model),
                    "output": out_items, "usage": usage0, "error": None,
                    "instructions": req.get("instructions"), "tool_choice": "auto"}
        if sub is not None:
            resp_obj["subscription"] = sub
        if not stream:
            self._send(200, json.dumps(resp_obj).encode())
            return True
        # Streaming: replay as Responses SSE events (created/in_progress/output_item.* /completed).
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            seq = [0]
            import time as _t
            def _ev(etype, extra=None):
                seq[0] += 1
                d = {"type": etype, "sequence_number": seq[0]}
                if extra:
                    d.update(extra)
                self.wfile.write(("event: %s\ndata: %s\n\n" % (etype, json.dumps(d))).encode())
            base = dict(resp_obj); base["output"] = []
            _ev("response.created", {"response": dict(base, status="in_progress")})
            _ev("response.in_progress", {"response": dict(base, status="in_progress")})
            for idx, item in enumerate(out_items):
                if item.get("type") == "message":
                    _ev("response.output_item.added", {"output_index": idx, "item": dict(item, content=[], status="in_progress")})
                    _ev("response.content_part.added", {"item_id": item["id"], "output_index": idx, "content_index": 0,
                                                        "part": {"type": "output_text", "text": "", "annotations": []}})
                    _ev("response.output_text.delta", {"item_id": item["id"], "output_index": idx, "content_index": 0, "delta": text})
                    _ev("response.content_part.done", {"item_id": item["id"], "output_index": idx, "content_index": 0,
                                                       "part": {"type": "output_text", "text": text, "annotations": []}})
                    _ev("response.output_item.done", {"output_index": idx, "item": item})
                elif item.get("type") == "function_call":
                    _ev("response.output_item.added", {"output_index": idx, "item": dict(item, arguments="", status="in_progress")})
                    _ev("response.function_call_arguments.delta", {"item_id": item.get("id", ""), "output_index": idx, "delta": item.get("arguments", "")})
                    _ev("response.function_call_arguments.done", {"item_id": item.get("id", ""), "output_index": idx,
                                                                  "arguments": item.get("arguments", ""), "name": item.get("name", "")})
                    _ev("response.output_item.done", {"output_index": idx, "item": item})
                elif item.get("type") == "custom_tool_call":
                    _ev("response.output_item.added", {"output_index": idx, "item": dict(item, input="", status="in_progress")})
                    _ev("response.output_item.done", {"output_index": idx, "item": item})
                else:
                    _ev("response.output_item.done", {"output_index": idx, "item": item})
            _ev("response.completed", {"response": resp_obj})
            if sub is not None:
                _ev("response.subscription_usage", {"subscription": sub})
            self.wfile.write(b"data: [DONE]\n\n")
        except (BrokenPipeError, ConnectionResetError):
            pass
        return True

    def _passthrough_body(self, upstream_path, endpoint, data, model="", timeout=600):
        """Passthrough with a pre-read body (see _passthrough)."""
        t0 = time.time()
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
                         "input_video_seconds": u.get("input_video_seconds"), "input_images": u.get("input_images"),
                         "result_objects": len((j.get("result") or {}).get("objects") or []) if isinstance(j.get("result"), dict) else 0}
        except Exception: pass
        log_ledger({"endpoint": endpoint, "model": model, "http": st, "secs": round(time.time()-t0,1), **extra})
        ct = hdrs.get("Content-Type", "application/json")
        clen = hdrs.get("Content-Length")
        self.send_response(st); self.send_header("Content-Type", ct)
        if clen: self.send_header("Content-Length", clen)
        self.send_header("Connection", "close"); self.end_headers(); self.wfile.write(out)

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
                         "input_video_seconds": u.get("input_video_seconds"), "input_images": u.get("input_images"),
                         "result_objects": len((j.get("result") or {}).get("objects") or []) if isinstance(j.get("result"), dict) else 0}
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

    def _video_get(self, vid, suffix="", upstream_prefix="/videos"):
        t0 = time.time()
        def _call():
            req = _authed_request(UPSTREAM + upstream_prefix + "/" + vid + suffix)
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
        log_ledger({"endpoint": (upstream_prefix.lstrip("/") + suffix), "model": "muse-video-2.0" if upstream_prefix == "/videos" else "", "http": r.status, "secs": round(time.time()-t0,1), "video_id": vid})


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
        """OpenAI POST /v1/audio/speech. No upstream TTS (probed 2026-12-21:
        /audio/speech + hosted speech/tts tools all 404/400). Local Piper TTS
        (SUB_PROXY_TTS=1, piper-tts + voice model) synthesized on-box;
        formats wav/mp3/opus/aac/flac via ffmpeg. Honest 501 otherwise.
        Voice names map to Piper voice ids; unknown voices fall back to the
        configured default voice (SUB_PROXY_TTS_VOICE)."""
        t0 = time.time()
        try: length = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError: length = 0
        try:
            body = json.loads(self.rfile.read(length) if length else b"{}")
            if not isinstance(body, dict):
                raise ValueError
        except Exception:
            self._send(400, b'{"error":{"message":"invalid json","type":"invalid_request_error"}}'); return
        text = str(body.get("input") or "")[:4096]
        if not text.strip():
            self._send(400, b'{"error":{"message":"missing input","type":"invalid_request_error"}}'); return
        fmt = str(body.get("response_format") or "mp3").lower()
        if fmt not in ("mp3", "wav", "opus", "aac", "flac"):
            fmt = "mp3"
        log_ledger({"endpoint": "audio/speech", "http": 501, "secs": round(time.time() - t0, 1),
                    "chars": len(text), "tts_format": fmt, "error": "tts disabled (set SUB_PROXY_TTS=1 + install piper-tts)"})
        if os.environ.get("SUB_PROXY_TTS") != "1":
            self._send(501, b'{"error":{"message":"TTS disabled: set SUB_PROXY_TTS=1 and install piper-tts with a voice model (see SUB_PROXY_TTS_VOICE)","type":"not_implemented"}}'); return
        wav, err = _piper_synth(text, body.get("voice") or "")
        if wav is None:
            log_ledger({"endpoint": "audio/speech", "http": 502, "secs": round(time.time() - t0, 1),
                        "chars": len(text), "tts_format": fmt, "error": str(err)[:200]})
            self._send(502, json.dumps({"error": {"message": "TTS failed: %s" % str(err)[:300], "type": "server_error"}}).encode()); return
        out = wav
        if fmt != "wav":
            conv = _ffmpeg_convert(wav, fmt)
            if conv is not None:
                out = conv
            else:
                fmt = "wav"
        ctype = {"mp3": "audio/mpeg", "wav": "audio/wav", "opus": "audio/opus",
                 "aac": "audio/aac", "flac": "audio/flac"}.get(fmt, "audio/wav")
        dur = 0.0
        try:
            _o = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                 "-of", "csv=p=0", "/dev/stdin"], input=out,
                                capture_output=True, timeout=20)
            dur = float(_o.stdout.decode().strip() or 0)
        except Exception:
            dur = round(len(out) / 32000.0, 2)
        log_ledger({"endpoint": "audio/speech", "model": body.get("model") or "piper",
                    "http": 200, "secs": round(time.time() - t0, 1), "chars": len(text),
                    "tts_format": fmt, "audio_secs": dur, "audio_bytes": len(out)})
        self._send(200, out, ctype=ctype)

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

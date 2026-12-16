#!/usr/bin/env python3
"""Add a "Muse Code" row to OpenMausBot's Settings -> AI limits panel.

Source: freshest of the host proxy's /v1/usage/live (polls Meta) and the
VM-facing proxy's /v1/usage/summary (last meter it saw). MUSE_USAGE_URL may
list several URLs, comma-separated.
Idempotent; re-run after every OpenMausBot update (updates replace dist-server).
Also adds a `museCode` engine entry to config.json if none exists, so the
account list includes it. A restart of OpenMausBot applies both.

Override the source with MUSE_USAGE_URL in the OpenMausBot service env.
"""
import json, os, re, shutil, sys, time

APP = os.path.expanduser("~/.mausbot/app/latest/node_modules/openmausbot/dist-server/server")
PU = os.path.join(APP, "plan-usage.js")
BUNDLE = os.path.join(os.path.dirname(APP), "index.js")  # what the server actually runs
CFG = os.path.expanduser("~/.mausbot/config.json")
MARK = "/* muse-meter-patch v1 */"

FETCH_MUSE = MARK + r'''
const MUSE_USAGE_URL = process.env.MUSE_USAGE_URL || "http://192.168.151.2:8920/v1/usage/summary";
/** Muse has no public meter endpoint: muse-sub-proxy keeps the last meter Meta sent with a reply. */
async function fetchMuse(account, deps) {
    const result = await fetchJson(deps.fetch, MUSE_USAGE_URL, { Accept: "application/json" }, deps.timeoutMs ?? PROVIDER_TIMEOUT_MS);
    if (!result.ok || result.body === null || typeof result.body !== "object")
        return errorRow(account, "Could not reach muse-sub-proxy");
    const meter = asRecord(result.body.meter), sub = asRecord(meter?.subscription);
    if (!sub)
        return errorRow(account, "muse-sub-proxy has no meter reading yet");
    const win = (value) => {
        const record = asRecord(value), used = finiteNumber(record?.used_percent);
        if (used == null)
            return closedWindow();
        const reset = finiteNumber(record?.resets_at);
        return openWindow(used, reset == null ? null : new Date(reset * 1000).toISOString());
    };
    const at = finiteNumber(meter?.updated_at);
    const stamp = at == null ? "" : ` · last report ${new Date(at * 1000).toISOString().slice(5, 16).replace("T", " ")} UTC`;
    return okRow(account, { plan: `${meter?.model ?? "Muse"}${stamp}`, fiveHour: win(sub.window), weekly: win(sub.weekly), extra: [], models: [] });
}
'''


def patch_js():
    src = open(PU).read()
    if MARK in src:
        print("plan-usage.js: already patched")
        return
    shutil.copy2(PU, PU + ".orig-%d" % int(time.time()))
    reps = [
        ('opencodeGo: "opencode", antigravityAgent: "antigravity" };',
         'opencodeGo: "opencode", antigravityAgent: "antigravity", museCode: "muse" };'),
        ('    antigravity: "Antigravity",\n};', '    antigravity: "Antigravity",\n    muse: "Muse Code",\n};'),
        ('async function fetchProvider(account, deps) {\n    let credential;\n',
         'async function fetchProvider(account, deps) {\n    let credential;\n    if (account.driver === "muse")\n        return await fetchMuse(account, deps).catch(() => errorRow(account, "Could not reach muse-sub-proxy"));\n'),
    ]
    for old, new in reps:
        if src.count(old) != 1:
            sys.exit("anchor not found exactly once, aborting (app changed?): %r" % old[:60])
        src = src.replace(old, new)
    src = src.rstrip("\n") + "\n" + FETCH_MUSE
    open(PU, "w").write(src)
    print("plan-usage.js: patched")


BUNDLE_FN = r"""/* muse-meter-patch v2 */async function fetchMuse(account2){const urls=(process.env.MUSE_USAGE_URL||"http://127.0.0.1:8920/v1/usage/live,http://192.168.151.2:8920/v1/usage/summary").split(",");const got=await Promise.all(urls.map(async(u)=>{try{const r=await globalThis.fetch(u.trim(),{headers:{Accept:"application/json"},signal:AbortSignal.timeout(8e3)});if(!r.ok)return null;const b=await r.json(),m=b&&(b.meter||b);return m&&m.subscription?m:null}catch{return null}}));const ms=got.filter(Boolean).sort((a,b)=>(b.updated_at||0)-(a.updated_at||0));const m=ms[0];if(!m)return errorRow(account2,"Could not reach muse-sub-proxy");const s=m.subscription;const w=(v)=>v&&typeof v.used_percent==="number"?openWindow(v.used_percent,typeof v.resets_at==="number"?new Date(v.resets_at*1e3).toISOString():null):closedWindow();const st=typeof m.updated_at==="number"?(m.live?" · live ":" · last report ")+new Date(m.updated_at*1e3).toISOString().slice(5,16).replace("T"," ")+" UTC":"";return okRow(account2,{plan:(m.model||"Muse")+st,fiveHour:w(s.window),weekly:w(s.weekly),extra:[],models:[]})}"""


def patch_bundle():
    src = open(BUNDLE).read()
    if "/* muse-meter-patch v2 */" in src:
        print("index.js bundle: already patched (v2)")
        return
    old = re.search(r"/\* muse-meter-patch v1 \*/async function fetchMuse\(account2\)\{.*?return errorRow\(account2,\"Could not reach muse-sub-proxy\"\)\}\}", src)
    if old:
        shutil.copy2(BUNDLE, BUNDLE + ".orig-%d" % int(time.time()))
        open(BUNDLE, "w").write(src[:old.start()] + BUNDLE_FN + src[old.end():])
        print("index.js bundle: upgraded v1 -> v2")
        return
    for name in ("function errorRow(", "function okRow(", "function openWindow(", "function closedWindow("):
        if src.count(name) != 1:
            sys.exit("bundle helper not unique, aborting: " + name)
    reps = [
        ('opencodeGo:"opencode",antigravityAgent:"antigravity"}',
         'opencodeGo:"opencode",antigravityAgent:"antigravity",museCode:"muse"}'),
        ('async function fetchProvider(account2,deps){let credential;',
         BUNDLE_FN + 'async function fetchProvider(account2,deps){let credential;if(account2.driver==="muse")return fetchMuse(account2);'),
    ]
    for old, new in reps:
        if src.count(old) != 1:
            sys.exit("bundle anchor not found exactly once, aborting: %r" % old[:60])
        src = src.replace(old, new)
    shutil.copy2(BUNDLE, BUNDLE + ".orig-%d" % int(time.time()))
    tmp = BUNDLE + ".tmp"
    open(tmp, "w").write(src)
    os.replace(tmp, BUNDLE)
    print("index.js bundle: patched")


def patch_limit_resets():
    """Model-picker usage tabs (/api/limit-resets): show Muse, never let its stale meter block the engine."""
    targets = [
        (os.path.join(APP, "limit-resets.js"),
         [('const REPORTED_DRIVERS = new Set(["claude", "codex", "grok", "opencode", "antigravity"]);',
           'const REPORTED_DRIVERS = new Set(["claude", "codex", "grok", "opencode", "antigravity", "muse"]);'),
          ('const SHOWN_ONLY_METERS = { antigravity: "Gemini" };',
           'const SHOWN_ONLY_METERS = { antigravity: "Gemini", muse: "last proxy report" };')]),
        (BUNDLE,
         [('REPORTED_DRIVERS=new Set(["claude","codex","grok","opencode","antigravity"])',
           'REPORTED_DRIVERS=new Set(["claude","codex","grok","opencode","antigravity","muse"])'),
          ('SHOWN_ONLY_METERS={antigravity:"Gemini"}',
           'SHOWN_ONLY_METERS={antigravity:"Gemini",muse:"last proxy report"}')]),
    ]
    for path, reps in targets:
        src = open(path).read()
        if '"muse"' in src and 'last proxy report' in src:
            print(os.path.basename(path) + ": limit list already patched")
            continue
        for old, new in reps:
            if src.count(old) != 1:
                sys.exit("limit anchor not found exactly once in %s: %r" % (path, old[:50]))
            src = src.replace(old, new)
        tmp = path + ".tmp"
        open(tmp, "w").write(src)
        os.replace(tmp, path)
        print(os.path.basename(path) + ": limit list patched")


def patch_cfg():
    c = json.load(open(CFG))
    inst = c.setdefault("instances", {})
    if any((v or {}).get("driver") == "museCode" for v in inst.values()):
        print("config.json: museCode engine already present")
        return
    shutil.copy2(CFG, CFG + ".bak-musemeter-%d" % int(time.time()))
    inst["museCode"] = {"driver": "museCode", "displayName": "Muse Code"}
    tmp = CFG + ".tmp"
    json.dump(c, open(tmp, "w"), indent=2)
    os.chmod(tmp, os.stat(CFG).st_mode & 0o777)
    os.replace(tmp, CFG)
    print("config.json: added museCode engine")


if __name__ == "__main__":
    patch_js()
    patch_bundle()
    patch_limit_resets()
    patch_cfg()

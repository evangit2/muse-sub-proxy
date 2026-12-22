# Harnesses & tool bridge

Upstream rejects bare/OpenAI-shaped tool defs (`403
client_attestation_denied`) but accepts the genuine client's verbatim
definitions (`tools_muse.json`, 35 tools, refreshed by sniffing a real
`muse exec` — see `docs/reverse-engineering.md`). The proxy translates
harness tool names/args ↔ verbatim defs per call; unmappable tools are
dropped from the upstream call and named (`dropped_tools` in the ledger) —
never faked. A mapped call whose required args can't be reconstructed
400s naming the tool + missing keys.

## Per-harness mapping (all verified live unless noted)

| Harness | Mapping highlights | Caveats |
|---|---|---|
| OpenCode | `shell→bash`, `read/write/edit`, `glob`/`grep→search`, `skill→read_skill` (`name`+`id` alias-filled), `subagent→subagent_spawn`, `webfetch`/`websearch` | websearch provider pinned via plugin (see `docs/search.md`) |
| Claude Code | `Bash/Read/Write/Edit/Glob/Grep/Skill/Task/WebFetch/WebSearch`, namespaces, `thinking` replay, real images | `NotebookEdit`/`AskUserQuestion` via bash (no twin); `WebFetch` always emits `prompt` |
| Codex CLI | `exec_command`/`shell_command`, `write_stdin`, `update_plan`/goals via bash files, `spawn/wait/send/close/resume` → `subagent_*`, Live voice WS | exec router has no spawn/plan/goal handler at any spelling — namespace stripped upstream, note redirects to bash; `write_todos` verbatim **poisons** a namespace (403) — never emit it |
| Hermes | `terminal`, `execute_code`, `read_file/write_file/patch/search_files`, `web_search/web_extract`, `memory`, `todo_list`, `skill_view`, `delegate_task` | built from a live registry dump; `SEARXNG_URL` → `/v1/search` |
| Cline + any | best-effort names per official docs; exact CLI names pass through | harness-required args validated per call |

## Gotchas worth knowing

- `prompt_cache_key` (`tbh:main:<uuid>`) is required — bare ember requests
  500 without one; one stable key per process preserves prefix caching.
- Tool-mode default effort is `minimal`; `max_output_tokens` defaults to
  128000. Streamed tool replies arrive buffered (one SSE chunk + DONE).
- Hosted tools in mixed Responses requests: `web_search_preview`,
  `code_interpreter` (needs `include: ["code_interpreter_call.outputs"]`),
  `image_generation` (image models only; dropped for LLMs). Their output
  items pass through translation verbatim.

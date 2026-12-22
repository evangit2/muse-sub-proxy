# Search & scrape APIs

Upstream has **no** REST search/scrape surface (probed: `/search`,
`/web/search`, `/fetch`, `/scrape` all 404) — but the sub exposes
server-side search + page-open via the Responses hosted tools
(`web_search_preview`/`web_search`, returning `web_search_call` items
with `search`/`open_page` actions and `url_citation` annotations).
These endpoints run that hosted tool upstream and project it into the
standard shapes custom-provider harnesses consume. All ledgered
(`web/search`, `web/fetch`). Hosted search is heavy (~20–130k input
tokens per call) — fine for harness use, don't hammer it.

| Endpoint | Shape | Use |
|---|---|---|
| `GET\|POST /v1/search?q=…[&format=json]` | SearXNG (`query`, `results[{title,url,content,score,…}]`) | Hermes `SEARXNG_URL`, SearXNG parsers |
| `POST /v1/web/search {query, max_results}` | Tavily-style (`results[].content/score`) | Tavily-shaped clients |
| `POST /v1/web/fetch {urls:[…]}` / `GET /v1/web/fetch?url=` | Tavily-extract-style (`results[].raw_content`) | fetch providers, scrapers |

Input also accepts Brave-ish aliases (`count`/`maxResults`); model
override via `SUB_PROXY_SEARCH_MODEL` (non-`muse-*` ids map to
`muse-ember-1.1`). Titles/snippets are best-effort (from citations +
`open_page`, not a dedicated index).

## Wiring into OpenCode

Built-in providers are Exa/Firecrawl/Parallel/Tavily/TinyFish (+Claude
Agent, Perplexity when connected) — no SearXNG. Use the
[`opencode-web-providers`](https://github.com/d0nj/opencode-web-providers)
plugin (registers custom search/fetch providers), pointing its
endpoints at this proxy's `/v1/search` and `/v1/web/fetch`:

```jsonc
{
  "websearch": { "provider": "muse-sub" },
  "plugins": [{
    "package": "/path/to/opencode-web-providers",
    "options": { "custom": {
      "search": { "muse-sub": {
        "name": "Muse Sub Search",
        "endpoint": "http://127.0.0.1:8920/v1/search",
        "method": "GET",
        "headers": { "Authorization": "Bearer sk-proxy-dummy" },
        "query": { "q": "{query}", "format": "json", "count": "{maxResults}" },
        "maxResults": 8, "timeout": 120,
        "response": { "results": "results", "url": "url", "title": "title", "content": "content" },
        "default": true } },
      "fetch": { "muse-sub-fetch": {
        "name": "Muse Sub Fetch",
        "endpoint": "http://127.0.0.1:8920/v1/web/fetch",
        "method": "POST",
        "headers": { "Authorization": "Bearer sk-proxy-dummy", "Content-Type": "application/json" },
        "body": { "urls": ["{url}"] },
        "formats": ["markdown", "text"],
        "response": { "content": "results[0].raw_content", "title": "results[0].url", "finalUrl": "results[0].url" } } }
    } }
  }]
}
```

Hermes needs no plugin: `SEARXNG_URL=http://127.0.0.1:8920` (its bundled
SearXNG provider calls `{url}/search?q=&format=json`).

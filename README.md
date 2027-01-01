
# AikoIndex

AI Compatibility Ranking of Websites — a live index that scans sites for
AI accessibility and lets AI agents query the index via MCP.

AikoIndex helps two audiences at once: site owners see how visible their
resources are to AI agents, and agents get a reliable directory of sites
with pre-computed accessibility data instead of guessing from page text.

![License](https://img.shields.io/badge/license-MIT-blue)
![MCP Registry](https://img.shields.io/badge/registry-io.github.AikoIndex-blueviolet)
![Endpoint](https://img.shields.io/badge/endpoint-aikoindex.online/mcp-success)

Listed in the official MCP registry: [`io.github.AikoIndex/aikoindex.online`](https://registry.modelcontextprotocol.io/v0.1/servers?search=io.github.AikoIndex)

## How it works

Each scan runs 17 checks — `llms.txt`, structured data (Schema.org, JSON-LD),
readability without JavaScript, crawler and AI-bot access, MCP server probing —
and caches the result for 24 hours. Checks that do not apply to a site
(e.g. bot probes behind an anti-bot wall) are reported as `null` and excluded
from the total score.

Two indices are maintained:
- **Compatibility Index** — how many of the 17 AI-accessibility checks a site passes
- **Trust Index** — should the site be trusted

## MCP endpoint

    https://aikoindex.online/mcp

### Connect

Claude Code:

    claude mcp add --transport http aikoindex https://aikoindex.online/mcp

Claude Desktop: Settings → Connectors → Add custom connector, URL as above.

### Tools

| Tool | Description |
|------|-------------|
| `get_stats` | Index statistics: sites, candidates, interactions, agents |
| `list_top_sites_tool` | Top sites ranked by AI compatibility |
| `check_site` | Full 17-check scan (cached within 24h), stores result in the index. Works on self-hosted copies too; only the automated indexer is hosted-instance only |
| `fetch_via_index` | Fetch site data from the index for an agent's task |

**Limits:** 100 scans per day per IP.

## Self-hosting

Requires Python 3.10+ and a WSGI host (developed against Passenger).

pip install -r requirements.txt
Point the web app to web_server.py; static files (index.html, llms.txt) live in the same directory. Databases (main.db, potential.db) are created automatically on first start.

Databases are stored in `~/Aikoindex` by default. Override with the `AIKOIDEX_BASE` environment variable — useful for running a second instance side by side:

AIKOIDEX_BASE=/path/to/data python web_server.py

The site scanner is part of this release: self-hosted copies support manual scans via /api/scan and the check_site MCP tool. Only the automated indexer is not included — it runs on the hosted instance at https://aikoindex.online.

Admin token is read from the environment variable AIKOIDEX_ADMIN_TOKEN.

## License

MIT

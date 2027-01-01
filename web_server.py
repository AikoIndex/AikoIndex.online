#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""AikoIndex: Flask-приложение с веб-API и MCP-эндпоинтом (JSON-RPC поверх HTTP)."""

import json
import sqlite3
import time
import threading
import uuid
from pathlib import Path
from flask import Flask, request, jsonify, send_from_directory
from db import (
    list_top_sites, init_db, upsert_site, touch_site, is_fresh,
    get_site_with_history, get_stats, normalize_url, is_junk_url,
    check_client_limit, consume_client_limit, record_interaction,
    upsert_agent_seen, log_agent_event, list_agents, list_agent_events,
    bump_scan, last_scan_age_sec, FORCE_COOLDOWN_MIN
)

try:
    from scanner import scan_site
    SCANNER_AVAILABLE = True
except ImportError:
    SCANNER_AVAILABLE = False
    scan_site = None

SCANNER_UNAVAILABLE = ("Scanner is not part of the public release. "
                       "Use the hosted instance at https://aikoindex.online")

import os  # noqa: E402
ADMIN_TOKEN = os.environ.get("AIKOIDEX_ADMIN_TOKEN", "")

BASE = Path(os.environ.get("AIKOIDEX_BASE", str(Path.home() / "Aikoindex")))
init_db()

app = Flask(__name__, static_folder=None)

API_VERSION = "1.0"
COMPAT_TOTAL = 17  # максимум; фактический total приходит из скана (N/A уменьшает его)
SCAN_SEM = threading.Semaphore(100)
_lock = threading.Lock()
_last_ts = 0.0
_last_dur = 0.0

SESSION_TTL = 24 * 3600  # сек; сессии старше — подчищаются


def _dynamic_wait():
    global _last_ts
    with _lock:
        now = time.time()
        if _last_dur >= 3.0:
            wait_until = _last_ts + _last_dur
            if now < wait_until:
                time.sleep(wait_until - now)
        _last_ts = time.time()


def _scan_with_sem(url):
    global _last_dur
    _dynamic_wait()
    with SCAN_SEM:
        t0 = time.time()
        result = scan_site(url)
        elapsed = time.time() - t0
        with _lock:
            _last_dur = elapsed
        return result


# ---------- Веб-API ----------

@app.route("/")
@app.route("/index.html")
def index():
    return send_from_directory(BASE, "index.html")


@app.route("/llms.txt")
def llms_txt():
    return send_from_directory(BASE, "llms.txt", mimetype="text/plain")


@app.route("/api/sites")
def api_sites():
    limit = int(request.args.get("limit", 50))
    return jsonify(list_top_sites(limit))


@app.route("/api/site")
def api_site():
    url = request.args.get("url", "")
    if not url:
        return jsonify({"error": "url is required"}), 400
    url = normalize_url(url)
    site, history = get_site_with_history(url)
    if not site:
        return jsonify({"error": "site not found"}), 404
    return jsonify({
        "site": site,
        "history": [
            {"task": h[0], "outcome": h[1], "barrier": h[2],
             "latency_ms": h[3], "timestamp": h[4]}
            for h in history[:20]
        ],
    })


def _interactions_for(url, limit=20):
    """Свежие взаимодействия по URL из обеих баз (для ленты в модалке сайта)."""
    out = []
    for db_name, table in (("main.db", "interactions_main"),
                           ("potential.db", "interactions_potential")):
        db_path = BASE / db_name
        if not db_path.exists():
            continue
        con = sqlite3.connect(str(db_path))
        con.row_factory = sqlite3.Row
        try:
            rows = con.execute(
                "SELECT task,outcome,barrier,agent_id,latency_ms,timestamp "
                "FROM {} WHERE url=? ORDER BY id DESC LIMIT ?".format(table),
                (url, limit)
            ).fetchall()
            out.extend(dict(r) for r in rows)
        except Exception:
            pass
        finally:
            con.close()
    out.sort(key=lambda r: r.get("timestamp") or "", reverse=True)
    return out[:limit]


@app.route("/api/site/interactions")
def api_site_interactions():
    url = request.args.get("url", "")
    if not url:
        return jsonify({"error": "url is required"}), 400
    try:
        url = normalize_url(url)
    except Exception:
        pass
    return jsonify(_interactions_for(url))


@app.route("/api/agents")
def api_agents():
    return jsonify(list_agents())


@app.route("/api/agent/events")
def api_agent_events():
    return jsonify(list_agent_events(request.args.get("agent_id", "")))


@app.route("/api/stats")
def api_stats():
    return jsonify(get_stats())


@app.route("/health")
def health():
    return jsonify({"status": "ok", "stats": get_stats()})


@app.route("/api/scan", methods=["POST"])
def api_scan():
    body = request.get_json(silent=True) or {}
    raw_url = (body.get("url") or "").strip()
    if not raw_url:
        return jsonify({"error": "url is required"}), 400
    url = normalize_url(raw_url)
    if is_junk_url(url):
        return jsonify({"error": "invalid or junk url"}), 400

    if not SCANNER_AVAILABLE:
        return jsonify({"error": SCANNER_UNAVAILABLE}), 503

    ip = request.headers.get("X-Forwarded-For", request.remote_addr or "unknown").split(",")[0].strip()
    agent_id = request.headers.get("X-Agent-Id", f"ip:{ip}")
    client_id = f"ip:{ip}"

    ok, _ = check_client_limit(client_id)
    if not ok:
        return jsonify({"error": "Daily scan limit reached (100/day per IP)."}), 429

    bump_scan(not agent_id.startswith("ip:"))

    force = bool(body.get("force") or body.get("fresh"))

    # Порядок важен: сначала проверяем свежесть кеша, и только если записи
    # нет или она старше 24 часов — сканируем и сохраняем.
    # force:true пропускает кеш — ручной запрос должен показать свежую
    # картину (вебмастер проверяет, внедрились ли его изменения).
    if is_fresh(url) and not force:
        site, history, _found = touch_site(url, agent_id=agent_id)
        if site is not None:
            return jsonify({
                "url": site["url"],
                "title": site.get("title"),
                "compat_score": site.get("compat_score"),
                "compat_total": site.get("compat_total") or COMPAT_TOTAL,
                "details": _as_dict(site.get("compat_details")),
                "cached": True,
            })

    # Защита от спама форс-пересканами: один и тот же URL — не чаще раза в
    # FORCE_COOLDOWN_MIN минут. Кулдаун отсчитывается от самого свежего скана.
    age = last_scan_age_sec(url)
    if force and age is not None and age < FORCE_COOLDOWN_MIN * 60:
        return jsonify({
            "error": (f"This site was scanned {int(age // 60)} min ago. "
                      f"Forced rescans are allowed once every {FORCE_COOLDOWN_MIN} minutes."),
            "retry_after_sec": int(FORCE_COOLDOWN_MIN * 60 - age),
        }), 429

    consume_client_limit(client_id)
    result = _scan_with_sem(url)
    upsert_site(result["url"], result["title"],
                result["compat_score"], result.get("compat_total", COMPAT_TOTAL),
                result["details"], agent_id=agent_id)
    result["cached"] = False
    return jsonify(result)


@app.route("/api/site/delete", methods=["DELETE", "OPTIONS"])
def api_site_delete():
    if request.method == "OPTIONS":
        return ("", 204, {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "DELETE, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type, X-Admin-Token",
        })
    if request.headers.get("X-Admin-Token", "") != ADMIN_TOKEN:
        return jsonify({"error": "unauthorized"}), 401
    url = (request.args.get("url") or "").strip()
    if not url:
        return jsonify({"error": "url is required"}), 400
    try:
        url = normalize_url(url)
    except Exception:
        pass

    removed = 0
    with _lock:
        for db_name in ("main.db", "potential.db"):
            db_path = BASE / db_name
            if not db_path.exists():
                continue
            con = sqlite3.connect(str(db_path))
            cur = con.cursor()
            tables = [r[0] for r in cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
            for t in tables:
                cols = [r[1] for r in cur.execute("PRAGMA table_info({})".format(t)).fetchall()]
                if "url" not in [c.lower() for c in cols]:
                    continue
                ucol = next(c for c in cols if c.lower() == "url")
                cur.execute("DELETE FROM {} WHERE {} = ?".format(t, ucol), (url,))
                removed += cur.rowcount
            con.commit()
            con.close()
    return jsonify({"ok": True, "removed": removed})


# ---------- MCP (JSON-RPC поверх HTTP) ----------

MCP_SERVER_INFO = {"name": "aikoindex", "version": "1.0.0"}

MCP_TOOLS = [
    {
        "name": "get_stats",
        "description": "Index statistics: number of sites, candidates, interactions and agents.",
        "inputSchema": {"type": "object", "properties": {}}
    },
    {
        "name": "list_top_sites_tool",
        "description": "Top sites in the index ranked by AI compatibility (compat_score, up to 17 checks; an inapplicable check is excluded from the total).",
        "inputSchema": {
            "type": "object",
            "properties": {"limit": {"type": "integer", "default": 10}}
        }
    },
    {
        "name": "check_site",
        "description": "Check a website's compatibility with AI agents: returns a cached result instantly if the scan is fresh (within 24 hours), otherwise performs a full scan of 17 accessibility checks and stores the result in the index. Checks that do not apply to the site (e.g. bot probes behind an anti-bot wall) are reported as null and excluded from compat_total.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "url": {"type": "string", "description": "URL of the site to check"},
                "agent_id": {"type": "string", "description": "ID of the calling agent"}
            },
            "required": ["url"]
        }
    },
    {
        "name": "fetch_via_index",
        "description": "Fetch site data from the index for an agent's task; records the interaction in the database. Returns found: false if the site is not indexed yet — call check_site first.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "url": {"type": "string", "description": "URL of the site"},
                "task": {"type": "string", "description": "What the agent needs the site for"},
                "agent_id": {"type": "string", "description": "ID of the calling agent"}
            },
            "required": ["url"]
        },
    },
]

# Флаги, для которых True означает барьер (в остальных случаях барьер — не-True)
BARRIER_INVERTED = {"blocks_crawlers", "blocked_by_antibot", "meta_noai"}


def _as_dict(details):
    """compat_details может прийти строкой JSON — приводим к словарю."""
    if isinstance(details, dict):
        return details
    if isinstance(details, str):
        try:
            parsed = json.loads(details)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _barriers(checks: dict) -> list:
    out = []
    for k, v in (checks or {}).items():
        if v is None:
            continue  # непроверенное (N/A) — не барьер
        if k in BARRIER_INVERTED:
            if v is True:
                out.append(k)
        elif v is not True:
            out.append(k)
    return out


def tool_result(payload: dict, summary: str = ""):
    text = summary or json.dumps(payload, ensure_ascii=False)
    return {
        "content": [{"type": "text", "text": text}],
        "structuredContent": {"api_version": API_VERSION, **payload},
    }


def _summary_check_site(d: dict) -> str:
    total = d.get("compat_total", COMPAT_TOTAL)
    bar = ", ".join(d.get("barriers", []))
    cached = " (cached)" if d.get("cached") else ""
    return (f"{d['url']}: {d.get('compat_score', 0)}/{total} AI tools available{cached}. "
            f"Barriers: {bar or 'none'}.")


def _summary_top_sites(items: list) -> str:
    lines = [f"{i + 1}. {s.get('url')} — {s.get('compat_score', 0)}/{s.get('compat_total', COMPAT_TOTAL)} "
             f"(requests prev: {s.get('requests_prev', 0)})"
             for i, s in enumerate(items)]
    return "\n".join(lines) or "Index is empty."


def _summary_stats(s: dict) -> str:
    scans = s.get("scans") or {}
    return (f"Sites: {s.get('sites', 0)} · Potential: {s.get('potential', 0)} · "
            f"Interactions: {s.get('interactions', 0)} · Agents: {s.get('agents', 0)} · "
            f"Scans: {scans.get('manual', 0)} manual / {scans.get('agent', 0)} agent")


# Сессии MCP: имя клиента из initialize становится agent_id
sessions = {}
_sessions_lock = threading.Lock()


def _prune_sessions():
    """Удаляет сессии старше TTL. Вызывается под блокировкой."""
    cutoff = time.time() - SESSION_TTL
    stale = [sid for sid, s in sessions.items() if s.get("ts", 0) < cutoff]
    for sid in stale:
        del sessions[sid]


def _mcp_identity():
    """Всегда возвращает кортеж (agent_id, client_id)."""
    sid = request.headers.get("Mcp-Session-Id", "")
    ip = request.headers.get("X-Forwarded-For", request.remote_addr or "unknown").split(",")[0].strip()
    if sid and sid in sessions:
        return sessions[sid].get("agent_id", "anonymous"), f"ip:{ip}"
    header_agent = request.headers.get("X-Agent-Id", f"ip:{ip}")
    return header_agent, f"ip:{ip}"


def _mcp_check_site(args):
    raw_url = (args.get("url") or "").strip()
    if not raw_url:
        raise ValueError("url is required")
    url = normalize_url(raw_url)
    if is_junk_url(url):
        raise ValueError("invalid or junk url")

    if not SCANNER_AVAILABLE:
        raise ValueError(SCANNER_UNAVAILABLE)

    agent_id, client_id = _mcp_identity()
    if args.get("agent_id"):
        agent_id = args["agent_id"]

    ok, _ = check_client_limit(client_id)
    if not ok:
        raise ValueError("Daily scan limit reached (100/day per IP)")

    bump_scan(True)

    # Сначала свежесть кеша — только потом решение о скане
    if is_fresh(url):
        site, history, _found = touch_site(url, agent_id=agent_id)
        if site is not None:
            checks_payload = _as_dict(site.get("compat_details"))
            return {
                "url": site["url"],
                "title": site.get("title"),
                "cached": True,
                "compat_score": site.get("compat_score"),
                "compat_total": site.get("compat_total") or COMPAT_TOTAL,
                "checks": checks_payload,
                "barriers": _barriers(checks_payload),
                "trust_score": site.get("trust_score"),
                "history": [
                    {"task": h[0], "outcome": h[1], "barrier": h[2],
                     "latency_ms": h[3], "timestamp": h[4]}
                    for h in (history or [])[:20]
                ],
            }

    consume_client_limit(client_id)
    result = _scan_with_sem(url)
    upsert_site(result["url"], result["title"],
                result["compat_score"], result.get("compat_total", COMPAT_TOTAL),
                result["details"], agent_id=agent_id)
    checks_payload = _as_dict(result.get("details"))
    return {
        "url": result["url"],
        "title": result.get("title"),
        "cached": False,
        "compat_score": result.get("compat_score"),
        "compat_total": result.get("compat_total", COMPAT_TOTAL),
        "checks": checks_payload,
        "barriers": _barriers(checks_payload),
    }


def _mcp_fetch_via_index(args):
    raw_url = (args.get("url") or "").strip()
    if not raw_url:
        raise ValueError("url is required")
    url = normalize_url(raw_url)

    agent_id, _client_id = _mcp_identity()
    if args.get("agent_id"):
        agent_id = args["agent_id"]

    site, history = get_site_with_history(url)
    if not site:
        return {"url": url, "found": False,
                "hint": "Site is not in the index. Call check_site first."}
    touch_site(url, agent_id=agent_id)
    record_interaction(url, args.get("task", ""), "success", None, agent_id, 0)
    return {
        "url": site["url"],
        "found": True,
        "title": site.get("title"),
        "compat_score": site.get("compat_score"),
        "compat_total": site.get("compat_total") or COMPAT_TOTAL,
        "trust_score": site.get("trust_score"),
        "details": _as_dict(site.get("compat_details")),
    }


MCP_IMPL = {
    "get_stats": lambda args: get_stats(),
    "list_top_sites_tool": lambda args: {
        "sites": list_top_sites(max(1, min(int(args.get("limit", 10)), 50)))
    },
    "check_site": _mcp_check_site,
    "fetch_via_index": _mcp_fetch_via_index,
}


def _mcp_handle(method, params):
    if method == "initialize":
        client_info = params.get("clientInfo") or {}
        agent_id = (client_info.get("name") or "anonymous")[:100]
        upsert_agent_seen(agent_id)  # агент появился — фиксируем в реестре
        sid = request.headers.get("Mcp-Session-Id") or uuid.uuid4().hex
        with _sessions_lock:
            _prune_sessions()
            sessions[sid] = {"agent_id": agent_id, "ts": time.time()}
        return {
            "protocolVersion": params.get("protocolVersion", "2025-06-18"),
            "capabilities": {"tools": {}},
            "serverInfo": MCP_SERVER_INFO,
        }, sid
    if method in ("notifications/initialized", "initialized"):
        return {}, None
    if method == "tools/list":
        return {"tools": MCP_TOOLS}, None
    if method == "ping":
        return {}, None
    if method == "tools/call":
        name = params.get("name", "")
        fn = MCP_IMPL.get(name)
        if fn is None:
            raise ValueError(f"Unknown tool: {name}")
        # Логируем вызов до исполнения: в журнале остаётся даже упавший вызов
        agent_id, _client_id = _mcp_identity()
        call_args = params.get("arguments") or {}
        if call_args.get("agent_id"):
            agent_id = call_args["agent_id"]
        log_agent_event(agent_id, name, json.dumps(call_args, ensure_ascii=False))
        data = fn(call_args)
        if name == "get_stats":
            return tool_result(data, _summary_stats(data)), None
        if name == "list_top_sites_tool":
            return tool_result(data, _summary_top_sites(data.get("sites", []))), None
        if name == "fetch_via_index":
            summary = (_summary_check_site(data) if data.get("found")
                       else f"{data['url']}: not in the index yet. Call check_site first.")
            return tool_result(data, summary), None
        return tool_result(data, _summary_check_site(data)), None
    raise ValueError(f"Method not found: {method}")


MCP_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Mcp-Session-Id",
}


@app.route("/mcp", methods=["POST", "OPTIONS"])
def mcp_endpoint():
    if request.method == "OPTIONS":
        resp = jsonify({})
        for k, v in MCP_HEADERS.items():
            resp.headers[k] = v
        return resp, 204

    msg = request.get_json(silent=True)
    if msg is None:
        return jsonify({"jsonrpc": "2.0", "id": None,
                        "error": {"code": -32700, "message": "Parse error"}}), 400
    rid = msg.get("id")
    if rid is None:  # notification — отвечать нечего
        return "", 202
    try:
        result, sid = _mcp_handle(msg.get("method"), msg.get("params") or {})
        resp = jsonify({"jsonrpc": "2.0", "id": rid, "result": result})
        if sid:
            resp.headers["Mcp-Session-Id"] = sid
        for k, v in MCP_HEADERS.items():
            resp.headers[k] = v
        return resp
    except Exception as e:
        return jsonify({"jsonrpc": "2.0", "id": rid,
                        "error": {"code": -32603, "message": str(e)}}), 200


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=8080)

import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

BASE_DIR = os.environ.get("AIKOIDEX_BASE", os.path.join(os.path.expanduser("~"), "Aikoindex"))
MAIN_DB = os.path.join(BASE_DIR, "main.db")
POTENTIAL_DB = os.path.join(BASE_DIR, "potential.db")

MAIN_LIMIT = 1_000_000
CACHE_TTL_HOURS = 24
DAILY_LIMIT_PER_CLIENT = 100
PROMOTE_MIN_SPREAD_SEC = 0
STALE_DAYS = 7  # сколько дней кандидат живёт без запросов, прежде чем его удалит очистка
FORCE_COOLDOWN_MIN = 10  # минимальный интервал между принудительными пересканами одного URL

COMPAT_TOTAL = 17  # 16 прежних чеков + has_mcp


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _connect(path):
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    conn.execute("PRAGMA journal_mode=WAL")  # читатели не ждут писателя
    return conn


def get_main_conn():
    return _connect(MAIN_DB)


def get_potential_conn():
    return _connect(POTENTIAL_DB)


def _ensure_column(conn, table, column_def):
    """Миграция: добавляет колонку, если её ещё нет."""
    name = column_def.split()[0]
    cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
    if name not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column_def}")


def init_db():
    c_main = get_main_conn()
    c_main.execute("CREATE TABLE IF NOT EXISTS metrics ("
                   "key TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0)")
    c_main.executescript("""
    CREATE TABLE IF NOT EXISTS sites_main (
        url TEXT PRIMARY KEY,
        title TEXT,
        compat_score REAL DEFAULT 0,
        compat_details TEXT,
        trust_score REAL DEFAULT 0.0,
        last_scanned TEXT,
        requests_total INTEGER DEFAULT 0,
        requests_24h INTEGER DEFAULT 0,
        requests_prev INTEGER DEFAULT 0,
        last_requested TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_main_prev ON sites_main(requests_prev);
    CREATE INDEX IF NOT EXISTS idx_main_total ON sites_main(requests_total);
    CREATE TABLE IF NOT EXISTS interactions_main (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        url TEXT,
        task TEXT,
        outcome TEXT,
        barrier TEXT,
        agent_id TEXT,
        latency_ms INTEGER,
        timestamp TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_inter_main_url ON interactions_main(url);
    CREATE TABLE IF NOT EXISTS agents_main (
        id TEXT PRIMARY KEY,
        last_seen TEXT,
        interactions_count INTEGER DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS client_limits (
        client_id TEXT PRIMARY KEY,
        day TEXT,
        scans_used INTEGER DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS agent_log_main (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        agent_id TEXT NOT NULL,
        method TEXT NOT NULL,
        detail TEXT DEFAULT '',
        ts REAL NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_agent_log_agent ON agent_log_main(agent_id);
    CREATE INDEX IF NOT EXISTS idx_agent_log_agent_ts ON agent_log_main(agent_id, ts);
    """)
    # миграция: динамический total (N/A уменьшает знаменатель)
    _ensure_column(c_main, "sites_main", "compat_total INTEGER DEFAULT 17")
    c_main.commit()
    c_main.close()

    c_pot = get_potential_conn()
    c_pot.executescript("""
    CREATE TABLE IF NOT EXISTS sites_potential (
        url TEXT PRIMARY KEY,
        title TEXT,
        compat_score REAL DEFAULT 0,
        compat_details TEXT,
        last_scanned TEXT,
        requests_total INTEGER DEFAULT 0,
        requests_24h INTEGER DEFAULT 0,
        requests_prev INTEGER DEFAULT 0,
        first_seen TEXT,
        last_requested TEXT,
        seen_agents TEXT DEFAULT '[]'
    );
    CREATE INDEX IF NOT EXISTS idx_pot_prev ON sites_potential(requests_prev);
    CREATE INDEX IF NOT EXISTS idx_pot_first_seen ON sites_potential(first_seen);
    CREATE TABLE IF NOT EXISTS interactions_potential (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        url TEXT,
        task TEXT,
        outcome TEXT,
        barrier TEXT,
        agent_id TEXT,
        latency_ms INTEGER,
        timestamp TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_inter_pot_url ON interactions_potential(url);
    CREATE TABLE IF NOT EXISTS agents_potential (
        id TEXT PRIMARY KEY,
        last_seen TEXT,
        interactions_count INTEGER DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS client_limits (
        client_id TEXT PRIMARY KEY,
        day TEXT,
        scans_used INTEGER DEFAULT 0
    );
    """)
    _ensure_column(c_pot, "sites_potential", "compat_total INTEGER DEFAULT 17")
    c_pot.commit()
    c_pot.close()


# ---------- Валидация и нормализация ----------

def normalize_url(url: str) -> str:
    from urllib.parse import urlparse
    if not url:
        return ""
    url = url.strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    p = urlparse(url)
    host = p.hostname.lower() if p.hostname else ""
    parts = host.split(".")
    if len(parts) > 2:
        host = ".".join(parts[-2:])
    scheme = "https" if p.scheme == "https" else "http"
    return f"{scheme}://{host}"


def is_junk_url(url: str) -> bool:
    import re
    from urllib.parse import urlparse
    if not url or len(url) > 2000:
        return True
    p = urlparse(url)
    if p.scheme not in ("http", "https"):
        return True
    host = (p.hostname or "").lower()
    if not host or "." not in host:
        return True
    if host in ("localhost", "127.0.0.1", "::1"):
        return True
    if re.match(r"^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)", host):
        return True
    if re.match(r"^(169\.254\.|0\.|100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.)", host):
        return True
    return False


# ---------- Лимиты ----------

def check_client_limit(client_id: str) -> (bool, int):
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    for db_path in (MAIN_DB, POTENTIAL_DB):
        conn = _connect(db_path)
        row = conn.execute(
            "SELECT day, scans_used FROM client_limits WHERE client_id=?", (client_id,)
        ).fetchone()
        conn.close()
        if row and row["day"] == today and row["scans_used"] >= DAILY_LIMIT_PER_CLIENT:
            return False, 0
    return True, DAILY_LIMIT_PER_CLIENT


def consume_client_limit(client_id: str):
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    conn = get_potential_conn()
    row = conn.execute(
        "SELECT day, scans_used FROM client_limits WHERE client_id=?", (client_id,)
    ).fetchone()
    if row and row["day"] == today:
        conn.execute(
            "UPDATE client_limits SET scans_used=scans_used+1 WHERE client_id=?", (client_id,)
        )
    else:
        conn.execute(
            "INSERT OR REPLACE INTO client_limits (client_id, day, scans_used) VALUES (?, ?, 1)",
            (client_id, today)
        )
    conn.commit()
    conn.close()


# ---------- Учёт агентов (MCP) ----------

def upsert_agent_seen(agent_id: str):
    """Агент появился (initialize) — создаём запись или обновляем last_seen."""
    now = _now_iso()
    c = get_main_conn()
    try:
        c.execute(
            "INSERT INTO agents_main (id, last_seen, interactions_count) VALUES (?, ?, 0) "
            "ON CONFLICT(id) DO UPDATE SET last_seen=?",
            (agent_id, now, now)
        )
        c.commit()
    finally:
        c.close()


def log_agent_event(agent_id: str, method: str, detail: str = ""):
    """Записывает конкретное действие агента в журнал."""
    c = get_main_conn()
    try:
        c.execute(
            "INSERT INTO agent_log_main (agent_id, method, detail, ts) VALUES (?, ?, ?, ?)",
            (agent_id, method, (detail or "")[:500], time.time())
        )
        c.commit()
    finally:
        c.close()


def list_agents(limit=100):
    """Реестр агентов из обеих баз: счётчики суммируются, last_seen — максимум."""
    out = {}
    for db_path, table in ((MAIN_DB, "agents_main"), (POTENTIAL_DB, "agents_potential")):
        try:
            conn = _connect(db_path)
        except sqlite3.OperationalError:
            continue
        try:
            rows = conn.execute(
                f"SELECT id, last_seen, interactions_count FROM {table} LIMIT ?",
                (limit,)
            ).fetchall()
        except sqlite3.OperationalError:
            rows = []
        finally:
            conn.close()
        for r in rows:
            aid = r["id"] or "anonymous"
            cur = out.get(aid)
            if cur is None:
                out[aid] = {"agent_id": aid, "last_seen": r["last_seen"],
                            "interactions": r["interactions_count"] or 0}
            else:
                cur["interactions"] += r["interactions_count"] or 0
                if (r["last_seen"] or "") > (cur["last_seen"] or ""):
                    cur["last_seen"] = r["last_seen"]
    agents = sorted(out.values(), key=lambda a: a["last_seen"] or "", reverse=True)
    return agents[:limit]


def list_agent_events(agent_id: str, limit=100):
    c = get_main_conn()
    try:
        rows = c.execute(
            "SELECT method, detail, ts FROM agent_log_main "
            "WHERE agent_id=? ORDER BY id DESC LIMIT ?",
            (agent_id, limit)
        ).fetchall()
    finally:
        c.close()
    return [{"method": r["method"], "detail": r["detail"], "ts": r["ts"]} for r in rows]


# ---------- Счётчики и кэш ----------

def bump_scan(is_agent: bool) -> None:
    """+1 в глобальный счётчик сканов: scans_manual или scans_agent."""
    key = "scans_agent" if is_agent else "scans_manual"
    conn = _connect(MAIN_DB)
    try:
        conn.execute(
            "INSERT INTO metrics (key, value) VALUES (?, 1) "
            "ON CONFLICT(key) DO UPDATE SET value = value + 1",
            (key,))
        conn.commit()
    finally:
        conn.close()


def get_scan_counts():
    conn = _connect(MAIN_DB)
    try:
        rows = dict(conn.execute(
            "SELECT key, value FROM metrics WHERE key IN ('scans_manual', 'scans_agent')"))
    finally:
        conn.close()
    return rows.get("scans_manual", 0), rows.get("scans_agent", 0)


def _bump_counters(conn, table, url, agent_id, is_potential=False):
    if is_potential:
        row = conn.execute(
            f"SELECT requests_total, requests_24h, seen_agents FROM {table} WHERE url=?",
            (url,)
        ).fetchone()
    else:
        row = conn.execute(
            f"SELECT requests_total, requests_24h FROM {table} WHERE url=?",
            (url,)
        ).fetchone()
    if not row:
        return

    if is_potential:
        try:
            seen = json.loads(row["seen_agents"] or "[]")
        except Exception:
            seen = []
        if agent_id and agent_id not in seen:
            seen.append(agent_id)
            conn.execute(
                f"UPDATE {table} SET requests_total=requests_total+1, requests_24h=requests_24h+1, "
                f"last_requested=?, seen_agents=? WHERE url=?",
                (_now_iso(), json.dumps(seen), url)
            )
            return

    if agent_id:
        conn.execute(
            f"UPDATE {table} SET requests_total=requests_total+1, requests_24h=requests_24h+1, "
            f"last_requested=? WHERE url=?",
            (_now_iso(), url)
        )
    else:
        conn.execute(
            f"UPDATE {table} SET last_requested=? WHERE url=?",
            (_now_iso(), url)
        )


def _last_scan_dt(row_value: str):
    """Разбирает ISO-время последнего скана с учётом отсутствующего tz."""
    if not row_value:
        return None
    try:
        dt = datetime.fromisoformat(row_value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def is_fresh(url: str) -> bool:
    """Проверяет, сканировался ли сайт менее 24 часов назад."""
    for db_path, table in ((MAIN_DB, "sites_main"), (POTENTIAL_DB, "sites_potential")):
        conn = _connect(db_path)
        row = conn.execute(f"SELECT last_scanned FROM {table} WHERE url=?", (url,)).fetchone()
        conn.close()
        if row:
            dt = _last_scan_dt(row["last_scanned"])
            if dt:
                age_h = (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0
                if age_h < CACHE_TTL_HOURS:
                    return True
    return False


def last_scan_age_sec(url: str):
    """Секунды с последнего скана или None, если сайт ещё не сканировался."""
    newest = None
    for db_path, table in ((MAIN_DB, "sites_main"), (POTENTIAL_DB, "sites_potential")):
        conn = _connect(db_path)
        row = conn.execute(f"SELECT last_scanned FROM {table} WHERE url=?", (url,)).fetchone()
        conn.close()
        if row:
            dt = _last_scan_dt(row["last_scanned"])
            if dt and (newest is None or dt > newest):
                newest = dt
    if newest is None:
        return None
    return (datetime.now(timezone.utc) - newest).total_seconds()


def touch_site(url, agent_id="anonymous"):
    c_main = get_main_conn()
    row = c_main.execute("SELECT * FROM sites_main WHERE url=?", (url,)).fetchone()
    if row:
        _bump_counters(c_main, "sites_main", url, agent_id, is_potential=False)
        c_main.commit()
        site = dict(row)
        try:
            site["compat_details"] = json.loads(site["compat_details"]) if site["compat_details"] else {}
        except Exception:
            site["compat_details"] = {}
        hist = c_main.execute(
            "SELECT task,outcome,barrier,latency_ms,timestamp FROM interactions_main WHERE url=? ORDER BY id DESC",
            (url,)
        ).fetchall()
        c_main.close()
        return site, [tuple(h) for h in hist], True

    c_pot = get_potential_conn()
    row = c_pot.execute("SELECT * FROM sites_potential WHERE url=?", (url,)).fetchone()
    if row:
        _bump_counters(c_pot, "sites_potential", url, agent_id, is_potential=True)
        c_pot.commit()
        site = dict(row)
        try:
            site["compat_details"] = json.loads(site["compat_details"]) if site["compat_details"] else {}
        except Exception:
            site["compat_details"] = {}
        hist = c_pot.execute(
            "SELECT task,outcome,barrier,latency_ms,timestamp FROM interactions_potential WHERE url=? ORDER BY id DESC",
            (url,)
        ).fetchall()
        c_pot.close()
        c_main.close()
        return site, [tuple(h) for h in hist], False

    c_pot.close()
    c_main.close()
    return None, [], False


def upsert_site(url, title, compat_score, compat_total, details, agent_id="anonymous"):
    """compat_total передаётся из сканера: для сайтов с неприменимыми чеками он меньше 17."""
    details_json = json.dumps(details, ensure_ascii=False) if isinstance(details, dict) else details
    now = _now_iso()

    c_main = get_main_conn()
    row = c_main.execute("SELECT url FROM sites_main WHERE url=?", (url,)).fetchone()
    if row:
        c_main.execute(
            "UPDATE sites_main SET title=?, compat_score=?, compat_total=?, compat_details=?, last_scanned=?, "
            "requests_total=requests_total+1, requests_24h=requests_24h+1, last_requested=? WHERE url=?",
            (title, compat_score, compat_total, details_json, now, now, url)
        )
        c_main.commit()
        c_main.close()
        return "main"

    # Пока основная база не заполнена — кандидатов нет, все новые сайты идут сразу в неё
    main_count = c_main.execute("SELECT COUNT(*) FROM sites_main").fetchone()[0]
    if main_count < MAIN_LIMIT:
        c_main.execute(
            "INSERT OR REPLACE INTO sites_main (url,title,compat_score,compat_total,compat_details,trust_score,"
            "last_scanned,requests_total,requests_24h,requests_prev,last_requested) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (url, title, compat_score, compat_total, details_json,
             min(10.0, float(compat_score or 0)), now, 1, 1, 0, now)
        )
        c_main.commit()
        c_main.close()
        return "main"

    # Основная база заполнена — новый сайт становится кандидатом на замещение
    c_pot = get_potential_conn()
    row = c_pot.execute("SELECT url, seen_agents FROM sites_potential WHERE url=?", (url,)).fetchone()
    if row:
        try:
            seen = json.loads(row["seen_agents"] or "[]")
        except Exception:
            seen = []
        if agent_id and agent_id not in seen:
            seen.append(agent_id)
        c_pot.execute(
            "UPDATE sites_potential SET title=?, compat_score=?, compat_total=?, compat_details=?, last_scanned=?, "
            "requests_total=requests_total+1, requests_24h=requests_24h+1, last_requested=?, seen_agents=? WHERE url=?",
            (title, compat_score, compat_total, details_json, now, now, json.dumps(seen), url)
        )
    else:
        c_pot.execute(
            "INSERT INTO sites_potential (url, title, compat_score, compat_total, compat_details, last_scanned, "
            "requests_total, requests_24h, first_seen, last_requested, seen_agents) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (url, title, compat_score, compat_total, details_json, now, 1, 1, now, now,
             json.dumps([agent_id] if agent_id else []))
        )
    c_pot.commit()
    c_pot.close()
    c_main.close()
    return "potential"


def record_interaction(url, task, outcome, barrier, agent_id, latency_ms):
    now = _now_iso()
    c_main = get_main_conn()
    in_main = c_main.execute("SELECT 1 FROM sites_main WHERE url=?", (url,)).fetchone()
    if in_main:
        c_main.execute(
            "INSERT INTO interactions_main (url,task,outcome,barrier,agent_id,latency_ms,timestamp) VALUES (?,?,?,?,?,?,?)",
            (url, task, outcome, barrier, agent_id, latency_ms, now)
        )
        a = c_main.execute("SELECT interactions_count FROM agents_main WHERE id=?", (agent_id,)).fetchone()
        if a:
            c_main.execute(
                "UPDATE agents_main SET last_seen=?, interactions_count=interactions_count+1 WHERE id=?",
                (now, agent_id)
            )
        else:
            c_main.execute(
                "INSERT INTO agents_main (id,last_seen,interactions_count) VALUES (?,?,1)",
                (agent_id, now)
            )
        c_main.commit()
        c_main.close()
        return

    c_pot = get_potential_conn()
    c_pot.execute(
        "INSERT INTO interactions_potential (url,task,outcome,barrier,agent_id,latency_ms,timestamp) VALUES (?,?,?,?,?,?,?)",
        (url, task, outcome, barrier, agent_id, latency_ms, now)
    )
    a = c_pot.execute("SELECT interactions_count FROM agents_potential WHERE id=?", (agent_id,)).fetchone()
    if a:
        c_pot.execute(
            "UPDATE agents_potential SET last_seen=?, interactions_count=interactions_count+1 WHERE id=?",
            (now, agent_id)
        )
    else:
        c_pot.execute(
            "INSERT INTO agents_potential (id,last_seen,interactions_count) VALUES (?,?,1)",
            (agent_id, now)
        )
    c_pot.commit()
    c_pot.close()
    c_main.close()


def get_site_with_history(url):
    c_main = get_main_conn()
    row = c_main.execute("SELECT * FROM sites_main WHERE url=?", (url,)).fetchone()
    if row:
        site = dict(row)
        try:
            site["compat_details"] = json.loads(site["compat_details"]) if site["compat_details"] else {}
        except Exception:
            site["compat_details"] = {}
        hist = c_main.execute(
            "SELECT task,outcome,barrier,latency_ms,timestamp FROM interactions_main WHERE url=? ORDER BY id DESC",
            (url,)
        ).fetchall()
        c_main.close()
        return site, [tuple(h) for h in hist]

    c_pot = get_potential_conn()
    row = c_pot.execute("SELECT * FROM sites_potential WHERE url=?", (url,)).fetchone()
    c_main.close()
    if row:
        site = dict(row)
        try:
            site["compat_details"] = json.loads(site["compat_details"]) if site["compat_details"] else {}
        except Exception:
            site["compat_details"] = {}
        hist = c_pot.execute(
            "SELECT task,outcome,barrier,latency_ms,timestamp FROM interactions_potential WHERE url=? ORDER BY id DESC",
            (url,)
        ).fetchall()
        c_pot.close()
        return site, [tuple(h) for h in hist]
    c_pot.close()
    return None, []


def list_top_sites(limit=50):
    c_main = get_main_conn()
    rows = c_main.execute(
        "SELECT url,title,compat_score,compat_total,compat_details,trust_score,last_scanned,"
        "requests_total,requests_24h,requests_prev "
        "FROM sites_main ORDER BY compat_score DESC, requests_prev DESC LIMIT ?",
        (limit,)
    ).fetchall()
    c_main.close()
    result = []
    for r in rows:
        d = dict(r)
        try:
            d["compat_details"] = json.loads(d["compat_details"]) if d["compat_details"] else {}
        except Exception:
            d["compat_details"] = {}
        d["compat_total"] = d.get("compat_total") or COMPAT_TOTAL
        result.append(d)
    return result


def get_stats():
    c_main = get_main_conn()
    c_pot = get_potential_conn()
    try:
        sites_main = c_main.execute("SELECT COUNT(*) FROM sites_main").fetchone()[0]
        sites_pot = c_pot.execute("SELECT COUNT(*) FROM sites_potential").fetchone()[0]
        inter = c_main.execute("SELECT COUNT(*) FROM interactions_main").fetchone()[0] + \
                c_pot.execute("SELECT COUNT(*) FROM interactions_potential").fetchone()[0]
        agents = c_main.execute("SELECT COUNT(*) FROM agents_main").fetchone()[0] + \
                 c_pot.execute("SELECT COUNT(*) FROM agents_potential").fetchone()[0]
    finally:
        c_main.close()
        c_pot.close()
    sm, sa = get_scan_counts()
    return {"sites": sites_main, "potential": sites_pot, "interactions": inter, "agents": agents,
            "scans": {"manual": sm, "agent": sa}}


# ---------- Ротация, промоушен, очистка ----------

def rotate_counters():
    for db_path, table in ((MAIN_DB, "sites_main"), (POTENTIAL_DB, "sites_potential")):
        conn = _connect(db_path)
        conn.execute(f"UPDATE {table} SET requests_prev=requests_24h, requests_24h=0")
        if table == "sites_potential":
            conn.execute("UPDATE sites_potential SET seen_agents='[]'")
        conn.commit()
        conn.close()


def promote_and_cleanup():
    c_pot = get_potential_conn()
    c_main = get_main_conn()
    try:
        main_count = c_main.execute("SELECT COUNT(*) FROM sites_main").fetchone()[0]

        # Промоушен имеет смысл только когда основная база заполнена:
        # кандидаты тогда замещают самых неактуальных её жителей.
        if main_count >= MAIN_LIMIT:
            candidates = c_pot.execute(
                "SELECT * FROM sites_potential WHERE requests_prev > 0 "
                "ORDER BY requests_prev DESC, requests_total DESC"
            ).fetchall()

            for cand in candidates:
                if PROMOTE_MIN_SPREAD_SEC > 0:
                    try:
                        fs = datetime.fromisoformat(cand["first_seen"])
                        lr = datetime.fromisoformat(cand["last_requested"])
                        if (lr - fs).total_seconds() < PROMOTE_MIN_SPREAD_SEC:
                            continue
                    except Exception:
                        pass

                main_count = c_main.execute("SELECT COUNT(*) FROM sites_main").fetchone()[0]
                if main_count < MAIN_LIMIT:
                    # освободилось место — кандидат просто занимает его
                    c_main.execute(
                        "INSERT OR REPLACE INTO sites_main (url,title,compat_score,compat_total,compat_details,"
                        "trust_score,last_scanned,requests_total,requests_24h,requests_prev,last_requested) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (cand["url"], cand["title"], cand["compat_score"], cand["compat_total"],
                         cand["compat_details"], min(10.0, float(cand["compat_score"] or 0)),
                         cand["last_scanned"], cand["requests_total"], cand["requests_24h"],
                         cand["requests_prev"], cand["last_requested"])
                    )
                    c_main.commit()
                    c_pot.execute("DELETE FROM sites_potential WHERE url=?", (cand["url"],))
                    c_pot.commit()
                    continue

                # база полна: заменяем самого неактуального, если кандидат горячее
                worst = c_main.execute(
                    "SELECT url,requests_prev,requests_total FROM sites_main "
                    "ORDER BY requests_prev ASC, requests_total ASC LIMIT 1"
                ).fetchone()
                if worst and (
                    cand["requests_prev"] > worst["requests_prev"]
                    or (cand["requests_prev"] == worst["requests_prev"]
                        and cand["requests_total"] > worst["requests_total"])
                ):
                    c_main.execute("DELETE FROM sites_main WHERE url=?", (worst["url"],))
                    c_main.execute(
                        "INSERT INTO sites_main (url,title,compat_score,compat_total,compat_details,"
                        "trust_score,last_scanned,requests_total,requests_24h,requests_prev,last_requested) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (cand["url"], cand["title"], cand["compat_score"], cand["compat_total"],
                         cand["compat_details"], min(10.0, float(cand["compat_score"] or 0)),
                         cand["last_scanned"], cand["requests_total"], cand["requests_24h"],
                         cand["requests_prev"], cand["last_requested"])
                    )
                    c_main.commit()
                    c_pot.execute("DELETE FROM sites_potential WHERE url=?", (cand["url"],))
                    c_pot.commit()

        # Очистка: безжалостно только к мёртвым — без запросов за сутки и старше STALE_DAYS.
        stale_before = (datetime.now(timezone.utc) - timedelta(days=STALE_DAYS)).isoformat()
        c_pot.execute(
            "DELETE FROM sites_potential WHERE requests_prev = 0 AND COALESCE(last_scanned, '') < ?",
            (stale_before,)
        )
        c_pot.commit()
    finally:
        c_main.close()
        c_pot.close()

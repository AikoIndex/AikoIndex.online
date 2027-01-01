#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""AikoIndex auto-indexer.

Раз в час сканирует до 20 новых доменов из Majestic Million —
только когда сервер свободен (loadavg <= LOAD_LIMIT).
Позиция в списке хранится в .auto_cursor: первый час — домены 1–20,
второй — 21–40 и так далее.
"""

import os
import sys
import csv
import io
import time
import urllib.request

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)

from db import init_db, get_site_with_history, upsert_site, normalize_url, is_junk_url
from scanner import scan_site

MAJESTIC_URL = "https://downloads.majestic.com/majestic_million.csv"
LIST_CACHE = os.path.join(BASE_DIR, "majestic_top.csv")
LIST_MAX_AGE = 7 * 24 * 3600   # обновлять список раз в неделю
TOP_N = 20000                  # сколько доменов из шапки списка брать
BATCH = 20                     # доменов за один запуск (раз в час)
LOAD_LIMIT = 16.0
PAUSE = 3.0                    # пауза между сканами, сек
HTTP_TIMEOUT = 300             # таймаут скачивания списка, сек
CURSOR_FILE = os.path.join(BASE_DIR, ".auto_cursor")
LOG_FILE = os.path.join(BASE_DIR, "auto_index.log")
AGENT = "auto-indexer"


def server_idle():
    """True, если средняя загрузка сервера позволяет сканировать."""
    try:
        with open("/proc/loadavg") as f:
            la1 = float(f.read().split()[0])
        return la1 <= LOAD_LIMIT
    except Exception:
        return False


def load_top_domains():
    """Скачивает Majestic Million, если кеш устарел.

    Возвращает список доменов из шапки списка (TOP_N штук).
    """
    stale = (not os.path.exists(LIST_CACHE)
             or time.time() - os.path.getmtime(LIST_CACHE) > LIST_MAX_AGE)
    if stale:
        print(f"[{ts()}] скачиваю Majestic Million (займёт минуту-другую)...")
        req = urllib.request.Request(
            MAJESTIC_URL, headers={"User-Agent": "AikoIndex/1.0"})
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
            data = r.read()
        tmp = LIST_CACHE + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, LIST_CACHE)   # атомарно: список не побьётся при обрыве

    domains = []
    with open(LIST_CACHE, encoding="utf-8", errors="ignore") as f:
        reader = csv.reader(f)
        header = next(reader)         # строка заголовков
        try:
            domain_col = header.index("Domain")
        except ValueError:
            # на случай смены формата: ищем колонку с именем домена
            domain_col = 2
        for row in reader:
            if len(row) > domain_col and row[domain_col].strip():
                domains.append(row[domain_col].strip().lower())
            if len(domains) >= TOP_N:
                break
    return domains


def read_cursor():
    try:
        with open(CURSOR_FILE) as f:
            return int(f.read().strip())
    except Exception:
        return 0


def write_cursor(pos):
    tmp = CURSOR_FILE + ".tmp"
    with open(tmp, "w") as f:
        f.write(str(pos))
    os.replace(tmp, CURSOR_FILE)


def ts():
    return time.strftime("%H:%M")


def main():
    init_db()

    if not server_idle():
        print(f"[{ts()}] сервер занят — пропускаю запуск")
        return

    domains = load_top_domains()
    pos = read_cursor()
    print(f"[{ts()}] список: {len(domains)} доменов, курсор на {pos}")

    scanned = 0
    while scanned < BATCH and pos < len(domains):
        raw = domains[pos]
        pos += 1

        url = normalize_url("https://" + raw)
        if not url or is_junk_url(url):
            write_cursor(pos)         # мусор — просто идём дальше
            continue

        # уже в индексе — перепрыгиваем бесплатно, без скана
        if get_site_with_history(url)[0] is not None:
            write_cursor(pos)
            continue

        # сервер мог нагрузиться посреди прохода — проверяем перед каждым сканом
        if not server_idle():
            print(f"[{ts()}] loadavg вырос — стоп на середине")
            break

        try:
            result = scan_site(url)
            upsert_site(result["url"], result["title"],
                        result["compat_score"], result["details"],
                        agent_id=AGENT)
            scanned += 1
            print(f"[{ts()}] ok: {url} — {result['compat_score']}/16")
        except Exception as e:
            print(f"[{ts()}] fail: {url} — {e}")

        # курсор двигаем независимо от результата скана,
        # иначе один битый домен остановит всю очередь
        write_cursor(pos)
        time.sleep(PAUSE)

    print(f"[{ts()}] просканировано {scanned}, курсор: {pos}")


if __name__ == "__main__":
    main()

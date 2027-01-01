import httpx
import re
import json
from concurrent.futures import ThreadPoolExecutor
from bs4 import BeautifulSoup
from urllib.parse import urlparse

TOTAL_CHECKS = 17

MCP_PATHS = ["/mcp", "/api/mcp", "/.well-known/mcp"]


def _get(client, url, timeout=4, headers=None):
    try:
        return client.get(url, timeout=timeout, headers=headers)
    except Exception:
        return None


def check_mcp(client, base: str, llms_text: str = "") -> bool:
    """Есть ли у сайта MCP-сервер: пробуем JSON-RPC initialize,
    затем ищем ссылку на MCP-эндпоинт в llms.txt."""
    # 1) прямые пробы JSON-RPC initialize
    for path in MCP_PATHS:
        try:
            r = client.post(f"{base}{path}", json={
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                           "clientInfo": {"name": "AIIndexBot", "version": "1.0"}},
            }, timeout=5)
            if r.status_code in (200, 202) and "jsonrpc" in r.text:
                return True
        except Exception:
            continue
    # 2) анонс в llms.txt: считаем только ссылку на эндпоинт,
    # а не любое упоминание слова mcp в тексте
    if not llms_text:
        try:
            r = client.get(f"{base}/llms.txt", timeout=4)
            llms_text = r.text if r is not None and r.status_code == 200 else ""
        except Exception:
            llms_text = ""
    return bool(re.search(r"https?://[^\s\"']*mcp", llms_text, re.IGNORECASE))


def scan_site(url: str) -> dict:
    details = {
        "llms_txt": False,
        "robots_allows_ai": True,
        "has_schema_org": False,
        "has_json_ld": False,
        "readable_without_js": False,
        "has_sitemap": False,
        "https": False,
        "blocks_crawlers": False,
        "has_meta_description": False,
        "has_title": False,
        # None = чек неприменим (антибот/запрет в robots); результат проб неизвестен
        "ai_bots_allowed": None,
        "ssr_content": False,
        "sitemap_in_robots": False,
        "rich_json_ld": False,
        "has_canonical": False,
        "meta_noai": False,
        "single_h1": False,
        "blocked_by_antibot": False,
        "has_mcp": False,
    }
    parsed = urlparse(url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; AIIndexBot/1.0; +http://localhost)",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

    try:
        with httpx.Client(timeout=6, follow_redirects=True, headers=headers) as client:
            # параллельно: llms.txt, robots.txt, sitemap.xml
            with ThreadPoolExecutor(max_workers=3) as ex:
                f_llms = ex.submit(_get, client, f"{base}/llms.txt", 4)
                f_robots = ex.submit(_get, client, f"{base}/robots.txt", 4)
                f_sitemap = ex.submit(_get, client, f"{base}/sitemap.xml", 4)
                r_llms = f_llms.result()
                r_robots = f_robots.result()
                r_sitemap = f_sitemap.result()

            llms_text = ""
            if r_llms is not None:
                details["llms_txt"] = r_llms.status_code == 200 and len(r_llms.text) > 10
                if details["llms_txt"]:
                    llms_text = r_llms.text

            robots_txt = ""
            if r_robots is not None and r_robots.status_code == 200:
                robots_txt = r_robots.text.lower()
                details["robots_allows_ai"] = not (
                    "user-agent: gptbot" in robots_txt and "disallow: /" in robots_txt
                ) and not (
                    "user-agent: ccbot" in robots_txt and "disallow: /" in robots_txt
                )
                details["blocks_crawlers"] = bool(
                    re.search(r"user-agent:\s*\*\s*.*?disallow:\s*/\s*($|\n)", robots_txt, re.DOTALL)
                )
                details["sitemap_in_robots"] = "sitemap:" in robots_txt

            if r_sitemap is not None:
                details["has_sitemap"] = r_sitemap.status_code == 200

            # главная
            r = _get(client, url, 6)
            if r is None:
                return {"url": url, "title": url, "compat_score": 0,
                        "compat_total": TOTAL_CHECKS, "details": details,
                        "error": "main request failed"}

            # любая HTTP-ошибка (404, 403, 429, 5xx и т.д.) — не сайт, пропускаем
            if r.status_code >= 400:
                if r.status_code in (403, 429, 503):
                    details["blocked_by_antibot"] = True
                return {"url": url, "title": url, "compat_score": 0,
                        "compat_total": TOTAL_CHECKS, "details": details,
                        "error": f"http_{r.status_code}"}

            details["https"] = parsed.scheme == "https"
            html = r.text
            soup = BeautifulSoup(html, "html.parser")

            # страховка: код 200, но это страница-заглушка с ошибкой в заголовке
            title_raw = soup.title.string.strip() if soup.title and soup.title.string else ""
            if re.match(r"Error 4\d\d|Error 5\d\d", title_raw):
                return {"url": url, "title": url, "compat_score": 0,
                        "compat_total": TOTAL_CHECKS, "details": details,
                        "error": "error_page_title"}

            json_ld_tags = soup.find_all("script", type="application/ld+json")
            details["has_json_ld"] = len(json_ld_tags) > 0
            details["has_schema_org"] = "schema.org" in html.lower()

            rich = False
            for tag in json_ld_tags:
                try:
                    data = json.loads(tag.string or "{}")
                    raw = json.dumps(data)
                    if any(t in raw for t in ("Product", "Article", "FAQPage", "HowTo", "Organization")):
                        rich = True
                        break
                except Exception:
                    continue
            details["rich_json_ld"] = rich

            text = soup.get_text(" ", strip=True)
            details["readable_without_js"] = len(text) > 300

            body_text = soup.body.get_text(" ", strip=True) if soup.body else ""
            details["ssr_content"] = len(body_text) > 200

            title = title_raw
            details["has_title"] = len(title) > 5 and title != url

            meta_desc = soup.find("meta", attrs={"name": "description"})
            details["has_meta_description"] = bool(
                meta_desc and meta_desc.get("content") and len(meta_desc.get("content").strip()) > 20
            )

            canonical = soup.find("link", attrs={"rel": "canonical"})
            details["has_canonical"] = bool(canonical and canonical.get("href"))

            meta_robots = soup.find("meta", attrs={"name": "robots"})
            content = (meta_robots.get("content") or "").lower() if meta_robots else ""
            details["meta_noai"] = ("noai" in content) or ("noimageai" in content)

            h1s = soup.find_all("h1")
            details["single_h1"] = len(h1s) == 1

            # MCP-чек
            try:
                details["has_mcp"] = check_mcp(client, base, llms_text)
            except Exception:
                details["has_mcp"] = False

            if not title:
                title = url

            # пробы ботов — только если обход не запрещён и нет антибота.
            # Иначе чек неприменим: ai_bots_allowed остаётся None (N/A)
            if details["robots_allows_ai"] and not details["blocks_crawlers"] and not details["blocked_by_antibot"]:
                ai_bots = ["GPTBot", "ClaudeBot"]
                allowed_count = 0
                with ThreadPoolExecutor(max_workers=2) as ex:
                    futures = [
                        ex.submit(_get, client, url, 5, {"User-Agent": f"{bot}/1.0 (+http://localhost)"})
                        for bot in ai_bots
                    ]
                    for f in futures:
                        rb = f.result()
                        if rb is not None and rb.status_code == 200:
                            allowed_count += 1
                details["ai_bots_allowed"] = allowed_count >= 1

    except Exception as e:
        return {"url": url, "title": url, "compat_score": 0,
                "compat_total": TOTAL_CHECKS, "details": details, "error": str(e)}

    # Каждый чек стоит ровно 1 балл. meta_noai — инвертированный: балл за
    # отсутствие запрета. ai_bots_allowed учитывается отдельно: None (N/A)
    # не даёт балла и исключается из знаменателя.
    positive_keys = [
        "llms_txt", "robots_allows_ai", "has_schema_org", "has_json_ld",
        "readable_without_js", "has_sitemap", "https", "has_meta_description",
        "has_title", "ssr_content", "sitemap_in_robots",
        "rich_json_ld", "has_canonical", "single_h1", "has_mcp",
    ]
    available = sum(1 for k in positive_keys if details.get(k))
    if not details.get("meta_noai", False):
        available += 1

    total = TOTAL_CHECKS
    bots = details.get("ai_bots_allowed")
    if bots is None:
        total -= 1          # чек неприменим — исключаем из зачёта
    elif bots:
        available += 1

    return {"url": url, "title": title,
            "compat_score": available,
            "compat_total": total,
            "details": details}

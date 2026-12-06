#!/usr/bin/env python3
"""Hourly collector for Vincent Niger's intel briefs.

Reads sources.yaml, fetches every source, records new items in data/, and writes feed/.
Each source is fetched inside its own try/except: one failing site never stops the run.
"""
from __future__ import annotations

import hashlib
import json
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse, urlsplit, urlunsplit, parse_qsl, urlencode

import feedparser
import httpx
import trafilatura
import yaml
from bs4 import BeautifulSoup
from dateutil import parser as dtparser

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
FEED = ROOT / "feed"
ITEMS_DIR = FEED / "items"
SEEN_FILE = DATA / "seen.json"
STATUS_FILE = FEED / "status.json"
FEED_WINDOW_HOURS = 72
TEXT_MAX = 25_000
EXCERPT = 600
UA = "intel-collector/1.0 (+https://github.com/Tamateatea/intel-collector; personal research feed)"
TIMEOUT = 60.0
MAX_AGE_DAYS = 14
TRACKING = {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "fbclid", "gclid", "mc_cid", "mc_eid", "ref"}

NOW = datetime.now(timezone.utc)


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}", flush=True)


def clean_url(url: str) -> str:
    try:
        parts = urlsplit(url.strip())
        q = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k.lower() not in TRACKING]
        return urlunsplit((parts.scheme, parts.netloc.lower(), parts.path.rstrip("/") or "/", urlencode(q), ""))
    except Exception:
        return url.strip()


def item_id(url: str) -> str:
    return hashlib.sha1(clean_url(url).encode()).hexdigest()[:12]


def parse_date(value) -> str | None:
    if not value:
        return None
    try:
        if isinstance(value, time.struct_time):
            return datetime(*value[:6], tzinfo=timezone.utc).date().isoformat()
        if isinstance(value, (int, float)):
            v = float(value)
            if v > 1e11:  # milliseconds
                v /= 1000
            return datetime.fromtimestamp(v, tz=timezone.utc).date().isoformat()
        d = dtparser.parse(str(value))
        return d.date().isoformat()
    except Exception:
        return None


# ---------------------------------------------------------------- fetching

def http_get(client: httpx.Client, url: str) -> httpx.Response:
    for attempt in range(3):
        r = client.get(url, follow_redirects=True, timeout=TIMEOUT)
        if r.status_code in (429, 503) and attempt < 2:
            time.sleep(8 * (attempt + 1))
            continue
        r.raise_for_status()
        return r
    r.raise_for_status()
    return r


def fetch_browser(url: str, wait_ms: int = 4000) -> str:
    """Render a JavaScript page with Chromium and return its HTML."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(user_agent=UA)
        page.goto(url, wait_until="domcontentloaded", timeout=60_000)
        page.wait_for_timeout(wait_ms)
        for _ in range(3):
            page.mouse.wheel(0, 2000)
            page.wait_for_timeout(800)
        html = page.content()
        browser.close()
        return html


def fill_dates(url: str) -> str:
    frm = (NOW - timedelta(days=3)).date().isoformat()
    to = NOW.date().isoformat()
    return url.replace("{FROM}", frm).replace("{TO}", to)


# ---------------------------------------------------------------- extractors
# Each returns a list of dicts: {url, title, published (ISO date or None), summary}

def extract_rss(content: bytes) -> list[dict]:
    fp = feedparser.parse(content)
    out = []
    for e in fp.entries:
        url = e.get("link") or (e.get("links") or [{}])[0].get("href")
        if not url:
            continue
        pub = e.get("published_parsed") or e.get("updated_parsed")
        raw = ""
        if e.get("content"):
            raw = e["content"][0].get("value", "") or ""
        raw = raw or e.get("summary", "") or ""
        full = BeautifulSoup(raw, "lxml").get_text(" ", strip=True)
        out.append({"url": url, "title": (e.get("title") or "").strip(), "published": parse_date(pub), "summary": full[:600], "content": full})
    return out


def extract_json(data, src: dict) -> list[dict]:
    """Generic JSON extractor driven by keys in the source config."""
    items = data
    for key in src.get("json_path", []):
        items = items.get(key, []) if isinstance(items, dict) else items
    out = []
    for it in items if isinstance(items, list) else []:
        if not isinstance(it, dict):
            continue
        url = it.get(src.get("json_url", "url"), "")
        if src.get("json_url_template"):
            url = src["json_url_template"].format(**{k: it.get(k, "") for k in re.findall(r"{(\w+)}", src["json_url_template"])})
        title = str(it.get(src.get("json_title", "title"), "")).strip()
        pub = it.get(src.get("json_date", "published"))
        extra = {k: it.get(k) for k in src.get("json_keep", []) if k in it}
        if not url or not title:
            continue
        out.append({"url": url, "title": title, "published": parse_date(pub), "summary": json.dumps(extra, ensure_ascii=False) if extra else ""})
    return out


def extract_html_links(html: str, base_url: str, src: dict) -> list[dict]:
    """List candidate article links on a listing page."""
    soup = BeautifulSoup(html, "lxml")
    for tag in soup(["script", "style", "nav", "footer", "header", "noscript"]):
        tag.decompose()
    container = soup.select_one(src["selector"]) if src.get("selector") else None
    scope = container or soup.body or soup
    base_host = urlparse(base_url).netloc.lower().replace("www.", "")
    same_site = src.get("same_site", True)
    seen, out = set(), []
    for a in scope.find_all("a", href=True):
        href = urljoin(base_url, a["href"].strip())
        if not href.startswith("http"):
            continue
        host = urlparse(href).netloc.lower().replace("www.", "")
        if same_site and host != base_host:
            continue
        if href.rstrip("/") == base_url.rstrip("/"):
            continue
        text = a.get_text(" ", strip=True)
        if len(text) < src.get("min_title", 25):
            continue
        if any(x in href.lower() for x in ("#", "mailto:", "javascript:", "/tag/", "/tags/", "/category/", "/author/", "/page/", "?page=")):
            continue
        key = clean_url(href)
        if key in seen:
            continue
        seen.add(key)
        out.append({"url": href, "title": text[:200], "published": None, "summary": ""})
    return out


# ---------------------------------------------------------------- full text

def fetch_text(client: httpx.Client, url: str, use_browser: bool) -> tuple[str, str | None, str | None]:
    """Return (text, date, title) of an article page."""
    html = None
    try:
        r = http_get(client, url)
        ctype = r.headers.get("content-type", "")
        if "pdf" in ctype or url.lower().endswith(".pdf"):
            return pdf_text(r.content), None, None
        html = r.text
    except Exception as e:  # noqa: BLE001
        if use_browser:
            try:
                html = fetch_browser(url, 2500)
            except Exception as e2:  # noqa: BLE001
                return f"[could not fetch: {e2.__class__.__name__}]", None, None
        else:
            return f"[could not fetch: {e.__class__.__name__}: {str(e)[:120]}]", None, None
    if not html:
        return "[empty page]", None, None
    meta = trafilatura.extract_metadata(html, default_url=url)
    text = trafilatura.extract(html, include_links=False, include_comments=False, favor_recall=True, url=url) or ""
    if len(text) < 200 and use_browser:
        try:
            html = fetch_browser(url, 2500)
            text = trafilatura.extract(html, include_links=False, include_comments=False, favor_recall=True, url=url) or text
        except Exception:  # noqa: BLE001
            pass
    date = parse_date(getattr(meta, "date", None)) if meta else None
    title = getattr(meta, "title", None) if meta else None
    return text[:TEXT_MAX], date, title


def pdf_text(content: bytes) -> str:
    try:
        from io import BytesIO
        from pypdf import PdfReader  # optional

        reader = PdfReader(BytesIO(content))
        return "\n".join((p.extract_text() or "") for p in reader.pages[:40])[:TEXT_MAX]
    except Exception as e:  # noqa: BLE001
        return f"[pdf, {len(content)} bytes, text not extracted: {e.__class__.__name__}]"


# ---------------------------------------------------------------- main

def load_seen() -> dict:
    if SEEN_FILE.exists():
        return json.loads(SEEN_FILE.read_text())
    return {"sources": {}, "items": {}}


def main() -> int:
    DATA.mkdir(exist_ok=True)
    (DATA / "items").mkdir(exist_ok=True)
    FEED.mkdir(exist_ok=True)
    ITEMS_DIR.mkdir(exist_ok=True)
    sources = yaml.safe_load((ROOT / "sources.yaml").read_text())["sources"]
    seen = load_seen()
    status = {"run_started": NOW.isoformat(), "sources": {}}
    new_items: list[dict] = []
    client = httpx.Client(headers={"User-Agent": UA, "Accept": "*/*"}, http2=False)

    for src in sources:
        name = src["name"]
        if not src.get("enabled", True):
            status["sources"][name] = {"ok": None, "note": "disabled"}
            continue
        url = fill_dates(src["url"])
        kind = src.get("kind", "html")
        t0 = time.time()
        try:
            if kind == "rss":
                found = extract_rss(http_get(client, url).content)
            elif kind == "json":
                found = extract_json(http_get(client, url).json(), src)
            else:
                found = []
                if not src.get("browser"):
                    html = http_get(client, url).text
                    found = extract_html_links(html, url, src)
                if len(found) < 3:
                    # the list is probably built with JavaScript: render the page with Chromium
                    html = fetch_browser(url)
                    found = extract_html_links(html, url, src)
            baseline = name not in seen["sources"]
            if baseline and len(found) < 3:
                status["sources"][name] = {"ok": True, "found": len(found), "new": 0, "note": "too few links, baseline postponed", "seconds": round(time.time() - t0, 1)}
                log(f"{name}: only {len(found)} links, baseline postponed")
                continue
            src_seen = seen["sources"].setdefault(name, {"first_seen": NOW.isoformat(), "urls": []})
            known = set(src_seen["urls"])
            fresh = [f for f in found if clean_url(f["url"]) not in known]
            if src.get("keep"):
                # optional title/url/content filter for high-volume feeds (job boards)
                rx = re.compile(src["keep"], re.I)
                fresh = [f for f in fresh if rx.search(" ".join(str(f.get(k) or "") for k in ("title", "url", "content")))]
            for f in found:
                k = clean_url(f["url"])
                if k not in known:
                    src_seen["urls"].append(k)
            src_seen["urls"] = src_seen["urls"][-3000:]
            src_seen["last_ok"] = NOW.isoformat()
            if baseline:
                status["sources"][name] = {"ok": True, "found": len(found), "new": 0, "note": "baseline run, nothing reported", "seconds": round(time.time() - t0, 1)}
                log(f"{name}: baseline, {len(found)} links recorded")
                continue
            emitted = 0
            for f in fresh[: src.get("max_new", 25)]:
                iid = item_id(f["url"])
                if iid in seen["items"]:
                    continue
                if len(f.get("content") or "") >= 1500:
                    text, date, title = f["content"][:TEXT_MAX], None, None
                else:
                    time.sleep(1.5)
                    text, date, title = fetch_text(client, f["url"], bool(src.get("browser")))
                pub = f.get("published") or date
                if pub and pub < (NOW - timedelta(days=MAX_AGE_DAYS)).date().isoformat():
                    seen["items"][iid] = {"source": name, "first_seen": NOW.isoformat(), "url": clean_url(f["url"]), "skipped": "too old"}
                    continue
                item = {
                    "id": iid,
                    "source": name,
                    "layer": src.get("layer", ""),
                    "url": clean_url(f["url"]),
                    "title": (f["title"] or title or "").strip()[:200],
                    "published": pub,
                    "first_seen": NOW.isoformat(),
                    "summary": f.get("summary", "")[:600],
                    "text": text,
                }
                seen["items"][iid] = {"source": name, "first_seen": NOW.isoformat(), "url": item["url"]}
                new_items.append(item)
                emitted += 1
            status["sources"][name] = {"ok": True, "found": len(found), "new": emitted, "seconds": round(time.time() - t0, 1)}
            log(f"{name}: {len(found)} found, {emitted} new")
        except Exception as e:  # noqa: BLE001
            status["sources"][name] = {"ok": False, "error": f"{e.__class__.__name__}: {str(e)[:200]}", "seconds": round(time.time() - t0, 1)}
            log(f"{name}: FAILED {e.__class__.__name__}: {str(e)[:120]}")

    # trim the global items index to 90 days
    cutoff = (NOW - timedelta(days=90)).isoformat()
    seen["items"] = {k: v for k, v in seen["items"].items() if v["first_seen"] >= cutoff}
    SEEN_FILE.write_text(json.dumps(seen, ensure_ascii=False))

    if new_items:
        day_file = DATA / "items" / f"{NOW.date().isoformat()}.jsonl"
        with day_file.open("a", encoding="utf-8") as fh:
            for it in new_items:
                fh.write(json.dumps(it, ensure_ascii=False) + "\n")

    write_feed(seen)
    status["run_finished"] = datetime.now(timezone.utc).isoformat()
    status["new_items"] = len(new_items)
    status["failed_sources"] = [n for n, s in status["sources"].items() if s.get("ok") is False]
    STATUS_FILE.write_text(json.dumps(status, ensure_ascii=False, indent=1))
    log(f"done: {len(new_items)} new items, {len(status['failed_sources'])} sources failed")
    return 0


def write_feed(seen: dict) -> None:
    """Rebuild feed/ from the daily item files of the last FEED_WINDOW_HOURS."""
    cutoff = NOW - timedelta(hours=FEED_WINDOW_HOURS)
    items: list[dict] = []
    for day in range(0, 5):
        f = DATA / "items" / f"{(NOW - timedelta(days=day)).date().isoformat()}.jsonl"
        if f.exists():
            for line in f.read_text(encoding="utf-8").splitlines():
                try:
                    it = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                if datetime.fromisoformat(it["first_seen"]) >= cutoff:
                    items.append(it)
    items.sort(key=lambda x: x["first_seen"], reverse=True)
    # one item file per item, delete stale ones
    keep = {it["id"] for it in items}
    for old in ITEMS_DIR.glob("*.md"):
        if old.stem not in keep:
            old.unlink()
    for it in items:
        p = ITEMS_DIR / f"{it['id']}.md"
        if not p.exists():
            p.write_text(
                f"# {it['title']}\n\nSource: {it['source']} ({it['layer']})\nURL: {it['url']}\n"
                f"Published: {it['published'] or 'not shown'}\nFirst seen: {it['first_seen'][:16]} UTC\n\n{it['text']}\n",
                encoding="utf-8",
            )
    lines = [
        f"# Intel collector feed",
        f"Generated {NOW.strftime('%Y-%m-%d %H:%M')} UTC. Items first seen in the last {FEED_WINDOW_HOURS} hours, newest first: {len(items)}.",
        "Full text of each item: feed/items/<id>.md in this repository (raw URL: https://raw.githubusercontent.com/Tamateatea/intel-collector/main/feed/items/<id>.md).",
        "",
    ]
    for it in items:
        excerpt = re.sub(r"\s+", " ", (it["text"] or it["summary"] or ""))[:EXCERPT]
        lines.append(f"## {it['title']}")
        lines.append(f"- id: {it['id']} · source: {it['source']} · layer: {it['layer']} · published: {it['published'] or 'not shown'} · first seen: {it['first_seen'][:16]} UTC")
        lines.append(f"- url: {it['url']}")
        lines.append(f"- excerpt: {excerpt}")
        lines.append("")
    (FEED / "latest.md").write_text("\n".join(lines), encoding="utf-8")
    slim = [{k: v for k, v in it.items() if k != "text"} | {"text_chars": len(it.get("text") or "")} for it in items]
    (FEED / "latest.json").write_text(json.dumps(slim, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    sys.exit(main())

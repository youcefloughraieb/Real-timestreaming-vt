"""M1 - Collecte RSS/Atom fault-tolerant pour StreamWatch.

Interface utilisée par app.py :
    fetch_articles() -> list[dict]

Chaque article contient :
    title, link, summary, published, source, publisher, technology

Le script lit data/feeds.json. Si un flux échoue, il est ignoré et les
autres continuent. Si aucun article n'est collecté, il lève une erreur
pour qu'app.py puisse afficher les articles d'exemple.
"""
from __future__ import annotations

import json
import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote_plus, urljoin

import feedparser
import requests

ROOT = Path(__file__).resolve().parent.parent
FEEDS_FILE = ROOT / "data" / "feeds.json"

TECHS = ("Kafka", "Flink", "Redpanda", "RisingWave", "Iceberg", "Bytewax")
ALLOWED_TECHS = set(TECHS) | {"General"}

USER_AGENT = "StreamWatch/1.0 (RSS collector; educational project)"
TIMEOUT = 8
MAX_PER_FEED = 40

HISTORY_FILE = ROOT / "data" / "history.json"
HISTORY_DAYS = 180
HISTORY_MAX = 1500

# Pages sans flux RSS exploitable, lues par web scraping (BeautifulSoup).
SCRAPE_PAGES = [{"name": "Apache Kafka blog (web scraping)", "technology": "Kafka",
                 "url": "https://kafka.apache.org/blog/releases/"}]


def default_feeds() -> list[dict]:
    """Flux de secours si data/feeds.json est absent ou illisible."""
    queries = [
        ("Kafka", "Apache Kafka"),
        ("Flink", "Apache Flink"),
        ("Redpanda", "Redpanda streaming"),
        ("RisingWave", "RisingWave database"),
        ("Iceberg", "Apache Iceberg"),
        ("Bytewax", "Bytewax"),
        ("General", "streaming SQL engine"),
        ("General", 'streaming ingestion Iceberg OR "Delta Lake"'),
        ("General", "Kafka Redpanda benchmark"),
        ("General", "new stream processing framework Python OR Rust"),
    ]
    feeds = []
    for tech, query in queries:
        feeds.append({
            "name": f"Google News: {query}",
            "url": "https://news.google.com/rss/search?hl=en-US&gl=US&ceid=US:en&q="
                   + quote_plus(query),
            "technology": tech,
        })
    for name, repo in [("Arroyo", "ArroyoSystems/arroyo"), ("Pathway", "pathwaycom/pathway"),
                       ("Fluvio", "fluvio-community/fluvio"), ("Bytewax", "bytewax/bytewax")]:
        feeds.append({"name": f"GitHub releases: {name}",
                      "url": f"https://github.com/{repo}/releases.atom",
                      "technology": "Bytewax" if name == "Bytewax" else "General"})
    return feeds


def load_feeds() -> list[dict]:
    """Lit data/feeds.json et retourne une liste de flux valides."""
    try:
        raw = json.loads(FEEDS_FILE.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw = [{"name": k, "url": v} for k, v in raw.items()]

        feeds = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            url = str(item.get("url") or "").strip()
            if not url.startswith(("http://", "https://")):
                continue

            name = str(item.get("name") or url).strip()
            tech = str(item.get("technology") or "").strip()
            if tech not in ALLOWED_TECHS:
                tech = ""

            feeds.append({"name": name, "url": url, "technology": tech})

        if feeds:
            return feeds

        logging.warning("data/feeds.json ne contient aucun flux valide.")
    except (OSError, ValueError, TypeError) as exc:
        logging.warning("data/feeds.json illisible : %s", exc)

    return default_feeds()


def _text(value) -> str:
    if not isinstance(value, str):
        return ""
    return value.strip()


def _published(entry) -> datetime | None:
    """Convertit published/updated en datetime UTC si possible."""
    raw = entry.get("published_parsed") or entry.get("updated_parsed")
    if raw:
        try:
            return datetime(*raw[:6], tzinfo=timezone.utc)
        except (TypeError, ValueError):
            pass

    raw = entry.get("published") or entry.get("updated")
    if raw:
        try:
            dt = parsedate_to_datetime(str(raw))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except (TypeError, ValueError, OverflowError):
            pass

    return None


def _clean_title_summary(entry, url: str) -> tuple[str, str, str]:
    publisher = ""
    source = entry.get("source")
    if hasattr(source, "get"):
        publisher = str(source.get("title") or "")

    title = _text(entry.get("title"))
    summary = _text(entry.get("summary") or entry.get("description"))

    # Google News répète souvent le titre dans le résumé.
    if publisher and "news.google." in url:
        suffix = f" - {publisher}"
        if title.endswith(suffix):
            title = title[: -len(suffix)]
        summary = ""

    return title, summary, publisher


def scrape_page(page: dict) -> list[dict]:
    """Extrait les billets d'une page : liens du type /blog/AAAA/MM/JJ/titre/."""
    try:
        from bs4 import BeautifulSoup

        response = requests.get(page["url"], timeout=TIMEOUT, headers={"User-Agent": USER_AGENT})
        response.raise_for_status()
        articles = {}
        for link in BeautifulSoup(response.content, "html.parser").find_all("a", href=True):
            url = urljoin(page["url"], link["href"])
            found = re.search(r"/blog/(\d{4})/(\d{2})/(\d{2})/", url)
            title = link.get_text(" ", strip=True)
            if not found or len(title) < 8 or title.lower().startswith("read more"):
                continue
            articles[url] = {
                "title": title, "summary": "", "link": url, "source": page["name"],
                "publisher": "", "technology": page["technology"],
                "published": datetime(*map(int, found.groups()), tzinfo=timezone.utc),
            }
        return list(articles.values())[:MAX_PER_FEED]
    except Exception as exc:
        logging.warning("Page ignorée [%s] : %s", page["name"], exc)
        return []


def _key(article) -> str:
    return (article.get("link") or article.get("title") or "").strip().casefold()


def load_history() -> list[dict]:
    try:
        items = json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
        for item in items:
            if item.get("published"):
                item["published"] = datetime.fromisoformat(item["published"])
        return items
    except (OSError, ValueError, TypeError, AttributeError):
        return []


def save_history(articles: list[dict]) -> None:
    """Garde les articles des derniers mois pour que les tendances aient un passé."""
    limit = datetime.now(timezone.utc) - timedelta(days=HISTORY_DAYS)
    kept = [a for a in articles if not a.get("published") or a["published"] >= limit]
    kept.sort(key=lambda a: a.get("published") or limit, reverse=True)
    rows = [{**a, "published": a["published"].isoformat() if a.get("published") else None}
            for a in kept[:HISTORY_MAX]]
    try:
        HISTORY_FILE.parent.mkdir(exist_ok=True)
        temp = HISTORY_FILE.with_suffix(".tmp")
        temp.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
        temp.replace(HISTORY_FILE)
    except OSError as exc:
        logging.warning("Historique non enregistré : %s", exc)


def fetch_feed(feed: dict) -> list[dict]:
    """Collecte un flux. En cas d'erreur, retourne une liste vide."""
    name = feed["name"]
    url = feed["url"]
    technology = feed.get("technology") or ""

    try:
        response = requests.get(
            url,
            timeout=TIMEOUT,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml, */*",
            },
        )
        response.raise_for_status()

        parsed = feedparser.parse(response.content)
        if parsed.bozo and not parsed.entries:
            raise ValueError("flux RSS/Atom illisible")

        entries = sorted(
            parsed.entries,
            key=lambda e: tuple(e.get("published_parsed") or e.get("updated_parsed") or ()),
            reverse=True,
        )

        articles = []
        for entry in entries:
            title, summary, publisher = _clean_title_summary(entry, url)
            if not title:
                continue

            published = _published(entry)
            if published and published.year < 2000:  # pages de doc datées "an 1"
                continue
            if url.endswith("releases.atom"):
                if re.search(r"rc\.?\d|alpha|beta|nightly", title, re.IGNORECASE):
                    continue  # versions candidates : pas encore publiées
                title = f"{technology} {title}".strip() if technology not in ("", "General") else title

            articles.append({
                "title": title,
                "summary": summary,
                "link": _text(entry.get("link")),
                "source": name,
                "publisher": publisher,
                "technology": technology,
                "published": published,
            })

        return articles[:MAX_PER_FEED]

    except Exception as exc:
        logging.warning("Flux ignoré [%s] %s : %s", name, url, exc)
        return []


def collect_articles():
    """Return articles and a collection status, including when only history is available."""
    if os.environ.get("STREAMWATCH_OFFLINE"):
        raise RuntimeError("STREAMWATCH_OFFLINE=1 : collecte RSS désactivée")
    feeds = load_feeds()
    jobs = [(fetch_feed, feed) for feed in feeds] + [(scrape_page, page) for page in SCRAPE_PAGES]
    items, received, empty = [], 0, []
    with ThreadPoolExecutor(max_workers=max(1, min(8, len(jobs)))) as pool:
        futures = {pool.submit(fn, item): item["name"] for fn, item in jobs}
        for future in as_completed(futures):
            try:
                result = future.result()
            except Exception as exc:
                logging.warning("Erreur de collecte inattendue : %s", exc)
                result = []
            if result:
                received += 1
                items.extend(result)
            else:
                empty.append(futures[future])

    status = {"sources_with_items": received, "sources_checked": len(jobs),
              "empty_sources": sorted(empty), "history_only": not bool(items),
              "fetched_at": datetime.now(timezone.utc).isoformat() if items else None}
    seen, unique = set(), []
    for article in items + load_history():
        key = _key(article)
        if key and key in seen:
            continue
        if key:
            seen.add(key)
        unique.append(article)
    if items:
        save_history(unique)
    return unique, status


def fetch_articles() -> list[dict]:
    """Compatibility entry point for scheduled reports and scripts."""
    articles, _ = collect_articles()
    if not articles:
        raise RuntimeError("Aucun article RSS collecté")
    return articles

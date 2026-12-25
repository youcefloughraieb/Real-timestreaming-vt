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
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote_plus

import feedparser
import requests

ROOT = Path(__file__).resolve().parent.parent
FEEDS_FILE = ROOT / "data" / "feeds.json"

TECHS = ("Kafka", "Flink", "Redpanda", "RisingWave", "Iceberg", "Bytewax")
ALLOWED_TECHS = set(TECHS) | {"General"}

USER_AGENT = "StreamWatch/1.0 (RSS collector; educational project)"
TIMEOUT = 8
MAX_PER_FEED = 40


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
        )[:MAX_PER_FEED]

        articles = []
        for entry in entries:
            title, summary, publisher = _clean_title_summary(entry, url)
            if not title:
                continue

            articles.append({
                "title": title,
                "summary": summary,
                "link": _text(entry.get("link")),
                "source": name,
                "publisher": publisher,
                "technology": technology,
                "published": _published(entry),
            })

        return articles

    except Exception as exc:
        logging.warning("Flux ignoré [%s] %s : %s", name, url, exc)
        return []


def fetch_articles() -> list[dict]:
    """Collecte tous les flux en parallèle et retourne les articles uniques."""
    if os.environ.get("STREAMWATCH_OFFLINE"):
        # Volontairement une exception : app.py utilise alors son fallback
        # et affiche les articles d'exemple + le bandeau "sample articles".
        raise RuntimeError("STREAMWATCH_OFFLINE=1 : collecte RSS désactivée")

    feeds = load_feeds()
    if not feeds:
        raise RuntimeError("Aucun flux RSS configuré")

    items: list[dict] = []
    workers = max(1, min(8, len(feeds)))

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(fetch_feed, feed) for feed in feeds]
        for future in as_completed(futures):
            try:
                items.extend(future.result())
            except Exception as exc:
                logging.warning("Erreur de collecte inattendue : %s", exc)

    # Déduplication simple par lien, sinon par titre.
    seen = set()
    unique = []
    for article in items:
        key = (article.get("link") or article.get("title") or "").strip().casefold()
        if key and key in seen:
            continue
        seen.add(key)
        unique.append(article)

    if not unique:
        raise RuntimeError("Aucun article RSS collecté")

    return unique
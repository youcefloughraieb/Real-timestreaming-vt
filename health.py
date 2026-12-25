"""Vérifie quels flux RSS de data/feeds.json fonctionnent (M6)."""
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import feedparser
import pandas as pd
import requests

DEFAULT_FEEDS = Path(__file__).resolve().parent.parent / "data" / "feeds.json"
COLUMNS = ["name", "url", "ok", "http_status", "entries", "error"]


def load_feeds(path=DEFAULT_FEEDS):
    """Lit feeds.json. Formats acceptés : liste d'URL, liste d'objets
    {"name", "url"}, {"feeds": [...]} ou {"nom": "url"}."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, dict):
        data = data.get("feeds", [{"name": k, "url": v} for k, v in data.items()])

    feeds = []
    for item in data:
        if isinstance(item, str):
            item = {"url": item}
        url = item.get("url") if isinstance(item, dict) else None
        if not isinstance(url, str) or not url:
            raise ValueError(f"Entrée sans URL dans {path} : {item!r}")
        name = item.get("name") or item.get("source") or url
        feeds.append({"name": name, "url": url})
    return feeds


def check_feed(feed, timeout=10):
    """Teste un flux. Une panne est notée dans 'error', sans interrompre le reste."""
    result = {**feed, "ok": False, "http_status": None, "entries": 0, "error": ""}
    try:
        response = requests.get(feed["url"], timeout=timeout,
                                headers={"User-Agent": "feed-health-checker/1.0"})
        result["http_status"] = response.status_code
        response.raise_for_status()
        result["entries"] = len(feedparser.parse(response.content).entries)
        result["ok"] = result["entries"] > 0
        if not result["ok"]:
            result["error"] = "No entries (empty feed or not RSS/Atom)"
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def check_feeds(path=DEFAULT_FEEDS, timeout=10):
    """Teste tous les flux en parallèle et retourne un DataFrame."""
    feeds = load_feeds(path)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda f: check_feed(f, timeout), feeds))
    df = pd.DataFrame(results, columns=COLUMNS)
    df["http_status"] = df["http_status"].astype("Int64")
    return df


if __name__ == "__main__":
    print(check_feeds().to_string(index=False))

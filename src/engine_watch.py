"""Identify release alerts and discovery candidates from collected articles."""
import hashlib
import re

import pandas as pd

from src import process

# Source names match the configured feed names exactly.
RELEASE_SOURCES = {
    "GitHub releases: Bytewax": "Bytewax",
    "GitHub releases: Arroyo": "Arroyo",
    "GitHub releases: Pathway": "Pathway",
    "GitHub releases: Fluvio": "Fluvio",
}
ENGINE_NAMES = {
    "Bytewax": r"\bbytewax\b", "Arroyo": r"\barroyo\b",
    "Pathway": r"\bpathway\b", "Fluvio": r"\bfluvio\b",
}
PRERELEASE = re.compile(r"\b(?:alpha|beta|nightly|pre[- ]?release|rc\.?\d+)\b", re.I)
STREAM = re.compile(r"\b(?:stream(?:ing)?|event processing|dataflow)\b", re.I)
LANGUAGE = re.compile(r"\b(?:python|rust)\b", re.I)
ANNOUNCEMENT = re.compile(r"\b(?:launch\w*|introduc\w*|announc\w*|releas\w*|new)\b", re.I)


def alert_id(row):
    key = process.link_key(str(row.get("link") or "")) or str(row.get("title") or "").casefold().strip()
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def detect(df, days=30):
    """Return dated releases and separately labeled discovery candidates, newest first."""
    found = []
    for row in process.recent_articles(df, days).to_dict("records"):
        title = str(row.get("title") or "")
        if PRERELEASE.search(title):
            continue
        source = row.get("source", "")
        text = title + " " + str(row.get("summary") or "")
        if source in RELEASE_SOURCES:
            engine, kind = RELEASE_SOURCES[source], "Official release"
        else:
            if not (STREAM.search(text) and ANNOUNCEMENT.search(text)):
                continue
            engine = next((name for name, pattern in ENGINE_NAMES.items()
                           if re.search(pattern, text, re.I)), "")
            if not engine and not LANGUAGE.search(text):
                continue
            engine, kind = engine or "Unidentified engine", "Discovery candidate"
        found.append({**row, "engine": engine, "kind": kind, "alert_id": alert_id(row)})
    return found

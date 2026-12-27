"""Followed keywords: matching and saving."""
import json
from pathlib import Path

FILE = Path(__file__).resolve().parent.parent / "data" / "followed.json"


def matches(text, keywords) -> list:
    return [k for k in keywords if k.casefold() in text.casefold()]


def load() -> list:
    try:
        return [str(k) for k in json.loads(FILE.read_text(encoding="utf-8"))]
    except (OSError, ValueError, TypeError):
        return ["release", "security"]


def save(keywords):
    FILE.parent.mkdir(exist_ok=True)
    FILE.write_text(json.dumps(keywords), encoding="utf-8")

"""StreamWatch M2: clean, date, deduplicate, tag, search and filter articles.

    df = process_articles(raw_articles)   # list of dicts -> DataFrame
    search_articles(df, "kafka release")
    filter_articles(df, technology="Flink", start="2025-01-01", end="2025-12-31")

Each raw article is a dict with: title, link, summary, published, source.
"""
import html
import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import pandas as pd

TECH_PATTERNS = {
    "Kafka": r"\bkafka\b",
    "Flink": r"\b(?:py)?flink\b",
    "Redpanda": r"\bredpanda\b",
    "RisingWave": r"\brisingwave\b",
    "Iceberg": r"\biceberg\b",
    "Bytewax": r"\bbytewax\b",
}
COLUMNS = ["title", "link", "summary", "published", "source", "publisher", "technology"]


# ---------- cleaning ----------
def clean_text(value) -> str:
    """Remove HTML tags, decode entities (&amp; -> &) and extra spaces."""
    if not isinstance(value, str):
        return ""
    value = re.sub(r"</?[a-zA-Z!][^>]*>", " ", html.unescape(value))
    return " ".join(value.split())


def parse_date(value):
    """Turn any date format into a UTC timestamp. Returns NaT if unreadable."""
    try:
        if hasattr(value, "tm_year"):  # format produced by feedparser
            value = pd.Timestamp(*value[:6])
        return pd.to_datetime(value, utc=True, errors="coerce")
    except (TypeError, ValueError, OverflowError):
        return pd.NaT


# ---------- duplicates ----------
def link_key(link: str):
    """Link without tracking parameters, or None if it can't identify an article."""
    try:
        parts = urlsplit(link.strip())
    except ValueError:
        return None
    query = urlencode([(k, v) for k, v in parse_qsl(parts.query)
                       if not k.lower().startswith("utm_") and k.lower() not in ("fbclid", "gclid")])
    path = parts.path.rstrip("/")
    if not parts.netloc or (not path and not query):  # empty link or just a homepage
        return None
    return urlunsplit(("", parts.netloc.lower(), path, query, ""))


def title_key(title: str, source: str):
    """Title without case and punctuation. Short titles only match within one source."""
    words = re.findall(r"\w+", title.casefold())
    if not words:
        return None
    key = " ".join(words)
    return key if len(words) >= 4 else f"{source}|{key}"


def remove_duplicates(df: pd.DataFrame) -> pd.DataFrame:
    for keys in (df["link"].map(link_key),
                 pd.Series([title_key(t, s) for t, s in zip(df["title"], df["source"])], index=df.index)):
        df = df[~(keys.loc[df.index].duplicated() & keys.loc[df.index].notna())]
    return df


# ---------- tagging ----------
def find_technologies(title: str, summary: str) -> list:
    """All technologies mentioned, the main one first (title counts more)."""
    scores = {}
    for tech, pattern in TECH_PATTERNS.items():
        score = (3 * len(re.findall(pattern, title, re.IGNORECASE))
                 + len(re.findall(pattern, summary, re.IGNORECASE)))
        if score:
            scores[tech] = score
    return sorted(scores, key=lambda tech: scores[tech], reverse=True)


# ---------- main pipeline ----------
def process_articles(articles) -> pd.DataFrame:
    """Clean, date, deduplicate and tag raw articles. Newest first."""
    df = pd.DataFrame(list(articles or [])).reindex(columns=COLUMNS)
    for column in ("title", "summary", "source"):
        df[column] = df[column].map(clean_text).astype(object)
    df["link"] = df["link"].astype(object).fillna("").astype(str).str.strip()
    df = df[(df["title"] != "") | (df["link"] != "")].copy()

    df["published"] = pd.to_datetime(df["published"].map(parse_date), utc=True)
    df = df.sort_values("published", ascending=False, na_position="last").reset_index(drop=True)
    if not df.empty:
        df = remove_duplicates(df).reset_index(drop=True)

    df["technologies"] = pd.Series(
        [find_technologies(t, s) for t, s in zip(df["title"], df["summary"])], index=df.index, dtype=object)
    df["technology"] = (df["technologies"].str[0].astype(object)
                        .fillna(df["technology"].astype(object)).fillna("Other").astype(object))
    return df


# ---------- search and filter ----------
def search_articles(df: pd.DataFrame, query: str) -> pd.DataFrame:
    """Keep articles whose title or summary contains every word of the query."""
    text = (df["title"] + " " + df["summary"]).str.casefold()
    for word in (query or "").casefold().split():
        df = df[text.loc[df.index].str.contains(word, regex=False)]
    return df


def filter_articles(df: pd.DataFrame, technology=None, source=None, start=None, end=None) -> pd.DataFrame:
    """Filter by technology, source and date range (both days included, UTC).

    Any argument left as None is ignored.
    """
    if technology:
        df = df[df.apply(lambda row: technology in row["technologies"] or row["technology"] == technology, axis=1).astype(bool)]
    if source:
        df = df[df["source"] == source]
    if start:
        df = df[df["published"] >= pd.Timestamp(start, tz="UTC")]
    if end:
        df = df[df["published"] < pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)]
    return df


# ---------- extra tools ----------
def recent_articles(df: pd.DataFrame, days: int = 7) -> pd.DataFrame:
    """Articles published during the last `days` days."""
    now = pd.Timestamp.now(tz="UTC")
    return df[(df["published"] >= now - pd.Timedelta(days=days)) & (df["published"] <= now)]


def list_sources(df: pd.DataFrame) -> list:
    """Source names in alphabetical order, useful for a filter menu."""
    return sorted(name for name in df["source"].unique() if name)


def list_technologies(df: pd.DataFrame) -> list:
    """Technologies that appear in at least one article."""
    found = {tech for techs in df["technologies"] for tech in techs}
    return [tech for tech in TECH_PATTERNS if tech in found]


def sort_articles(df: pd.DataFrame, by: str = "newest") -> pd.DataFrame:
    """Sort by "newest", "oldest", "source", "technology" or "title".

    Undated articles always go last within their group.
    """
    options = {
        "newest": (["published"], [False]),
        "oldest": (["published"], [True]),
        "source": (["source", "published"], [True, False]),
        "technology": (["technology", "published"], [True, False]),
        "title": (["title"], [True]),
    }
    if by not in options:
        raise ValueError(f"Unknown sort option: {by}. Choose from {', '.join(options)}")
    columns, ascending = options[by]
    return df.sort_values(columns, ascending=ascending, na_position="last",
                          key=lambda c: c.str.casefold() if c.name in ("source", "title") else c)


def save_articles(df: pd.DataFrame, path: str = "articles.csv") -> None:
    """Save the clean articles to a CSV file (opens in Excel)."""
    table = df.copy()
    table["technologies"] = table["technologies"].str.join(", ")
    table.to_csv(path, index=False, encoding="utf-8-sig")


# Quick demo: python src/process.py
if __name__ == "__main__":
    today = pd.Timestamp.now(tz="UTC")
    sample = [
        {"title": "<b>Apache Kafka</b> 4.0 is released", "link": "https://site.com/kafka?utm_source=rss",
         "summary": "No more ZooKeeper &amp; more.", "published": "Tue, 18 Mar 2025 10:00:00 GMT", "source": "A"},
        {"title": "Apache Kafka 4.0 is released!", "link": "https://site.com/kafka",
         "summary": "", "published": "2025-03-18", "source": "B"},
        {"title": "Flink reads from Kafka", "link": "https://site.com/flink",
         "summary": "A Flink tutorial.", "published": None, "source": "A"},
        {"title": "What is new in Redpanda", "link": "https://site.com/redpanda",
         "summary": "Faster streaming.", "published": today - pd.Timedelta(days=1), "source": "C"},
        {"title": "RisingWave and materialized views", "link": "https://site.com/risingwave",
         "summary": "Streaming SQL explained.", "published": today - pd.Timedelta(days=3), "source": "B"},
    ]
    result = process_articles(sample)
    print(f"{len(sample)} raw articles -> {len(result)} clean articles\n")
    print(result[["published", "technology", "title"]].to_string(index=False))
    print("\nSearch 'tutorial':", search_articles(result, "tutorial")["title"].tolist())
    print("Filter Kafka:", filter_articles(result, technology="Kafka")["title"].tolist())
    print("Last 7 days:", recent_articles(result)["title"].tolist())
    print("Sources:", list_sources(result))
    print("Technologies:", list_technologies(result))
    save_articles(result)
    print("Saved to articles.csv")
    print("Oldest first:", sort_articles(result, "oldest")["title"].tolist())
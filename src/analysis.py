"""Topics, extractive summaries, trends and the weekly report."""
import html
import re

import pandas as pd

from src import process

TOPICS = {
    "Streaming SQL": r"streaming sql|streaming database|materiali[sz]ed view|flink sql|continuous quer",
    "Lakehouse ingestion": r"lakehouse|iceberg|delta lake|table format|rest catalog",
    "Benchmarks": r"benchmark|throughput|latency|fault.toleran|zookeeper|kraft|operational cost|recovery",
    "Storage decoupling": r"decoupled storage|separation of (?:compute|storage)|compute.storage separation|object storage|rest catalog",
    "New engines": r"^(?=.*\b(?:introducing|launch\w*|announc\w*|new)\b)(?=.*\b(?:python|rust)\b)(?=.*stream)",
}


def topics_of(text) -> list:
    return [name for name, pattern in TOPICS.items() if re.search(pattern, text, re.I | re.S)]


def prepare(raw) -> pd.DataFrame:
    """Clean and tag raw articles, then add their topics."""
    df = process.process_articles(raw)
    df["technology"] = df["technology"].replace("Other", "General")
    df["publisher"] = df["publisher"].astype(object).fillna("")
    df["topics"] = [topics_of(f"{t} {s}") for t, s in zip(df["title"], df["summary"])]
    return df


def summarize(text, sentences=2) -> str:
    """Keep the sentences whose words are most frequent in the whole text."""
    parts = re.split(r"(?<=[.!?])\s+", text.strip())
    if len(parts) > sentences:
        freq = pd.Series(re.findall(r"[a-z]{4,}", text.lower()), dtype=str).value_counts().to_dict()

        def score(i):
            words = re.findall(r"[a-z]{4,}", parts[i].lower())
            return sum(freq.get(w, 0) for w in words) / (len(words) or 1)

        parts = [parts[i] for i in sorted(sorted(range(len(parts)), key=score, reverse=True)[:sentences])]
    return " ".join(parts)[:320]


def trends(df) -> pd.DataFrame:
    """Articles per technology: last 7 days against the 7 before."""
    age = pd.Timestamp.now(tz="UTC") - df["published"]
    week = pd.Timedelta(days=7)
    now = df[age < week]["technology"].value_counts()
    before = df[(age >= week) & (age < 2 * week)]["technology"].value_counts()
    table = pd.DataFrame({"Last 7 days": now, "Previous 7 days": before}).fillna(0).astype(int)
    table["Change"] = table["Last 7 days"] - table["Previous 7 days"]
    return table.rename_axis("Technology").reset_index()


def build_report(df, include_engine_alerts=True) -> str:
    week = df[df["published"] >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=7)]
    out = ["<!doctype html><meta charset='utf-8'><title>StreamWatch report</title>",
           "<body style='font-family:system-ui;max-width:720px;margin:auto;padding:24px'>",
           f"<h1>StreamWatch weekly report</h1><p>{len(week)} articles in the last 7 days.</p>",
           trends(df).to_html(index=False)]
    for tech, group in week.groupby("technology"):
        out.append(f"<h2>{html.escape(str(tech))}</h2><ul>")
        for a in group.head(5).itertuples():
            link = a.link if str(a.link).startswith(("http://", "https://")) else "#"
            out.append(f"<li><a href='{html.escape(link)}'>{html.escape(a.title)}</a><br>"
                       f"{html.escape(summarize(a.summary))}</li>")
        out.append("</ul>")
    if include_engine_alerts:
        from src import engine_watch
        signals = engine_watch.detect(df, days=7)
        if signals:
            out.append("<h2>Emerging-engine watch</h2><ul>")
            for signal in signals[:10]:
                link = str(signal.get("link") or "")
                title = html.escape(str(signal["title"]))
                if link.startswith(("https://", "http://")):
                    title = f"<a href='{html.escape(link)}'>{title}</a>"
                out.append(f"<li>{html.escape(signal['kind'])} · {title}</li>")
            out.append("</ul>")
    return "".join(out)

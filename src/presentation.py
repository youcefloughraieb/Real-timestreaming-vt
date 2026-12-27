"""Local illustrations and accessible HTML components for the dashboard."""
import base64
from html import escape
from pathlib import Path

from .stats import TECH_COLORS

ASSETS = Path(__file__).resolve().parent.parent / "assets"

TECH = {
    "Kafka": ("Distributed event log", "Ingestion", "Durable, partitioned event streams.", "#147b63"),
    "Flink": ("Stateful stream engine", "Processing", "Event-time processing and stateful SQL.", "#7952bb"),
    "Redpanda": ("Kafka-compatible broker", "Ingestion", "A distributed log with integrated coordination.", "#c04e69"),
    "RisingWave": ("Streaming database", "SQL", "Continuous SQL and materialized views.", "#087d99"),
    "Iceberg": ("Open table format", "Storage", "Snapshot-based tables for analytical storage.", "#356cc2"),
    "Bytewax": ("Python stream library", "Processing", "Composable, stateful Python dataflows.", "#b54286"),
}


def e(value):
    return escape(str(value), quote=True)


def image_uri(name):
    data = (ASSETS / name).read_bytes()
    return "data:image/png;base64," + base64.b64encode(data).decode("ascii")


def asset_styles():
    """Use CSS backgrounds so Streamlit's HTML sanitizer cannot remove artwork."""
    files = {"sw-diagram": "stream-architecture.png"}
    files.update({f"sw-illustration-{name.lower()}": f"{name.lower()}.png" for name in TECH})
    return "\n".join(f".{cls}{{background-image:url('{image_uri(file)}')}}"
                     for cls, file in files.items())


ACCENTS = {"Published benchmark evidence": "#6d28d9", "Technology comparison": "#6d28d9",
           "Architecture guide": "#6d28d9", "Source health": "#b45309", "How StreamWatch works": "#be185d"}


def steps(items):
    cards = "".join(f'<li><b>{e(title)}</b><p>{e(text)}</p></li>' for title, text in items)
    return f'<ol class="sw-steps">{cards}</ol>'


def header(title, subtitle):
    return f'<header class="sw-head" style="background:{ACCENTS.get(title, "#0f766e")}"><h1>{e(title)}</h1><p>{e(subtitle)}</p></header>'


def diagram():
    return '<div class="sw-diagram" role="img" aria-label="Events flow into a durable log, independent compute and open table storage"></div>'


def log_strip(technologies, colors):
    recent = list(technologies)[:60][::-1]
    cells = "".join(f'<i style="background:{colors.get(t, "#6F6A64")}" title="{e(t)}"></i>' for t in recent)
    legend = "".join(f'<span><b style="background:{colors.get(t, "#6F6A64")}"></b>{e(t)}</span>'
                     for t in dict.fromkeys(recent))
    return f'<div class="sw-log"><div class="sw-cells">{cells}</div><div class="sw-legend">{legend}</div></div>'


def section(title, subtitle=""):
    return f'<div class="sw-section"><h2>{e(title)}</h2><p>{e(subtitle)}</p></div>'


def metrics(items):
    cards = "".join(f'<div class="sw-metric"><div>{e(label)}</div><strong>{e(value)}</strong><small>{e(note)}</small></div>'
                    for label, value, note in items)
    return f'<div class="sw-metrics">{cards}</div>'


def tech_card(name):
    category, stage, description, color = TECH[name]
    return f"""<article class="sw-tech"><div class="sw-tech-art sw-illustration-{name.lower()}" role="img" aria-label="Conceptual diagram of {e(name)}"></div>
    <div class="sw-tech-copy"><span class="sw-stage" style="color:{TECH_COLORS[name]}">{e(stage)}</span><h3>{e(name)}</h3>
    <b>{e(category)}</b><p>{e(description)}</p></div></article>"""


def signal_card(row, matches, is_new):
    tech = row["technology"]
    url = str(row["link"])
    title = e(row["title"])
    if url.startswith(("https://", "http://")):
        title = f'<a href="{e(url)}" target="_blank" rel="noopener noreferrer">{title} ↗</a>'
    date = row["published"].strftime("%d %b %Y") if str(row["published"]) != "NaT" else "Date unknown"
    color = TECH_COLORS.get(tech, "#6F6A64")
    tags = f'<span class="sw-chip" style="background:{color};border-color:{color};color:#fff">{e(tech)}</span>'
    if is_new:
        tags += '<span class="sw-chip sw-new">New</span>'
    if matches:
        tags += '<span class="sw-chip sw-match">Keyword match</span>'
    return f"""<article class="sw-signal" style="border-left:4px solid {color}"><div class="sw-chips">{tags}</div><h3>{title}</h3>
    <p>{e(row['summary'])}</p><small>{e(row['publisher'] or row['source'])} · {e(date)}</small></article>"""

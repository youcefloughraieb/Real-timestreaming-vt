"""M4 - Statistics and charts for StreamWatch
this module creates charts to show :
1 articles by technology
2 articles by source
3 articles over time
"""
from collections import Counter
from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go

TECH_COLORS = {
    "Kafka": "#C2660A",
    "Flink": "#7C3AED",
    "Redpanda": "#D62F2F",
    "RisingWave": "#0E7490",
    "Iceberg": "#5B7F12",
    "Bytewax": "#BE185D",
    "General": "#6F6A64",
    "Other": "#C4C7CC",
}
GREEN = "#14594A"


def _articles(items):
    #CONVERT THE INPUT ARTICLES INTO A LIST OF DICTIONARIES
    return [dict(item) for item in (items or []) if isinstance(item, dict)]


def plot_by_technology(items):
    #CREAT A HORIZONTALBAR CHART SHOWING ARTICLE COUNTS BY TECHNOLOGY
    articles = _articles(items)
    counts = Counter((a.get("technology") or "Other") for a in articles)
    order = ["Kafka", "Flink", "Redpanda", "RisingWave", "Iceberg", "Bytewax", "General", "Other"]
    labels = [name for name in order if counts.get(name, 0)]
    labels += sorted(name for name in counts if name not in order)
    values = [counts[name] for name in labels]
    colors = [TECH_COLORS.get(name, "#6F6A64") for name in labels]
    fig = go.Figure(go.Bar(x=values, y=labels, orientation="h", marker_color=colors))
    fig.update_layout(xaxis_title="Number of articles", yaxis_title=None)
    return fig


def plot_by_date(items):
    #CREATE A BAR CHART SHOWING THE NUMBER OF ARTICLES PUBLISHED EACH DAY
    articles = _articles(items)
    dates = []
    for article in articles:
        value = article.get("published")
        if value is None or pd.isna(value):
            continue
        try:
            stamp = pd.Timestamp(value)
            if stamp.tzinfo is None:
                stamp = stamp.tz_localize("UTC")
            dates.append(stamp.date())
        except (TypeError, ValueError, OverflowError):
            continue
    counts = pd.Series(dates, dtype="object").value_counts().sort_index().tail(14)
    fig = go.Figure(go.Bar(x=[str(day) for day in counts.index],
                           y=counts.values, marker_color=GREEN))
    fig.update_layout(xaxis_title="Publication date", yaxis_title="Number of articles")
    return fig


def plot_by_source(items):
    #CREATE A HORIZONTAL BAR CHART SHOWING THE NUMBER OF ARTICLES FROM EACH RSS SOURCE
    articles = _articles(items)
    counts = Counter((a.get("source") or "Unknown source") for a in articles)
    ordered = counts.most_common()
    labels = [name for name, _ in ordered]
    values = [count for _, count in ordered]
    fig = go.Figure(go.Bar(x=values, y=labels, orientation="h", marker_color=GREEN))
    fig.update_layout(xaxis_title="Number of articles", yaxis_title=None)
    return fig

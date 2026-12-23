"""StreamWatch: Streamlit interface and wiring (M3).

Run:  streamlit run app.py

Expected functions from the other members. Until a module exists, a built-in
fallback is used. Adjust names here (in `member`) if your team chose others.
  src.fetch.fetch_articles()            -> list[{title, link, summary, published, source}]
  src.process.process_articles(list)    -> list[dict] or DataFrame, adds "technology"
  src.health.check_feeds()              -> {source_name: "ok" | "slow" | "failed"}
  src.alerts.is_new(article)            -> bool
  src.stats.plot_by_technology(list)    -> plotly Figure
  src.compare.get_comparison()          -> {tech: {"Model", "License", "Written in", "Best for"}}
"""
import html
import importlib
import json
import logging
import math
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(page_title="StreamWatch", layout="wide", initial_sidebar_state="expanded")

TECH_COLORS = {"Kafka": "#C2660A", "Flink": "#7C3AED", "Redpanda": "#D62F2F", "RisingWave": "#0E7490",
               "Iceberg": "#5B7F12", "Bytewax": "#BE185D", "General": "#6F6A64"}
TECHS = list(TECH_COLORS)
TOOLS = TECHS[:-1]  # "General" is for topic news that names no tracked tool
TOPICS = {
    "Streaming SQL": r"streaming sql|streaming database|materiali[sz]ed view|flink sql|continuous quer",
    "Lakehouse ingestion": r"lakehouse|iceberg|delta lake|table format",
    "Benchmarks": r"benchmark|throughput|latency|fault toleran|total cost|zookeeper|kraft",
    "New engines": r"^(?=.*\b(introducing|launch\w*|announc\w*|new)\b)(?=.*\b(python|rust)\b)(?=.*stream)",
}
STATUS_COLORS = {"ok": "#15803D", "slow": "#C2660A", "failed": "#D62F2F"}
PAGE_SIZE = 20
DATA = Path(__file__).with_name("data")
PROBLEM = "Something didn't load properly, so parts of this page may be simplified."
LOCAL_TZ = timezone(timedelta(hours=1))  # Algiers, used to decide what counts as "today"

CSS = """<style>
@import url('https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,600;12..96,700&family=Instrument+Sans:wght@400;500;600;700&display=swap');
.stApp{--ink:#14201C;--soft:#42514B;--line:#D3DCD6;--pine:#14594A;--tint:#D5E8DF;background:#F4F6F3;color:var(--ink)}
.stApp,.stApp p,.stApp input,.stApp textarea,.stApp button,.stApp label,.stApp table{font-family:'Instrument Sans',system-ui,sans-serif}
header[data-testid="stHeader"]{background:transparent}
.block-container,[data-testid="stMainBlockContainer"]{max-width:1100px;margin:0 auto;padding:40px 32px}
[data-testid="stSidebar"]{background:#E8EEE9;border-right:1px solid var(--line)}
[data-testid="stSidebar"][aria-expanded="true"]{width:280px!important;min-width:280px!important;max-width:280px!important}
[data-testid="stSidebar"] a{border-radius:8px;transition:background .2s,transform .2s}
[data-testid="stSidebar"] a:hover{background:var(--tint);transform:translateX(3px)}
[data-testid="stSidebar"] a[aria-current="page"]{background:var(--pine)}
[data-testid="stSidebar"] a[aria-current="page"] *{color:#FFF!important}
.brand,.title,.section,.headline{font-family:'Bricolage Grotesque',system-ui,sans-serif;color:var(--ink);letter-spacing:-.015em}
.brand{font-size:28px;font-weight:700}
.tagline{margin-bottom:20px}
.upper{font-size:13px;font-weight:700;color:var(--soft)}
.muted{font-size:14px;color:var(--soft)}
.title{font-size:44px;font-weight:700;line-height:1.15}
.title::after{content:"";display:block;width:56px;height:5px;margin-top:8px;border-radius:3px;background:var(--pine);transform-origin:left;animation:draw .7s ease-out both}
.section{font-size:24px;font-weight:700;margin-top:28px;border-bottom:2px solid var(--ink);padding-bottom:8px}
.lead{font-size:18px;line-height:1.5;color:var(--soft);margin-bottom:8px}
.day{font-size:14px;font-weight:700;color:var(--pine);margin-top:18px}
.stButton button,.stDownloadButton button{background:#FFF;color:var(--ink);border:1px solid #AFBDB5;border-radius:8px;transition:transform .15s,border-color .2s,background .2s,box-shadow .2s}
.stButton button:hover,.stDownloadButton button:hover{border-color:var(--pine);color:var(--pine);transform:translateY(-1px);box-shadow:0 4px 12px rgba(20,89,74,.14)}
.stButton button:active,.stDownloadButton button:active{transform:translateY(0) scale(.98)}
.stButton button:disabled{opacity:.45;transform:none;box-shadow:none}
.stApp button:focus-visible,.stApp a:focus-visible{outline:3px solid var(--pine);outline-offset:2px}
[class*="st-key-tech_"],[class*="st-key-tech_"] [data-testid="stButton"],[class*="st-key-tech_"] button{width:100%!important}
[class*="st-key-tech_"] button{justify-content:flex-start;gap:7px;padding:7px 8px;min-height:0;border-radius:8px;background:#FFF;color:var(--soft);border:1px solid var(--line)}
[class*="st-key-tech_"] button p{font-size:12.5px;white-space:nowrap}
[class*="st-key-tech_"] button div,[class*="st-key-tech_"] button span{overflow:visible;min-width:max-content}
[class*="st-key-tech_"] button::before{content:"";width:9px;height:9px;border-radius:50%;flex:none;opacity:.45;transition:opacity .2s,transform .2s}
[class*="st-key-tech_"] button[kind="primary"]{background:var(--tint);color:#0C3B30;border-color:var(--pine);font-weight:600}
[class*="st-key-tech_"] button[kind="primary"]::before{opacity:1;transform:scale(1.15)}
[class*="st-key-src_"] p{font-size:13.5px;color:var(--ink)}
.dot{display:block;width:9px;height:9px;border-radius:50%;margin-left:auto}
.st-key-refresh,.st-key-refresh [data-testid="stButton"],.st-key-refresh button{width:100%!important}
.st-key-refresh button{background:var(--pine);color:#FFF;border:0}
.st-key-refresh button:hover{background:#0C3B30;color:#FFF}
.counts{display:flex;flex-wrap:wrap;gap:8px;font-size:14px;color:var(--soft);margin-bottom:10px}
.counts span{background:#FFF;border:1px solid var(--line);border-radius:999px;padding:4px 12px}
.counts b{color:var(--ink)}
.counts i,.meta i{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px}
.stTabs [role="tab"] p{font-size:15px;font-weight:600}
.stories{max-width:820px}
.story{padding:18px 14px;border-bottom:1px solid var(--line);border-left:3px solid transparent;transition:background .2s,border-color .2s;animation:appear .45s ease-out both}
.story:hover{background:#FFF;border-left-color:var(--pine)}
.meta{font-size:13px;color:var(--soft);display:flex;flex-wrap:wrap;align-items:center;gap:4px 14px;margin-bottom:7px}
.meta b{font-weight:700;color:var(--ink)}
.new{background:var(--pine);color:#FFF;font-weight:600;padding:1px 9px;border-radius:999px}
.match{background:#FCE9B2;color:#6B3F04;font-weight:600;padding:1px 8px;border-radius:999px}
.story a.headline{display:inline;font-size:21px;font-weight:600;line-height:1.35;color:var(--ink);text-decoration:none;background:linear-gradient(var(--pine),var(--pine)) left bottom/0 2px no-repeat;transition:background-size .3s,color .2s}
.story a.headline:hover{background-size:100% 2px;color:var(--pine)}
.story.first a.headline{font-size:30px}
.summary{font-size:15px;line-height:1.65;color:var(--soft);margin-top:8px}
.wrap{overflow-x:auto;background:#FFF;border:1px solid var(--line);border-radius:12px}
table.cmp{width:100%;min-width:900px;border-collapse:collapse;font-size:14px;color:var(--ink)}
.cmp th,.cmp td{border:0!important;border-bottom:1px solid var(--line)!important;padding:13px 12px;text-align:left;vertical-align:top}
.cmp thead th:not(:first-child){font-family:'Bricolage Grotesque',system-ui,sans-serif;font-size:19px;border-bottom:4px solid var(--c,#14201C)!important}
.cmp tbody th{font-size:13px;font-weight:700;color:var(--soft)}
.cmp tbody tr{transition:background .2s}
.cmp tbody tr:hover{background:#E9F3EE}
.skel{height:90px;margin:8px 0;border-radius:10px;background:linear-gradient(90deg,#E3E9E4 25%,#F1F4F1 50%,#E3E9E4 75%);background-size:200% 100%;animation:shimmer 1.4s infinite}
@keyframes shimmer{from{background-position:200% 0}to{background-position:-200% 0}}
@keyframes appear{from{opacity:0;transform:translateY(6px)}to{opacity:1;transform:none}}
@keyframes draw{from{transform:scaleX(0)}to{transform:scaleX(1)}}
[class*="st-key-banner"]{background:#FFF4D1;border:1px solid #E5C46B;border-radius:8px;padding:10px 14px}
[class*="st-key-banner"] p,[class*="st-key-banner"] [data-testid="stText"]{font-size:14px;color:#6B3F04}
[class*="st-key-banner"] button{border:0;background:transparent;min-height:0;padding:0 8px}
.empty{text-align:center;padding:48px 16px 8px}
.st-key-empty_box [data-testid="stButton"]{display:flex;justify-content:center}
@media(prefers-reduced-motion:reduce){.stApp *,.stApp *::before,.stApp *::after{animation:none!important;transition:none!important}}
</style>"""
DOTS = "<style>" + "".join(
    f".st-key-tech_{t} button::before{{background:{c}}}" for t, c in TECH_COLORS.items()) + "</style>"


def md(markup: str):
    st.markdown(markup.replace("$", "&#36;"), unsafe_allow_html=True)


def member(module: str, func: str, fallback, *args, errors=None):
    """Call a teammate's function; use the fallback if it is absent or fails."""
    def report(detail):
        logging.warning("%s.%s: %s", module, func, detail)
        if errors is not None and PROBLEM not in errors:
            errors.append(PROBLEM)
        return fallback(*args)

    try:
        fn = getattr(importlib.import_module(module), func)
    except ModuleNotFoundError as exc:
        if exc.name in ("src", module):  # not written yet
            return fallback(*args)
        return report(exc)
    except Exception as exc:
        return report(exc)
    try:
        return fn(*args)
    except Exception as exc:
        return report(exc)


# ---------- fallbacks ----------
def demo_articles():
    now = datetime.now(timezone.utc)
    topics = ["release notes", "benchmark results", "lakehouse ingestion", "getting started"]
    return [{"title": f"{TOOLS[i % 6]}: {topics[i // 6 % 4]} (sample {i + 1})",
             "link": "https://example.com/",
             "summary": f"A sample {TOOLS[i % 6]} article, shown until live feeds are connected.",
             "published": now - timedelta(hours=5 * i + 1),
             "source": f"Sample {TOOLS[i % 6]} feed"} for i in range(24)]


def feed_list():
    """(name, url, technology) from data/feeds.json, else a news search per technology."""
    try:
        data = json.loads((DATA / "feeds.json").read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data = [{"name": k, "url": v} for k, v in data.items()]
        return [(f["name"], f["url"], f.get("technology")) for f in data]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        queries = ["Apache Kafka", "Apache Flink", "Redpanda streaming", "RisingWave database",
                   "Apache Iceberg", "Bytewax"]
        searches = list(zip(TOOLS, TOOLS, queries)) + [
            ("Streaming SQL", None, "streaming SQL engine"),
            ("Lakehouse ingestion", None, "streaming ingestion Iceberg OR \"Delta Lake\""),
            ("Benchmarks", None, "Kafka Redpanda benchmark"),
            ("New engines", None, "new stream processing framework Python OR Rust")]
        return [(f"Google News: {name}", "https://news.google.com/rss/search?hl=en-US&gl=US&ceid=US:en&q="
                 + quote_plus(q), tech) for name, tech, q in searches]


def collect_rss():
    if os.environ.get("STREAMWATCH_OFFLINE"):  # used by the tests
        return [], {}
    try:
        import feedparser
        import requests
    except ImportError as exc:
        logging.warning("RSS collection unavailable: %s", exc)
        return [], {}
    items, health = [], {}
    for name, url, tech in feed_list():
        try:
            reply = requests.get(url, timeout=8, headers={"User-Agent": "StreamWatch/1.0"})
            reply.raise_for_status()
            parsed = feedparser.parse(reply.content)
            if parsed.bozo and not parsed.entries:
                raise ValueError("not a readable feed")
            for e in sorted(parsed.entries, key=lambda x: tuple(x.get("published_parsed") or ()), reverse=True)[:40]:
                publisher = e.get("source", {}).get("title", "")
                title = e.get("title", "")
                summary = e.get("summary", "")
                if publisher and "news.google." in url:  # its summary only repeats the title
                    title, summary = title.removesuffix(f" - {publisher}"), ""
                items.append({"title": title, "summary": summary, "link": e.get("link", ""),
                              "source": name, "publisher": publisher, "technology": tech,
                              "published": e.get("published_parsed") or e.get("updated_parsed")})
            health[name] = "ok"
        except Exception as exc:
            logging.warning("Feed %s failed: %s", name, exc)
            health[name] = "failed"
    return items, health


def text(value) -> str:
    """Plain text from a feed field that may be None, NaN or contain HTML."""
    if not isinstance(value, str):
        return ""
    return " ".join(html.unescape(re.sub(r"<[^>]*>", " ", value)).split())


def to_time(value):
    try:
        if hasattr(value, "tm_year"):
            value = datetime(*value[:6])
        stamp = pd.to_datetime(value, utc=True, errors="coerce")
        return None if pd.isna(stamp) else stamp.to_pydatetime()
    except (TypeError, ValueError, OverflowError):
        return None


def technology_of(article) -> str:
    tagged = article.get("technology")
    if isinstance(tagged, (list, tuple)):
        tagged = tagged[0] if tagged else ""
    for blob in (text(tagged), f"{text(article.get('title'))} {text(article.get('summary'))}"):
        for tech in TOOLS:
            if re.search(rf"\b{tech}\b", blob, re.IGNORECASE):
                return tech
    return ""


def topics_of(article):
    blob = f"{article.get('title', '')} {article.get('summary', '')}"
    return [name for name, pattern in TOPICS.items() if re.search(pattern, blob, re.IGNORECASE)]


def summarize(body: str, sentences: int = 2) -> str:
    """Extractive summary: keep the sentences whose words are most frequent in the text."""
    parts = re.split(r"(?<=[.!?])\s+", body.strip())
    if len(parts) <= sentences:
        return body.strip()
    freq = pd.Series(re.findall(r"[a-z]{4,}", body.lower())).value_counts().to_dict()

    def score(part):
        words = re.findall(r"[a-z]{4,}", part.lower())
        return sum(freq.get(w, 0) for w in words) / (len(words) or 1)

    best = sorted(sorted(range(len(parts)), key=lambda i: score(parts[i]), reverse=True)[:sentences])
    return " ".join(parts[i] for i in best)


def recent(article) -> bool:
    when = article.get("published")
    return bool(when) and datetime.now(timezone.utc) - when < timedelta(hours=24)


def days_old(article):
    """Calendar days since publication in local time, or None if the date is unknown."""
    when = article.get("published")
    if not when:
        return None
    return (datetime.now(LOCAL_TZ).date() - when.astimezone(LOCAL_TZ).date()).days


def today(article) -> bool:
    return days_old(article) == 0


def summary_line(items) -> str:
    new = [a for a in items if days_old(a) in (0, 1)]
    if not new:
        return "No new articles since yesterday."
    counts = {t: sum(a["technology"] == t for a in new) for t in TECHS}
    top = [t for t in TECHS if counts[t] == max(counts.values())]
    line = f"{len(new)} new article{'' if len(new) == 1 else 's'} since yesterday"
    if len(new) == 1:
        return f"{line}, about {top[0]}."
    if len(top) == 1:
        return f"{line}, mostly about {top[0]}."
    if len(top) == 2:
        return f"{line}, led by {top[0]} and {top[1]}."
    return f"{line}, spread across several technologies."


def day_group(article) -> str:
    days = days_old(article)
    if days is None:
        return "Date unknown"
    if days <= 0:
        return "Today"
    if days == 1:
        return "Yesterday"
    return "Past 7 days" if days < 7 else "Older"


def comparison_fallback():
    keys = ["Model", "License", "Written in", "Best for", "Coordination", "Fault tolerance"]
    rows = {
        "Kafka": ["Distributed event log", "Apache 2.0", "Java, Scala", "Durable event backbone",
                  "KRaft, no ZooKeeper since 4.0", "Partition replication"],
        "Flink": ["Stream processor", "Apache 2.0", "Java", "Complex event-time processing",
                  "JobManager; HA via Kubernetes or ZooKeeper", "Checkpoints"],
        "Redpanda": ["Kafka API compatible broker", "Redpanda Community Edition License", "C++",
                     "Kafka workloads without a JVM", "Raft, no ZooKeeper", "Raft replication"],
        "RisingWave": ["Streaming SQL database", "Apache 2.0", "Rust", "Real-time materialized views",
                       "Own meta service", "Checkpoints in object storage"],
        "Iceberg": ["Open table format", "Apache 2.0", "Java and others", "Lakehouse tables",
                    "Catalog (REST spec)", "Atomic snapshots"],
        "Bytewax": ["Python stream processing library", "Apache 2.0", "Python, Rust engine",
                    "Stateful pipelines in Python", "No ZooKeeper", "SQLite recovery"],
    }
    return {t: dict(zip(keys, v)) for t, v in rows.items()}


# ---------- data ----------
@st.cache_data(ttl=300, show_spinner=False)
def load():
    errors = []
    demo, feed_health = [], {}

    def fallback_fetch():
        items, status = collect_rss()
        feed_health.update(status)
        if items:
            return items
        demo.append(True)
        return demo_articles()

    raw = member("src.fetch", "fetch_articles", fallback_fetch, errors=errors)
    data = member("src.process", "process_articles", lambda a: a, raw, errors=errors)
    if isinstance(data, pd.DataFrame):
        data = data.to_dict("records")
    articles = []
    for item in data or []:
        a = dict(item)
        a.update(title=text(a.get("title")) or "Untitled", summary=text(a.get("summary")),
                 source=text(a.get("source")) or "Unknown source",
                 published=to_time(a.get("published")))
        a["topics"] = topics_of(a)
        a["technology"] = technology_of(a) or ("General" if a["topics"] else "")
        if a["technology"]:
            articles.append(a)
    oldest = datetime.min.replace(tzinfo=timezone.utc)
    articles.sort(key=lambda a: a["published"] or oldest, reverse=True)
    health = member("src.health", "check_feeds",
                    lambda: feed_health or {a["source"]: "ok" for a in articles}, errors=errors)
    return articles, dict(health or {}), errors, bool(demo), datetime.now(timezone.utc)


def ago(when) -> str:
    if not when:
        return "Date unknown"
    s = max(0, int((datetime.now(timezone.utc) - when).total_seconds()))
    if s < 60:
        return "just now"
    if s < 3600:
        return f"{s // 60} min ago"
    if s < 86400:
        return f"{s // 3600} h ago"
    return f"{s // 86400} d ago"


# ---------- components ----------
def matches(a):
    blob = f"{a['title']} {a['summary']}".casefold()
    return [k for k in st.session_state.keywords if k.casefold() in blob]


def date_label(when) -> str:
    if not when:
        return "Date unknown"
    return f"{when.astimezone(LOCAL_TZ):%d %b %Y}, {ago(when)}"


def card(a, first=False) -> str:
    esc = html.escape
    link = str(a.get("link") or "")
    link = link if link.lower().startswith(("http://", "https://")) else "#"
    meta = [f'<b><i style="background:{TECH_COLORS[a["technology"]]}"></i>{a["technology"]}</b>',
            f'<span>{esc(text(a.get("publisher")) or a["source"])}</span>', f'<span>{date_label(a["published"])}</span>']
    meta += [f'<span>{t}</span>' for t in a["topics"]]
    if "New engines" in a["topics"] and days_old(a) in (0, 1):
        meta.append('<span class="match">New engine alert</span>')
    if member("src.alerts", "is_new", recent, a):
        meta.append('<span class="new">New</span>')
    if matches(a):
        meta.append(f'<span class="match">Matches {esc(", ".join(matches(a)))}</span>')
    summary = f'<div class="summary">{esc(summarize(a["summary"])[:320])}</div>' if a["summary"] else ""
    return (f'<article class="story{" first" if first else ""}"><div class="meta">{"".join(meta)}</div>'
            f'<a class="headline" href="{esc(link)}" target="_blank" rel="noopener noreferrer">'
            f'{esc(a["title"])}</a>{summary}</article>')


def grid(items, lead=False):
    md('<div class="stories">' + "".join(card(a, lead and i == 0) for i, a in enumerate(items)) + "</div>")


def reset_filters():
    st.session_state.search = ""
    st.session_state.techs = set(TECHS)
    st.session_state.dates = ()
    st.session_state.topics = []
    st.session_state.tab = "All"
    for key in [k for k in st.session_state if str(k).startswith("src_")]:
        st.session_state[key] = True


def empty_state():
    with st.container(key="empty_box"):
        md('<div class="empty"><div style="font-size:32px">🔍</div>'
           '<div style="font-size:15px;font-weight:600">No articles match these filters</div>'
           '<div class="muted">Try another search, technology, source or date range.</div></div>')
        st.button("Reset filters", on_click=reset_filters, key="reset")


def toggle(tech):
    st.session_state.techs = st.session_state.techs ^ {tech}


def refresh():
    load.clear()
    st.session_state.dismissed = set()


def saved_keywords():
    try:
        return [str(k) for k in json.loads((DATA / "followed.json").read_text(encoding="utf-8"))]
    except (OSError, ValueError, TypeError):
        return ["release", "security"]


def save_keywords():
    try:
        DATA.mkdir(exist_ok=True)
        (DATA / "followed.json").write_text(json.dumps(st.session_state.keywords), encoding="utf-8")
    except OSError as exc:
        logging.warning("Keywords not saved: %s", exc)


def render_sidebar(health, updated):
    with st.sidebar:
        md('<div class="brand">StreamWatch</div><div class="upper tagline">Real-time streaming watch</div>')
        for page in PAGES:
            st.page_link(page)
        st.text_input("Search", key="search", placeholder="Search articles…", label_visibility="collapsed")
        st.date_input("Date range", key="dates", format="DD/MM/YYYY")
        md('<div class="upper">Technologies</div>')
        columns = [c for _ in range(4) for c in st.columns(2, gap="small")]
        for column, tech in zip(columns, TECHS):
            active = tech in st.session_state.techs
            column.button(tech, key=f"tech_{tech}", type="primary" if active else "secondary",
                      on_click=toggle, args=(tech,))
        options = list(dict.fromkeys(st.session_state.keywords + ["release", "security", "performance"]))
        st.multiselect("Followed keywords", options, key="keywords", accept_new_options=True,
                       on_change=save_keywords, placeholder="Type a word, press Enter")
        st.multiselect("Topics", list(TOPICS), key="topics", placeholder="All topics")
        md('<div class="upper">Sources</div>')
        for name in sorted(health):
            st.session_state.setdefault(f"src_{name}", True)
            left, right = st.columns([9, 1], vertical_alignment="center")
            left.checkbox(name, key=f"src_{name}")
            status = health[name] if health[name] in STATUS_COLORS else "failed"
            right.markdown(f'<span class="dot" title="{status}" style="background:{STATUS_COLORS[status]}">'
                           '</span>', unsafe_allow_html=True)
        st.button("Refresh", key="refresh", on_click=refresh)
        md(f'<div class="muted" style="font-size:11px">Last updated {ago(updated)}</div>')
        with st.popover("Give feedback"):
            with st.form("feedback", clear_on_submit=True):
                rating = st.slider("How useful is StreamWatch?", 1, 5, 4)
                comment = st.text_area("What should change?")
                if st.form_submit_button("Send"):
                    try:
                        DATA.mkdir(exist_ok=True)
                        row = {"time": datetime.now(LOCAL_TZ).isoformat(), "rating": rating, "comment": comment}
                        target = DATA / "feedback.csv"
                        pd.DataFrame([row]).to_csv(target, mode="a", header=not target.exists(), index=False)
                        st.success("Feedback saved.")
                    except OSError:
                        st.error("Feedback could not be saved.")


def apply_filters(articles):
    s = st.session_state
    query = s.search.strip().casefold()
    picked = s.dates if isinstance(s.dates, (list, tuple)) else (s.dates,)
    out = []
    for a in articles:
        if s.topics and not set(s.topics) & set(a["topics"]):
            continue
        if a["technology"] not in s.techs or not s.get(f"src_{a['source']}", True):
            continue
        if query and query not in f"{a['title']} {a['summary']}".casefold():
            continue
        if picked:
            day = a["published"].astimezone(LOCAL_TZ).date() if a["published"] else None
            if not day or not picked[0] <= day <= picked[-1]:
                continue
        out.append(a)
    return out


def banner(message, i):
    if message in st.session_state.dismissed:
        return
    with st.container(key=f"banner_{i}"):
        left, right = st.columns([20, 1], vertical_alignment="center")
        left.text(message)
        right.button("×", key=f"dismiss_{i}", help="Dismiss",
                     on_click=st.session_state.dismissed.add, args=(message,))


def default_chart(items):
    counts = [sum(a["technology"] == t for a in items) for t in TECHS]
    return go.Figure(go.Bar(x=counts, y=TECHS, orientation="h",
                            marker_color=list(TECH_COLORS.values())))


def date_chart(items):
    days = pd.Series([a["published"].astimezone(LOCAL_TZ).date() for a in items if a["published"]])
    counts = days.value_counts().sort_index().tail(14)
    return go.Figure(go.Bar(x=list(counts.index), y=list(counts.values), marker_color="#14594A"))


def source_chart(items):
    counts = pd.Series([a["source"] for a in items]).value_counts()
    return go.Figure(go.Bar(x=list(counts.values), y=list(counts.index), orientation="h", marker_color="#14594A"))


def trends(items):
    """Articles per tool: last 7 days against the 7 days before."""
    rows = []
    for tech in TECHS:
        ages = [days_old(a) for a in items if a["technology"] == tech and a["published"]]
        now, before = sum(0 <= d < 7 for d in ages), sum(7 <= d < 14 for d in ages)
        rows.append({"Technology": tech, "Last 7 days": now, "Previous 7": before, "Change": now - before})
    return pd.DataFrame(rows)


def frequent_words(items, top=8):
    skip = {t.lower() for t in TECHS} | set("apache with from that this your what into about than over "
                                            "data stream streaming using how new for the and are".split())
    words = [w for a in items if days_old(a) is not None and days_old(a) < 7
             for w in set(re.findall(r"[a-z]{3,}", a["title"].lower())) if w not in skip]
    return list(pd.Series(words, dtype=str).value_counts().head(top).index)


def build_report(items) -> str:
    """Self-contained HTML digest of the last 7 days, ready to send as a newsletter."""
    esc = html.escape
    week = [a for a in items if days_old(a) is not None and days_old(a) < 7]
    parts = [f"<!doctype html><meta charset='utf-8'><title>StreamWatch report</title>"
             "<body style='font-family:system-ui;max-width:720px;margin:32px auto;padding:0 16px'>"
             f"<h1>StreamWatch weekly report</h1><p>{datetime.now(LOCAL_TZ):%d %B %Y}. "
             f"{len(week)} articles in the last 7 days.</p><h2>Trends</h2>",
             trends(items).to_html(index=False),
             f"<p>Frequent words: {esc(', '.join(frequent_words(items)) or 'none')}</p>"]
    for tech in TECHS:
        group = [a for a in week if a["technology"] == tech][:5]
        if group:
            parts.append(f"<h2>{tech}</h2><ul>")
            for a in group:
                link = str(a.get("link") or "")
                link = link if link.lower().startswith(("http://", "https://")) else "#"
                parts.append(f"<li><a href='{esc(link)}'>{esc(a['title'])}</a> "
                             f"({date_label(a['published']).split(',')[0]}, {esc(a['source'])})"
                             f"<br>{esc(summarize(a['summary']))}</li>")
            parts.append("</ul>")
    return "".join(parts)


def show_chart(func, fallback, items, horizontal):
    errors = []
    fig = member("src.stats", func, fallback, items, errors=errors)
    for message in errors:
        st.warning(message)
    fig.update_layout(height=260, margin=dict(l=0, r=0, t=8, b=0), showlegend=False,
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                      font=dict(family="Instrument Sans, system-ui, sans-serif", size=13, color="#14201C"))
    if horizontal:
        fig.update_yaxes(autorange="reversed", automargin=True)
    st.plotly_chart(fig, theme=None, config={"displayModeBar": False}, key=func)


# ---------- pages ----------
def dashboard():
    md('<div class="title">Overview</div>')
    items = FILTERED
    if items:
        alerts = sum(days_old(a) in (0, 1) and bool(matches(a)) for a in items)
        note = f" {alerts} of the new ones match your keywords." if alerts else ""
        md(f'<div class="lead">{summary_line(items)}{note}</div>')
    md(f'<div class="counts"><span><b>{len(items)}</b> articles</span>' + "".join(
        f'<span><i style="background:{c}"></i>{t} <b>{sum(a["technology"] == t for a in items)}</b></span>'
        for t, c in TECH_COLORS.items()) + "</div>")
    if not items:
        return empty_state()
    st.download_button("Download weekly report", build_report(items), "streamwatch_report.html", "text/html")
    by_tech, by_date, by_source, by_trend = st.tabs(["By technology", "Over time", "By source", "Trends"])
    with by_tech:
        show_chart("plot_by_technology", default_chart, items, True)
    with by_date:
        show_chart("plot_by_date", date_chart, items, False)
    with by_source:
        show_chart("plot_by_source", source_chart, items, True)
    with by_trend:
        st.dataframe(trends(items), hide_index=True)
        md(f'<div class="muted">Frequent words this week: {html.escape(", ".join(frequent_words(items)) or "none")}. '
           'Based only on the articles currently in the feeds.</div>')
    md('<div class="section">Latest across all technologies</div>')
    groups = {}
    for a in items[:9]:  # already sorted newest first
        groups.setdefault(day_group(a), []).append(a)
    for index, (label, group) in enumerate(groups.items()):
        md(f'<div class="day">{label}</div>')
        grid(group, lead=index == 0)


def articles_page():
    md('<div class="title">Articles</div>')
    tab = st.radio("Technology", ["All"] + TECHS, key="tab", horizontal=True, label_visibility="collapsed")
    only = st.toggle("Only articles matching my keywords", key="only")
    items = [a for a in FILTERED if tab in ("All", a["technology"]) and (not only or matches(a))]
    md(f'<div class="muted">{len(items)} article{"" if len(items) == 1 else "s"}</div>')
    if not items:
        return empty_state()
    s = st.session_state
    signature = (only, tab, s.search, str(s.topics), str(s.dates), tuple(sorted(s.techs)), len(items))
    if s.get("signature") != signature:
        s.signature, s.page = signature, 1
    pages = math.ceil(len(items) / PAGE_SIZE)
    s.page = min(s.page, pages)
    grid(items[(s.page - 1) * PAGE_SIZE: s.page * PAGE_SIZE])
    if pages > 1:
        prev, mid, nxt = st.columns([1, 3, 1])
        prev.button("Previous", disabled=s.page == 1, on_click=lambda: s.update(page=s.page - 1))
        mid.markdown(f'<div class="muted" style="text-align:center">Page {s.page} of {pages}</div>',
                     unsafe_allow_html=True)
        nxt.button("Next", disabled=s.page == pages, on_click=lambda: s.update(page=s.page + 1))


def comparisons():
    md('<div class="title">Comparisons</div>')
    errors = []
    table = member("src.compare", "get_comparison", comparison_fallback, errors=errors)
    if isinstance(table, pd.DataFrame):
        if "technology" in table.columns:
            table = table.set_index("technology")
        table = table.to_dict("index" if set(TOOLS) & set(table.index) else "dict")
    for message in errors:
        st.warning(message)
    esc = html.escape
    keys = list(dict.fromkeys(k for t in TOOLS for k in table.get(t, {})))
    head = "".join(f'<th style="--c:{TECH_COLORS[t]}">{t}</th>' for t in TOOLS)
    body = "".join(f"<tr><th>{esc(str(k))}</th>" + "".join(
        f"<td>{esc(str(table.get(t, {}).get(k, '')))}</td>" for t in TOOLS) + "</tr>" for k in keys)
    md('<div class="muted">No cost or throughput figures are listed here. See the Benchmarks topic for published tests.</div>')
    md(f'<div class="wrap"><table class="cmp"><thead><tr><th></th>{head}</tr></thead><tbody>{body}</tbody></table></div>')


# ---------- app ----------
md(CSS + DOTS)
st.session_state.setdefault("search", "")
st.session_state.setdefault("techs", set(TECHS))
st.session_state.setdefault("dates", ())
st.session_state.setdefault("topics", [])
st.session_state.setdefault("tab", "All")
st.session_state.setdefault("dismissed", set())
if "keywords" not in st.session_state:
    st.session_state.keywords = saved_keywords()
st.session_state.only = st.session_state.get("only", False)
# Keep the tab selection when another page is open.
st.session_state.tab = st.session_state.tab

PAGES = [st.Page(dashboard, title="Dashboard", default=True),
         st.Page(articles_page, title="Articles", url_path="articles"),
         st.Page(comparisons, title="Comparisons", url_path="comparisons")]
current = st.navigation(PAGES, position="hidden")

loading = st.empty()
loading.markdown(CSS + '<div class="skel"></div>' * 4,
                 unsafe_allow_html=True)
ARTICLES, HEALTH, ERRORS, DEMO, UPDATED = load()
loading.empty()

for article in ARTICLES:  # every article source gets a checkbox, even without a health entry
    HEALTH.setdefault(article["source"], "ok")
render_sidebar(HEALTH, UPDATED)

failed = [name for name, status in HEALTH.items() if status == "failed"]
messages = list(dict.fromkeys(ERRORS)) + ([f"Feeds that could not be loaded: {', '.join(sorted(failed))}"] if failed else [])
if DEMO:
    messages.append("Showing sample articles. Live feeds aren't connected yet.")
for index, message in enumerate(messages):
    banner(message, index)

FILTERED = apply_filters(ARTICLES)
current.run()

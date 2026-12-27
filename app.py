"""StreamWatch · Project 09 technology watch. Run with streamlit run app.py."""
import logging
import math
import os
from datetime import datetime

import pandas as pd
import streamlit as st

from src import alerts, analysis, guide, benchmark, compare, engine_watch, evidence, fetch, health, keywords, presentation as ui, process, stats

st.set_page_config(page_title="StreamWatch | Real-time streaming", page_icon=str(ui.ASSETS / "streamwatch-mark.png"), layout="wide",
                   initial_sidebar_state="expanded")
CSS = (ui.ASSETS / "dashboard.css").read_text(encoding="utf-8") + "\n" + ui.asset_styles()
st.html(f"<style>{CSS}</style>")


def render(markup):
    st.html(markup)


def sample():
    """Clearly labeled offline examples, with dates relative to the current session."""
    now = pd.Timestamp.now(tz="UTC")
    titles = {
        "Kafka": ["Kafka event logs and partition design", "Kafka without ZooKeeper: KRaft overview",
                  "Kafka throughput benchmark considerations", "Kafka consumers and replay patterns"],
        "Flink": ["Flink SQL for continuous queries", "Flink checkpoints and recovery",
                  "Flink streaming latency benchmarks", "Flink event-time windows explained"],
        "Redpanda": ["Redpanda architecture for event streaming", "Redpanda and Kafka API compatibility",
                     "Redpanda throughput benchmark considerations", "Redpanda recovery and replication"],
        "RisingWave": ["RisingWave streaming SQL and materialized views", "RisingWave lakehouse ingestion",
                       "RisingWave query latency patterns", "RisingWave continuous data processing"],
        "Iceberg": ["Iceberg REST catalog and decoupled storage", "Iceberg table snapshots explained",
                    "Iceberg lakehouse ingestion patterns", "Iceberg schema evolution overview"],
        "Bytewax": ["Bytewax Python stream processing patterns", "Bytewax stateful dataflows",
                    "Bytewax recovery and fault tolerance", "Bytewax streaming pipeline design"],
    }
    examples = [{"title": f"{name}: {title}", "link": "", "summary": "Illustrative learning example for the offline dashboard. This is not a news article.",
             "source": f"Sample {name}", "technology": name, "published": now - pd.Timedelta(hours=3 * i + 1)}
            for i in range(4) for name, examples in titles.items() for title in [examples[i]]]
    for engine in ("Arroyo", "Pathway"):
        examples.append({"title": f"{engine}: illustrative release example", "link": "",
                         "summary": "Offline example, not a real release announcement.",
                         "source": f"GitHub releases: {engine}", "technology": "General",
                         "published": now - pd.Timedelta(hours=2)})
    return examples


@st.cache_data(ttl=300, show_spinner="Collecting articles…")
def load(demo=False):
    try:
        if demo:
            raw, status = sample(), {"demo": True}
        else:
            raw, status = fetch.collect_articles()
    except Exception as exc:
        logging.warning("Collection failed: %s", exc)
        raw, status = [], {"error": str(exc), "history_only": True}
    return analysis.prepare(raw), datetime.now(), status


@st.cache_data(ttl=300, show_spinner="Checking feeds…")
def feed_health():
    return health.check_feeds()


def reset():
    st.session_state.update(query="", techs=[], topics=[], sources=[], dates=())


def nothing():
    st.info("No articles match these filters.")
    st.button("Reset filters", on_click=reset)


def show(rows):
    cards = []
    for row in rows.to_dict("records"):
        hits = keywords.matches(f"{row['title']} {row['summary']}", st.session_state.keywords)
        row["summary"] = analysis.summarize(row["summary"])
        cards.append(ui.signal_card(row, hits, alerts.is_new(row)))
    if cards:
        render(f'<div class="sw-list">{"".join(cards)}</div>')


def chart_style(figure, height=310):
    figure.update_layout(height=height, margin=dict(l=12, r=16, t=12, b=20),
                         paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                         font=dict(family="IBM Plex Sans, sans-serif", color="#454b49", size=12),
                         showlegend=False)
    figure.update_xaxes(gridcolor="#e8e8e4", zeroline=False)
    figure.update_yaxes(gridcolor="#e8e8e4", zeroline=False)
    return figure


def overview():
    render(ui.header("Overview", "Tools, research and releases in stream processing and decoupled storage."))
    df = VIEW
    fresh = df["published"].map(lambda when: alerts.is_new({"published": when})).astype(bool)
    hits = sum(bool(keywords.matches(f"{a.title} {a.summary}", st.session_state.keywords))
               for a in df[fresh].itertuples())
    render(ui.metrics([
        ("Articles", len(df), "In current view"),
        ("New in 24h", int(fresh.sum()), "Published recently"),
        ("Keyword matches", hits, "New matches in 24h"),
        ("Sources", int(df["source"].nunique()), "Represented in view"),
    ]))
    if df.empty:
        return nothing()
    render(ui.section("Recent event log", "Each block is one article. The newest is on the right."))
    render(ui.log_strip(df["technology"], stats.TECH_COLORS))
    render(ui.section("Coverage and activity"))
    records = df.to_dict("records")
    left, right = st.columns([1, 1], gap="medium")
    with left.container(border=True):
        st.subheader("Technology coverage")
        st.caption("Articles by primary technology")
        fig = chart_style(stats.plot_by_technology(records))
        fig.update_yaxes(autorange="reversed", automargin=True)
        st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})
    with right.container(border=True):
        st.subheader("Publication activity")
        st.caption("Recent publication dates in the current view")
        fig = chart_style(stats.plot_by_date(records))
        fig.update_traces(marker_color="#6d28d9")
        st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})
    with st.expander("More analytics"):
        source_tab, trend_tab, topic_tab = st.tabs(["Sources", "Weekly trends", "Topics"])
        fig = chart_style(stats.plot_by_source(records), max(300, 25 * df["source"].nunique()))
        fig.update_yaxes(autorange="reversed", automargin=True)
        source_tab.plotly_chart(fig, width="stretch", config={"displayModeBar": False})
        trend_tab.dataframe(analysis.trends(df), hide_index=True, width="stretch")
        topic_counts = [(topic, int(df["topics"].map(lambda values: topic in values).sum()))
                        for topic in analysis.TOPICS]
        topic_tab.dataframe(pd.DataFrame(topic_counts, columns=["Topic", "Articles"]),
                            hide_index=True, width="stretch")
    render(ui.section("Latest signals", "Recent articles and releases from the selected sources."))
    show(df.head(5))
    st.download_button("Download weekly report", analysis.build_report(df, include_engine_alerts=not demo_mode), "streamwatch_report.html", "text/html")


def articles():
    render(ui.header("Article library", "Search and review the collected technology watch."))
    df = VIEW
    col1, col2 = st.columns([2, 1])
    with col1:
        only = st.toggle("Only keyword matches", key="only")
    with col2:
        order = st.selectbox("Sort by", ["newest", "oldest", "technology", "source", "title"])
    if only and not df.empty:
        df = df[df.apply(lambda a: bool(keywords.matches(f"{a.title} {a.summary}", st.session_state.keywords)), axis=1)]
    if df.empty:
        return nothing()
    df = process.sort_articles(df, order)
    pages = math.ceil(len(df) / 20)
    page_number = st.number_input(f"Page (of {pages})", 1, pages, 1, key=f"page_{pages}") if pages > 1 else 1
    st.caption(f"{len(df)} articles")
    show(df.iloc[(page_number - 1) * 20: page_number * 20])
    st.download_button("Export filtered articles", df.drop(columns=["topics", "technologies"]).to_csv(index=False),
                       "streamwatch_articles.csv", "text/csv")


def architecture():
    render(ui.header("Architecture guide", "Explore how the components of a streaming lakehouse fit together."))
    render(ui.diagram())
    stages = [
        ("01 · Ingest", "Capture events in a durable, partitioned log. Kafka and Redpanda expose event-streaming interfaces."),
        ("02 · Process", "Apply stateful transformations or continuous SQL. Flink, RisingWave and Bytewax cover different processing needs."),
        ("03 · Store", "Write analytical tables to object storage using an open table format such as Iceberg or Delta Lake."),
        ("04 · Query", "Independent compute reads table metadata and data files. Catalogs coordinate table discovery and commits."),
    ]
    for col, (title, text) in zip(st.columns(4), stages):
        with col.container(border=True):
            st.markdown(f"**{title}**")
            st.write(text)
    render(ui.section("Technology atlas", "Illustrations represent the role of each technology in the ecosystem."))
    cols = st.columns(3)
    for i, name in enumerate(ui.TECH):
        with cols[i % 3]:
            render(ui.tech_card(name))
    render(ui.section("Technical references", "Primary documentation for the architecture and recovery mechanisms."))
    for title, url, description in evidence.REFERENCES:
        st.markdown(f"[{title}]({url}) · {description}")
    render(ui.section("Watch themes", "Topics used to classify articles automatically."))
    for topic, description in {
        "Streaming SQL": "Continuous queries, streaming databases and materialized views.",
        "Lakehouse ingestion": "Direct writes, open table formats and catalog integration.",
        "Benchmarks": "Throughput, latency, operational cost and failure recovery.",
        "New engines": "Emerging Python and Rust stream-processing frameworks.",
        "Storage decoupling": "Independent compute and storage, object stores, and catalog services.",
    }.items():
        with st.expander(topic):
            st.write(description)


def benchmark_evidence():
    render(ui.header("Published benchmark evidence", "Source-linked studies with their original test conditions."))
    records = evidence.studies()
    study = records[st.selectbox("Study", range(len(records)), format_func=lambda i: records[i]["title"])]
    st.caption(f"{study['publisher']} · {study['date']} · {study['type']}")
    st.write(study["method"])
    st.link_button("Read the original study", study["url"])
    st.info(study["limitations"])
    table = evidence.measurements(study)
    if table.empty:
        st.caption("This record contains a qualitative study summary. No normalized measurements are plotted.")
        return
    st.dataframe(table, hide_index=True, width="stretch")
    options = [m for m in ["P99.9 E2E (ms)", "Target write (GB/s)", "Modeled instances (USD/hour)",
                           "P99.9 checkpoint (s)", "Offered input (events/s)"]
               if m in table and table[m].notna().any()]
    if {"Recovery min (s)", "Recovery max (s)"} <= set(table.columns):
        options.insert(0, "Recovery range (s)")
    metric = st.selectbox("Metric to visualize", options)
    fig = evidence.chart(study, metric)
    if fig is not None:
        st.plotly_chart(chart_style(fig, 260), width="stretch", config={"displayModeBar": False})
    st.caption("Target and offered rates describe test load. Modeled instance cost is an estimate, not a published total cost.")
    st.download_button("Export study evidence", table.to_csv(index=False), "benchmark_evidence.csv", "text/csv")


def benchmarks():
    benchmark_evidence()
    st.divider()
    render(ui.section("Infrastructure calculator", "Compare two configurations using measurements from your own tests."))
    render('<div class="sw-note">Enter values collected under the same workload and test duration. The calculator estimates cost per million events from sustained throughput and hourly cost.</div>')
    results = []
    for col, default_name, key in zip(st.columns(2), ["Configuration A", "Configuration B"], ["a", "b"]):
        with col.container(border=True):
            name = st.text_input("Configuration name", default_name, key=f"name_{key}")
            rate = st.number_input("Sustained throughput (events/s)", min_value=1, value=10000 if key == "a" else 15000,
                                   step=1000, key=f"rate_{key}")
            cost = st.number_input("Infrastructure cost (USD/hour)", min_value=0.0, value=4.0 if key == "a" else 6.0,
                                   step=0.5, key=f"cost_{key}")
            latency = st.number_input("P95 latency (ms)", min_value=0.0, value=100.0 if key == "a" else 80.0,
                                      step=10.0, key=f"latency_{key}")
            recovery = st.number_input("Recovery time (seconds)", min_value=0.0, value=30.0 if key == "a" else 25.0,
                                       step=5.0, key=f"recovery_{key}")
            results.append(benchmark.measurement(name, rate, cost, latency, recovery))
    render(ui.section("Comparison results", "Default inputs are illustrative. Replace them with measured values."))
    table = pd.DataFrame(results)
    st.dataframe(table, hide_index=True, width="stretch",
                 column_config={"Cost / million events (USD)": st.column_config.NumberColumn(format="$%.4f")})
    fig = benchmark.cost_chart(results)
    st.plotly_chart(chart_style(fig, 280), width="stretch", config={"displayModeBar": False})
    st.download_button("Download benchmark CSV", table.to_csv(index=False), "streamwatch_benchmark.csv", "text/csv")


def comparisons():
    render(ui.header("Technology comparison", "Compare roles, interfaces and operational characteristics."))
    selected = st.multiselect("Technologies to compare", compare.TECHNOLOGIES, default=compare.TECHNOLOGIES)
    st.dataframe(compare.get_comparison_table(selected), width="stretch")
    st.caption(f"Static reference table, last checked {compare.LAST_CHECKED}. Verify version-specific details before deployment.")


def engine_alerts():
    render(ui.header("Emerging-engine watch", "Track official releases and possible new Python or Rust stream engines."))
    days = st.selectbox("Release window", [7, 30, 90], index=1, format_func=lambda n: f"Last {n} days")
    found = engine_watch.detect(VIEW, days)
    seen = st.session_state.setdefault("read_engine_alerts", set())
    unread = sum(row["alert_id"] not in seen for row in found)
    st.caption(f"{len(found)} signals · {unread} unread in this session")
    only_unread = st.toggle("Unread only")
    if found and st.button("Mark all as read"):
        seen.update(row["alert_id"] for row in found)
        st.rerun()
    if not found:
        st.info("No matching releases or candidates in this view. Try a longer window or clear sidebar filters.")
    for row in found:
        key = row["alert_id"]
        if only_unread and key in seen:
            continue
        with st.container(border=True):
            kind = "Illustrative release" if demo_mode and row["kind"] == "Official release" else row["kind"]
            st.caption(f"{row['engine']} · {kind} · {'Read' if key in seen else 'Unread'}")
            show(pd.DataFrame([row]))
            if key not in seen and st.button("Mark as read", key=f"read_{key}"):
                seen.add(key)
                st.rerun()
    st.caption("Official releases come from configured project release feeds. Discovery candidates use text matching and need review. Read status lasts for this session.")


def alert_center():
    render(ui.header("Alert center", "Recent articles matching your followed keywords."))
    st.caption("Matches are evaluated when feeds are refreshed. Email delivery is available through the scheduled report.")
    days = st.selectbox("Alert window", [1, 7, 30], index=1, format_func=lambda n: f"Last {n} days")
    df = process.recent_articles(VIEW, days)
    matched = df[df.apply(lambda a: bool(keywords.matches(f"{a.title} {a.summary}", st.session_state.keywords)), axis=1)] if not df.empty else df
    if matched.empty:
        st.info("No keyword matches in the current view. Adjust your followed keywords or filters.")
    else:
        st.caption(f"{len(matched)} matching articles")
        show(matched.head(30))


def sources():
    render(ui.header("Source health", "Check the availability of configured RSS and Atom feeds."))
    if demo_mode:
        return st.info("Feed checks are switched off in offline mode.")
    table = feed_health()
    st.metric("Feeds working", f"{int(table['ok'].sum())} of {len(table)}")
    st.dataframe(table[["name", "ok", "http_status", "entries", "error", "url"]], hide_index=True, width="stretch",
                 column_config={"url": st.column_config.LinkColumn("Feed URL")})
    st.caption("The Kafka blog is read by web scraping and is not listed here.")


st.session_state.setdefault("keywords", keywords.load())
st.logo(str(ui.ASSETS / "wordmark.svg"), size="large")
page = st.navigation({
    "Monitor": [
        st.Page(overview, title="Overview", default=True, icon=":material/dashboard:"),
        st.Page(articles, title="Articles", icon=":material/article:"),
        st.Page(alert_center, title="Alerts", icon=":material/notifications:"),
        st.Page(engine_alerts, title="Engine watch", icon=":material/radar:"),
    ],
    "Research": [
        st.Page(benchmarks, title="Benchmarks", icon=":material/speed:"),
        st.Page(comparisons, title="Comparisons", icon=":material/compare:"),
        st.Page(architecture, title="Architecture", icon=":material/account_tree:"),
    ],
    "Help": [
        st.Page(guide.render, title="How it works", url_path="guide", icon=":material/help:"),
    ],
    "System": [
        st.Page(sources, title="Sources", icon=":material/dns:"),
    ],
}, expanded=True)

with st.sidebar:
    demo_mode = st.toggle("Offline preview", value=bool(os.environ.get("STREAMWATCH_OFFLINE")),
                          help="Use clearly labeled illustrative examples without connecting to feeds.")
data, updated, load_error = load(demo_mode)
with st.sidebar:
    st.subheader("Filters")
    query = st.text_input("Search", key="query", placeholder="Search titles and summaries")
    techs = st.multiselect("Technologies", list(ui.TECH) + ["General"], key="techs", placeholder="All technologies")
    topics = st.multiselect("Topics", list(analysis.TOPICS), key="topics", placeholder="All topics")
    picked = st.multiselect("Sources", process.list_sources(data), key="sources", placeholder="All sources")
    dates = st.date_input("Date range", value=(), key="dates")
    st.divider()
    st.subheader("Your watch")
    options = list(dict.fromkeys(st.session_state.keywords + ["release", "security", "performance"]))
    st.multiselect("Followed keywords", options, key="keywords", accept_new_options=True,
                   on_change=lambda: keywords.save(st.session_state.keywords))
    st.button("Refresh feeds", type="primary", width="stretch",
              on_click=lambda: (load.clear(), feed_health.clear()))
    st.button("Clear filters", width="stretch", on_click=reset)
    st.caption(f"Last checked {updated:%H:%M}")
    if not demo_mode and not load_error.get("history_only") and "sources_checked" in load_error:
        st.caption(f"Sources returning articles: {load_error['sources_with_items']} / {load_error['sources_checked']}")
    with st.popover("Give feedback"), st.form("feedback", clear_on_submit=True):
        rating = st.slider("How useful is StreamWatch?", 1, 5, 4)
        comment = st.text_area("What should change?")
        if st.form_submit_button("Save feedback"):
            target = keywords.FILE.with_name("feedback.csv")
            target.parent.mkdir(exist_ok=True)
            pd.DataFrame([{"time": datetime.now(), "rating": rating, "comment": comment}]).to_csv(
                target, mode="a", header=not target.exists(), index=False)
            st.success("Feedback saved.")

VIEW = process.search_articles(data, query)
VIEW = process.filter_articles(VIEW, start=dates[0] if dates else None, end=dates[-1] if dates else None)
if techs:
    VIEW = VIEW[VIEW.apply(lambda row: row["technology"] in techs or bool(set(row["technologies"]) & set(techs)), axis=1).astype(bool)]
if picked:
    VIEW = VIEW[VIEW["source"].isin(picked)]
if topics:
    VIEW = VIEW[VIEW["topics"].map(lambda found: bool(set(found) & set(topics))).astype(bool)]
if demo_mode:
    st.info("Offline preview · Illustrative examples, not live news.", icon=":material/info:")
elif data.empty:
    st.warning("No articles could be collected. Check your connection and refresh feeds.")
elif load_error.get("history_only"):
    st.warning("No sources returned articles on the last check. Showing saved history; alerts may be stale.")
page.run()

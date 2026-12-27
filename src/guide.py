"""In-app guide: how to use StreamWatch and how it runs."""
from datetime import datetime

import streamlit as st

from . import fetch, presentation as ui

FLOW = """digraph {
rankdir=LR; bgcolor="transparent";
node [shape=box style="rounded,filled" fontname="sans-serif" fontsize=11 fontcolor="white" penwidth=0 margin="0.18,0.1"];
edge [color="#8a8f8d" fontname="sans-serif" fontsize=10];
feeds [label="RSS / Atom feeds\\nand Kafka blog" fillcolor="#b45309"];
collector [label="Collector\\nworker.py" fillcolor="#6d28d9"];
store [label="Storage\\ndata/history.json" fillcolor="#475569"];
web [label="Web app\\nStreamlit :8501" fillcolor="#0f766e"];
you [label="Your browser" fillcolor="#be185d"];
mail [label="Email report\\n(optional)" fillcolor="#be185d"];
feeds -> collector [label="collects"]; collector -> store [label="saves"];
feeds -> web [label="live refresh"]; store -> web [label="history"];
web -> you; collector -> mail [label="daily"];
}"""


def render():
    st.html(ui.header("How StreamWatch works", "Your daily routine, and what runs behind the screen."))
    st.html(ui.section("Use it in four steps"))
    st.html(ui.steps([
        ("Follow keywords", "In the sidebar under Your watch, add the words you care about, such as security or latency."),
        ("Read the Overview", "Check what is new in the last 24 hours and which technologies are active."),
        ("Narrow down", "Open Articles, then filter by technology, topic, source or date. Export to CSV if needed."),
        ("Decide", "Use Alerts and Engine watch for changes, then Benchmarks and Comparisons to evaluate tools."),
    ]))
    st.html(ui.section("How the data moves", "Turn Offline preview off to see live articles."))
    st.graphviz_chart(FLOW, width="stretch")
    st.html(ui.section("Services"))
    st.table([
        {"Service": "Web app", "Role": "Shows the dashboard", "Runs": "Always, port 8501"},
        {"Service": "Collector", "Role": "Saves new articles and builds the daily report", "Runs": "Every 30 minutes by default"},
        {"Service": "Storage", "Role": "Keeps up to 180 days of history in data/", "Runs": "Files on the server"},
        {"Service": "Email", "Role": "Sends the report", "Runs": "Daily, only if SMTP is set in .env"},
    ])
    st.html(ui.section("Server status"))
    if fetch.HISTORY_FILE.exists():
        saved = datetime.fromtimestamp(fetch.HISTORY_FILE.stat().st_mtime)
        st.success(f"{len(fetch.load_history())} articles in history. Last saved {saved:%d %b %Y at %H:%M} (server time).")
    else:
        st.warning("No history yet. Start the collector or load the app with Offline preview off.")
    st.html(ui.section("Start it on a server"))
    st.code("cp .env.example .env\ndocker compose up -d --build\ndocker compose logs -f collector", language="bash")
    st.caption("The app listens only on the server itself. It has no login, so add one through a reverse proxy before making it public.")

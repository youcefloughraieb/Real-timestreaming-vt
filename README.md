# StreamWatch

A technology watch dashboard for **Project 9 · Real-Time Stream Processing & Decoupled Storage**.

StreamWatch collects RSS/Atom articles and releases, classifies them by technology and topic, and presents trends, keyword alerts and downloadable reports. It covers Kafka, Flink, Redpanda, RisingWave, Apache Iceberg and Bytewax, with watch themes for streaming SQL, lakehouse ingestion, benchmarks, emerging engines and storage decoupling.

## Run locally

Use Python 3.10 or later. From this folder, run

```bash
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

Open the address printed by Streamlit. Internet access is needed for live feeds. Use the **Offline preview** toggle in the sidebar for illustrative examples without network access. These examples are not live news.

## Explore

- **Overview** shows filtered article counts, publication activity, technology coverage, trends and a weekly HTML report.
- **Articles** supports search, filters, sorting, keyword matching and CSV export.
- **Architecture** explains ingestion, processing, storage and querying with original local illustrations.
- **Benchmarks** includes a source-linked evidence library for Redpanda/Kafka, RisingWave/Flink and Flink checkpoint recovery. Studies retain their workload, versions, limitations and missing metrics. The Redpanda instance cost is a modeled subtotal using historical rates and an explicit same-instance assumption. It excludes clients, network, storage and labor. Results from different studies are not directly comparable.
- The benchmark calculator compares two configurations using your own throughput, hourly cost, latency and recovery measurements. Defaults are illustrative. Cost per million events equals hourly cost × 1,000,000 ÷ (events per second × 3,600). The calculator does not run infrastructure tests.
- **Engine watch** tracks releases from the configured Bytewax, Arroyo, Pathway and Fluvio feeds and flags possible new Python/Rust streaming engines for review. Read status lasts for the current browser session. Sidebar filters also apply to this view.
- **Comparisons** shows a static reference table. Check the relevant product documentation for current versions and deployment details.
- **Alerts** lists recent articles matching followed keywords. Results update when feeds refresh.
- **Sources** checks RSS/Atom availability. Edit `data/feeds.json` to maintain the feed list.

## Scheduled reports

Run `python automate.py` to collect articles and save an HTML report in `reports/`. Email is sent only when `STREAMWATCH_SMTP_HOST` and `STREAMWATCH_TO` are configured. Optional variables are `STREAMWATCH_SMTP_PORT` (default 587), `STREAMWATCH_SMTP_USER` and `STREAMWATCH_SMTP_PASSWORD`. Keep credentials in environment variables or repository secrets.

Weekly reports include recent engine-watch signals. Scheduled runs skip email if no sources return articles, preventing a stale-history notification.

The included GitHub Actions workflow runs daily at 08:00 Algiers time and supports manual runs. Configure repository secrets before enabling email delivery. A local scheduler can also run the same command.

## Project structure

| Path | Purpose |
| --- | --- |
| `app.py` | Dashboard and navigation |
| `assets/` | Editable SVG artwork, PNG renderings, brand mark and dashboard styles |
| `src/fetch.py`, `data/feeds.json` | Collection and feed configuration |
| `src/process.py`, `src/analysis.py` | Cleaning, classification, summaries and reports |
| `src/stats.py`, `src/benchmark.py` | Charts and benchmark calculations |
| `src/evidence.py`, `data/benchmark_evidence.json` | Curated studies, source links and measurement ranges |
| `src/engine_watch.py` | Release alerts and discovery candidates |
| `src/keywords.py`, `src/alerts.py` | Keyword preferences and recent-item checks |
| `src/compare.py`, `src/health.py` | Technology reference and feed checks |
| `automate.py` | Scheduled report and optional email |

## Validation

```bash
python -m pytest -q
python tests/smoke.py
```

The smoke test uses offline examples. Live feed availability depends on the network and publishers. Local history, followed keywords and feedback are stored under `data/` and are shared by users of the same instance. Cloud filesystems may be ephemeral.

## Visual assets

The logo and system diagrams are static, locally bundled artwork. SVG sources and matching PNG files are in `assets/`. If you edit an SVG, regenerate its PNG at twice the source size before running the app. The dashboard uses the PNG files for consistent rendering in Streamlit.

## Evidence sources

The evidence library is maintained in `data/benchmark_evidence.json`. Its source links point to the original studies. Vendor results are labeled and their limitations are shown in the app. Missing values are left blank. The Flink study reports recovery ranges with local recovery disabled, and its input rate is offered load.

- [Redpanda and Kafka with KRaft](https://www.redpanda.com/blog/kafka-kraft-vs-redpanda-performance-2023)
- [RisingWave and Flink Nexmark comparison](https://risingwave.com/blog/the-preview-of-stream-processing-performance-report-apache-flink-and-risingwave-comparison/)
- [Apache Flink checkpoint benchmark](https://flink.apache.org/2022/05/30/improving-speed-and-stability-of-checkpointing-with-generic-log-based-incremental-checkpoints/)

Live release feeds depend on publisher availability. Collection status reports how many sources returned articles. If none do, the dashboard labels saved history as stale. Refresh feeds to check again.

## Run on a server

Requires Docker with Compose.

```bash
cp .env.example .env
docker compose up -d --build
```

This starts the web app and the background collector. The app listens on `127.0.0.1:8501`. It has no login, so put a reverse proxy with HTTPS and authentication in front of it before exposing it. Stop with `docker compose down`; history stays in `data/`.

# StreamWatch

StreamWatch is a Streamlit dashboard for following news about data streaming technologies: Kafka, Flink, Redpanda, RisingWave, Iceberg and Bytewax.

> **Status: work in progress.** The interface is in place. Some team modules may still be missing, and the app uses built-in fallbacks in their place.

## Features

- **Dashboard:** article counts, charts by technology, date and source, weekly trends and the latest articles.
- **Articles:** the full list, 20 per page, with an option to show only your followed keywords.
- **Comparisons:** a side-by-side table of the six technologies.
- **Filters:** text search, date range, technology, topic and source.
- **Followed keywords:** matching articles are highlighted, and your keywords are saved.
- **Alerts:** recent announcements about new Python or Rust stream engines are flagged.
- **Weekly report:** downloadable as an HTML file.
- **Feedback form:** responses are saved locally.

## Requirements

- Python 3.9 or later
- Streamlit 1.45 or later

## Installation

```bash
pip install "streamlit>=1.45" pandas plotly feedparser requests
```

## Run

```bash
streamlit run app.py
```

The app usually opens at `http://localhost:8501`. Start it with `streamlit run`, not `python app.py`.

## Project structure

```
your-project/
├── app.py
├── .streamlit/
│   └── config.toml
├── data/
│   ├── feeds.json
│   ├── followed.json
│   └── feedback.csv
└── src/
    ├── fetch.py
    ├── process.py
    ├── health.py
    ├── alerts.py
    ├── stats.py
    └── compare.py
```

Everything in `data/` is optional. `followed.json` and `feedback.csv` are created by the app.

## Team modules

| Module | Function | Role | Fallback in `app.py` |
|---|---|---|---|
| `src/fetch.py` | `fetch_articles()` | Collects articles | Reads RSS feeds, or shows sample articles |
| `src/process.py` | `process_articles(list)` | Adds the `technology` field | Detects the technology from the text |
| `src/health.py` | `check_feeds()` | Returns `ok`, `slow` or `failed` per source | Uses the RSS collection results |
| `src/alerts.py` | `is_new(article)` | Marks new articles | Published in the last 24 hours |
| `src/stats.py` | `plot_by_technology`, `plot_by_date`, `plot_by_source` | Builds the Plotly charts | Built-in bar charts |
| `src/compare.py` | `get_comparison()` | Provides the comparison data | Built-in table |

## Feeds

Without `data/feeds.json`, the app searches Google News RSS. To use your own feeds, create the file like this:

```json
[
  { "name": "Example feed", "url": "https://example.com/rss", "technology": "Kafka" }
]
```

## Offline mode

Set `STREAMWATCH_OFFLINE=1` to skip the built-in RSS collection and show sample articles.

```bash
# Linux and macOS
STREAMWATCH_OFFLINE=1 streamlit run app.py
```

```powershell
# Windows PowerShell
$env:STREAMWATCH_OFFLINE=1; streamlit run app.py
```

## Remaining work

- [ ] Complete and connect the team modules
- [ ] Test with live feeds
- [ ] Add team member names and roles

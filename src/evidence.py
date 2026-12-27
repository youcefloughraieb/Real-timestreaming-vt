"""Curated, attributed benchmark records. Missing values remain unknown."""
import json
from pathlib import Path

import pandas as pd

FILE = Path(__file__).resolve().parent.parent / "data" / "benchmark_evidence.json"

REFERENCES = [
    ("Flink checkpoint recovery", "https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/",
     "Checkpoint and replay behavior; no recovery duration is claimed."),
    ("Iceberg writes from Flink", "https://iceberg.apache.org/docs/latest/flink-writes/",
     "Streaming append and sink configuration reference."),
    ("Delta streaming writes", "https://docs.delta.io/delta-streaming/",
     "Structured Streaming integration and table writes."),
]


def studies(path=FILE):
    records = json.loads(Path(path).read_text(encoding="utf-8"))
    for record in records:
        if not record["url"].startswith("https://"):
            raise ValueError("Evidence must link to an HTTPS source")
    return records


def measurements(study):
    rows = []
    for raw in study["rows"]:
        row = dict(raw)
        rate = row.get("instance_usd_hour")
        nodes = row.get("brokers", 0) + row.get("controllers", 0)
        if rate is not None:
            row["modeled_instance_usd_hour"] = round(rate * nodes, 4)
        rows.append(row)
    return pd.DataFrame(rows).rename(columns={
        "configuration": "Configuration", "brokers": "Brokers", "controllers": "Controllers",
        "target_write_gb_s": "Target write (GB/s)", "p999_ms": "P99.9 E2E (ms)",
        "instance_usd_hour": "Historical USD / node-hour", "recovery_s": "Recovery (s)",
        "modeled_instance_usd_hour": "Modeled instances (USD/hour)",
        "input_events_s": "Offered input (events/s)", "recovery_min_s": "Recovery min (s)",
        "recovery_max_s": "Recovery max (s)", "checkpoint_p999_s": "P99.9 checkpoint (s)",
    })


def chart(study, metric):
    import plotly.graph_objects as go
    table = measurements(study)
    if metric == "Recovery range (s)" and {"Recovery min (s)", "Recovery max (s)"} <= set(table.columns):
        fig = go.Figure()
        for i, row in table.iterrows():
            fig.add_trace(go.Scatter(x=[row["Recovery min (s)"], row["Recovery max (s)"]],
                                     y=[row["Configuration"]] * 2, mode="lines+markers",
                                     line=dict(width=5, color=["#14594a", "#b7791f"][i % 2]),
                                     marker=dict(size=9), name=row["Configuration"]))
        return fig.update_layout(xaxis_title="Recovery time (seconds)")
    if metric not in table or table[metric].isna().all():
        return None
    return go.Figure(go.Bar(x=table["Configuration"], y=table[metric],
                            marker_color=["#14594a", "#b7791f"][:len(table)])).update_layout(yaxis_title=metric)

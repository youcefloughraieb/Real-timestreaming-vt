"""Transparent, unit-based calculations for user-provided benchmark measurements."""
import plotly.graph_objects as go


def measurement(name, rate, hourly_cost, latency_ms, recovery_s):
    if rate <= 0 or min(hourly_cost, latency_ms, recovery_s) < 0:
        raise ValueError("Throughput must be positive and measurements nonnegative.")
    return {"Configuration": name.strip() or "Unnamed", "Events/s": rate,
            "USD/hour": hourly_cost, "P95 latency (ms)": latency_ms,
            "Recovery (s)": recovery_s,
            "Cost / million events (USD)": hourly_cost * 1_000_000 / (rate * 3600)}


def cost_chart(results):
    return go.Figure(go.Bar(x=[r["Configuration"] for r in results],
                            y=[r["Cost / million events (USD)"] for r in results],
                            marker_color=["#14594a", "#b7791f"],
                            texttemplate="$%{y:.4f}", textposition="auto")).update_layout(
                                yaxis_title="USD per million events")

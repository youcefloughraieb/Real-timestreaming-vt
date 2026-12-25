"""Tableau comparatif Kafka / Flink / Redpanda / RisingWave (M6)."""
import pandas as pd

# Informations vérifiées à cette date ; à actualiser avant la présentation.
LAST_CHECKED = "2026-12-25"

_ROWS = [
    # (critère, Kafka, Flink, Redpanda, RisingWave)
    ("Category", "Event streaming platform", "Stream processing engine",
     "Kafka-compatible streaming platform", "Streaming database"),
    ("Main use", "Durable event log, pub/sub", "Stateful real-time computation",
     "Drop-in alternative to Kafka brokers", "Continuously updated SQL views"),
    ("Written in", "Java / Scala", "Java", "C++", "Rust"),
    ("License", "Apache 2.0", "Apache 2.0",
     "BSL (core); paid Enterprise features", "Apache 2.0"),
    ("Main interface", "Kafka API, Kafka Streams", "DataStream API, Table API, SQL",
     "Kafka API", "PostgreSQL-compatible SQL"),
    ("Stores data", "Yes (distributed log)", "Processing state only",
     "Yes (distributed log)", "Yes (tables and materialized views)"),
    ("Recent version", "4.4.0", "2.4.0", "26.3.1", "3.x"),
]

TECHNOLOGIES = ["Kafka", "Flink", "Redpanda", "RisingWave"]


def get_comparison_table(technologies=None):
    """Retourne le comparatif (DataFrame), limité aux technologies demandées."""
    df = pd.DataFrame(_ROWS, columns=["Criterion", *TECHNOLOGIES]).set_index("Criterion")
    if technologies:
        # "All" ou un nom inconnu est ignoré ; si rien ne reste, on affiche tout.
        wanted = {t.lower() for t in technologies}
        columns = [t for t in TECHNOLOGIES if t.lower() in wanted]
        if columns:
            df = df[columns]
    return df


if __name__ == "__main__":
    print(get_comparison_table().to_string())

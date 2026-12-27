"""Tableau comparatif Kafka / Flink / Redpanda / RisingWave / Iceberg / Bytewax (M6)."""
import pandas as pd

# Informations vérifiées à cette date ; à actualiser avant la présentation.
LAST_CHECKED = "2026-12-25"

_ROWS = [
    # (critère, Kafka, Flink, Redpanda, RisingWave, Iceberg, Bytewax)
    ("Category", "Event streaming platform", "Stream processing engine",
     "Kafka-compatible streaming platform", "Streaming database",
     "Open table format", "Stream processing library"),
    ("Main use", "Durable event log, pub/sub", "Stateful real-time computation",
     "Drop-in alternative to Kafka brokers", "Continuously updated SQL views",
     "Large analytic tables in a lakehouse", "Stateful pipelines in Python"),
    ("Written in", "Java / Scala", "Java", "C++", "Rust", "Java (and others)", "Python / Rust"),
    ("License", "Apache 2.0", "Apache 2.0",
     "Redpanda Community Edition License", "Apache 2.0", "Apache 2.0", "Apache 2.0"),
    ("Main interface", "Kafka API, Kafka Streams", "DataStream API, Table API, SQL",
     "Kafka API", "PostgreSQL-compatible SQL",
     "Table spec, REST catalog", "Python API"),
    ("Stores data", "Yes (distributed log)", "Processing state only",
     "Yes (distributed log)", "Yes (tables and materialized views)",
     "Defines table metadata over data files", "Processing state only"),
    ("Coordination", "KRaft (no ZooKeeper since 4.0)", "JobManager (HA: Kubernetes or ZooKeeper)", "Raft, no ZooKeeper", "Own meta service", "Catalog (REST spec)", "No ZooKeeper"),
    ("Fault tolerance", "Partition replication", "Checkpoints", "Raft replication", "Checkpoints in object storage", "Atomic snapshots", "SQLite recovery"),
    ("Recent version", "4.4.0", "2.4.0", "26.3.1", "3.x", "1.12.0", "0.21.1"),
]

TECHNOLOGIES = ["Kafka", "Flink", "Redpanda", "RisingWave", "Iceberg", "Bytewax"]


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


def get_comparison():
    """Nom attendu par app.py."""
    return get_comparison_table()


if __name__ == "__main__":
    print(get_comparison_table().to_string())

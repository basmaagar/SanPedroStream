"""Kappa proof: compares two versions of a space after a replay from Kafka offset 0.

  spark-submit spark/jobs/compare_versions.py --space demo --old v1 --new v2

Prints, for each Bronze/Silver/Gold table, the row count in both versions; the duplicates of the
new Silver (same vessel, same instant) and of the new Bronze (same Kafka partition and offset),
which must be 0; and the waiting episodes by state in both versions (effect of the rule change).
Exit code 1 if the new version has duplicates or an empty table.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.jobs.common import spark_session, table_path  # noqa: E402

TABLES = [("bronze", "bronze_ais_raw"), ("silver", "silver_ais_clean"), ("silver", "quarantine_ais"),
          ("silver", "silver_zones"), ("gold", "gold_vessel_positions"), ("gold", "gold_waiting_episodes"),
          ("gold", "gold_congestion_hourly"), ("gold", "gold_wait_predictions")]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], required=True)
    p.add_argument("--old", required=True)
    p.add_argument("--new", required=True)
    a = p.parse_args()
    spark = spark_session(f"compare-{a.space}-{a.old}-{a.new}")
    spark.sparkContext.setLogLevel("ERROR")
    load = lambda layer, t, v: spark.read.format("delta").load(table_path(layer, a.space, v, t))  # noqa: E731
    problems = 0

    print(f"\n{'table':<32}{a.old:>14}{a.new:>14}", flush=True)
    for layer, t in TABLES:
        counts = []
        for v in (a.old, a.new):
            try:
                counts.append(load(layer, t, v).count())
            except Exception:
                counts.append(None)
        fmt = lambda n: "-" if n is None else f"{n:,}"  # noqa: E731
        print(f"{layer + '.' + t:<32}{fmt(counts[0]):>14}{fmt(counts[1]):>14}", flush=True)
        if t not in ("quarantine_ais", "gold_wait_predictions") and not counts[1]:
            problems += 1

    silver = load("silver", "silver_ais_clean", a.new)
    dup_s = silver.count() - silver.select("mmsi_hash", "event_time").distinct().count()
    bronze = load("bronze", "bronze_ais_raw", a.new)
    keys = [c for c in ("kafka_partition", "kafka_offset") if c in bronze.columns]
    dup_b = bronze.count() - bronze.select(*keys).distinct().count() if keys else 0
    print(f"\nduplicates in {a.new}: silver (vessel, instant) = {dup_s}, bronze (partition, offset) = {dup_b}",
          flush=True)
    problems += (dup_s > 0) + (dup_b > 0)

    print("\nwaiting episodes by state")
    states = None
    for v in (a.old, a.new):
        s = (load("gold", "gold_waiting_episodes", v).groupBy("state")
             .agg(F.count("*").alias(v), F.round(F.avg("wait_hours"), 1).alias(f"avg_wait_h_{v}")))
        states = s if states is None else states.join(s, "state", "full")
    states.orderBy("state").show(truncate=False)
    print("KAPPA CHECK " + ("OK" if problems == 0 else f"FAILED ({problems} problem(s))"), flush=True)
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()

"""Switches the stable views of a space to one version (end of a Kappa replay).

  spark-submit spark/jobs/switch_views.py --space demo --version v2

Readers (Superset, Thrift) query gold_<space>.<table> (no version suffix): a view over
gold_<space>.<table>_<version>. Switching is one CREATE OR REPLACE VIEW per table in the
metastore: instantaneous, no data copied, and the previous version stays queryable under its own
name until it is deleted. The previous target of each view is printed (rollback = switch back).
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.jobs.common import spark_session  # noqa: E402

GOLD = ["gold_vessel_positions", "gold_waiting_episodes", "gold_vessel_state",
        "gold_congestion_hourly", "gold_wait_predictions"]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], required=True)
    p.add_argument("--version", required=True)
    a = p.parse_args()
    spark = spark_session(f"switch-views-{a.space}-{a.version}")
    spark.sparkContext.setLogLevel("ERROR")
    db = f"gold_{a.space}"
    for t in GOLD:
        target = f"{db}.{t}_{a.version}"
        if not spark.catalog.tableExists(target):
            raise SystemExit(f"{target} does not exist: run the replay of {a.space}/{a.version} first")
        previous = "none"
        if spark.catalog.tableExists(f"{db}.{t}"):
            text = " ".join(r[1] or "" for r in spark.sql(f"DESCRIBE TABLE EXTENDED {db}.{t}").collect()
                            if (r[0] or "").startswith("View Text"))
            m = re.search(rf"{t}_(v\d+)", text)
            previous = m.group(1) if m else "?"
        spark.sql(f"CREATE OR REPLACE VIEW {db}.{t} AS SELECT * FROM {target}")
        print(f"view {db}.{t}: {previous} -> {a.version}", flush=True)
    print(f"VIEWS SWITCHED: {db}.* now read {a.version}", flush=True)


if __name__ == "__main__":
    main()

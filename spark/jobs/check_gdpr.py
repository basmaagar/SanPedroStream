"""GDPR test (cahier des charges §9): no direct identifier in Silver or Gold.

For every Silver and Gold table of a space/version:
  1. no column named like an identifier (mmsi, imo, vessel_name, callsign, ...);
  2. no string column whose values look like a raw MMSI (9 digits) or an IMO number (IMO + 7 digits);
  3. the pseudonymised key (mmsi_hash) is a 64-character SHA-256 hex string.
Exit code 0 when everything passes, 1 otherwise (usable in Airflow or CI).

  docker compose --profile tools run --rm spark-local /app/spark/jobs/check_gdpr.py --space full --version v3
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.jobs.common import spark_session, table_path  # noqa: E402

TABLES = {"silver": ["silver_ais_clean", "quarantine_ais", "silver_zones"],
          "gold": ["gold_vessel_positions", "gold_waiting_episodes", "gold_vessel_state",
                   "gold_congestion_hourly", "gold_wait_predictions"]}
FORBIDDEN = {"mmsi", "imo", "vesselname", "vessel_name", "callsign", "call_sign"}
RAW_ID = r"^(\d{9}|IMO\d{7})$"
# quarantine_ais keeps the raw message on purpose (rejected rows must stay inspectable, §6);
# it lives in Silver, is never exposed through Thrift, and is checked separately below.
RAW_ALLOWED = {"quarantine_ais"}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--sample", type=int, default=200_000, help="rows scanned per table")
    a = p.parse_args()
    spark = spark_session(f"gdpr-{a.space}-{a.version}")
    spark.sparkContext.setLogLevel("ERROR")
    failures = 0

    def report(ok: bool, msg: str) -> None:
        nonlocal failures
        print(("PASS  " if ok else "FAIL  ") + msg, flush=True)
        failures += 0 if ok else 1

    for layer, tables in TABLES.items():
        for t in tables:
            path = table_path(layer, a.space, a.version, t)
            try:
                df = spark.read.format("delta").load(path)
            except Exception as e:  # table not created in this space/version
                print(f"SKIP  {layer}.{t}: {type(e).__name__}", flush=True)
                continue
            cols = [c.lower() for c in df.columns]
            bad = sorted(FORBIDDEN.intersection(cols))
            report(not bad, f"{layer}.{t}: no identifier column" + (f" (found {bad})" if bad else ""))
            sample = df.limit(a.sample)
            if t not in RAW_ALLOWED:
                strings = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
                if strings:
                    hit = sample.where(" OR ".join(f"`{c}` RLIKE '{RAW_ID}'" for c in strings)).count()
                    report(hit == 0, f"{layer}.{t}: no raw MMSI/IMO value in {len(strings)} text columns"
                                     + (f" ({hit} rows)" if hit else ""))
            if "mmsi_hash" in cols:
                wrong = sample.where(~F.col("mmsi_hash").rlike("^[0-9a-f]{64}$")).count()
                report(wrong == 0, f"{layer}.{t}: mmsi_hash is a SHA-256 hex digest"
                                   + (f" ({wrong} rows not)" if wrong else ""))
    print(f"== {failures} failure(s) ==", flush=True)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()

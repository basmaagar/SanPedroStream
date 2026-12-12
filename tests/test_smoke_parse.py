"""The smoke job parses Kafka Connect's JSON values back to the original CSV fields, unchanged."""
import glob
import json
import sys

import pandas as pd
from pyspark.sql import SparkSession

sys.path.insert(0, ".")
from spark.jobs.smoke_kafka_to_delta import COLUMNS, parse  # noqa: E402

spool = sys.argv[1]
csv = pd.concat(pd.read_csv(f, dtype=str, keep_default_na=False) for f in sorted(glob.glob(f"{spool}/ais_*.csv")))
# What SpoolDir + JsonConverter(schemas.enable=false) + ExtractField$Key produce: key = MMSI, value = JSON
rows = [(r["MMSI"].encode(), json.dumps({c: (r[c] or None) for c in COLUMNS}).encode(), "ais.replay", 0, i)
        for i, r in enumerate(csv.to_dict("records"))]
spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
df = spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, offset long")
out = parse(df).toPandas()
got = out[COLUMNS].fillna("").sort_values(["MMSI", "BaseDateTime"]).reset_index(drop=True)
exp = csv[COLUMNS].sort_values(["MMSI", "BaseDateTime"]).reset_index(drop=True)
assert len(got) == len(exp), (len(got), len(exp))
assert (got.values == exp.values).all(), "values changed"
assert out["ingestion_timestamp"].notna().all() and (out["kafka_key"] == out["MMSI"]).all()
print(f"parse OK: {len(got)} rows identical to the simulator's CSV")
spark.stop()

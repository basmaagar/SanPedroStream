"""Gold Spark pieces on local Spark (no Delta): zones, episodes via applyInPandas, cube.
    python tests/test_gold_spark.py"""
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from shapely.geometry import shape

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from spark.jobs.gold import (STATE_SCHEMA, congestion_cube, load_rules, run_episodes,  # noqa: E402
                             zoned_positions)

spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
rules, cfg = load_rules(str(ROOT / "config" / "rules_v1.yml"))
fc = json.loads((ROOT / "zones" / "zones.geojson").read_text())
zones = [dict(zone_id=f["properties"]["zone_id"], zone_type=f["properties"]["zone_type"],
              capacity=f["properties"]["capacity"], berth_state=f["properties"]["berth_state"],
              geometry_wkt=shape(f["geometry"]).wkt) for f in fc["features"]]
pt = {f["properties"]["zone_id"]: shape(f["geometry"]).representative_point() for f in fc["features"]}
OFF = (33.40, -118.55)


def P(zone):
    return (OFF if zone == "OFF" else (pt[zone].y, pt[zone].x))


T0 = datetime(2021, 9, 2, 0, 0)
rows = []


def add(mmsi, vt, segments):
    t = T0
    for minutes, sog, zone in segments:
        lat, lon = P(zone)
        for i in range(minutes):
            rows.append((mmsi, t, lat, lon, sog, vt))
            t += timedelta(minutes=1)


A, B, C = "a" * 64, "b" * 64, "c" * 64
add(A, 70, [(120, 10.0, "OFF"), (30 * 60, 0.2, "ANCH_F"), (90, 8.0, "OFF"), (120, 0.1, "BERTH_LA")])  # cargo
add(B, 80, [(600, 0.3, "ANCH_B")])                                    # tanker, still waiting
add(C, 31, [(600, 0.0, "ANCH_B")])                                    # tug: filtered out
silver = spark.createDataFrame(rows, "mmsi_hash string, event_time timestamp, lat double, lon double, "
                                     "sog double, vessel_type int") \
    .withColumn("cog", F.lit(None).cast("double")).withColumn("heading", F.lit(None).cast("int")) \
    .withColumn("length", F.lit(300.0)).withColumn("width", F.lit(48.0)).withColumn("draft", F.lit(14.5)) \
    .withColumn("event_date", F.to_date("event_time"))

pos = zoned_positions(silver, zones, cfg).persist()
z = {r["mmsi_hash"][:1] + r["zone_id"]: r["n"] for r in pos.groupBy("mmsi_hash", "zone_id").agg(F.count("*").alias("n")).collect()}
assert z == {"aWAIT_OFFSHORE": 210, "aANCH_F": 1800, "aBERTH_LA": 120, "bANCH_B": 600}, z
assert pos.where("zone_type IS NULL").count() == 0
assert {r[0] for r in pos.select("vessel_type_group").distinct().collect()} == {"cargo", "tanker"}
print("zones OK: every position in the expected zone (priority respected), tug filtered out")

empty_state = spark.createDataFrame([], STATE_SCHEMA)
eps1, st1 = run_episodes(pos, empty_state, rules)
e = {r["mmsi_hash"][:1]: r for r in eps1.collect()}
assert e["a"]["state"] == "berthed" and e["a"]["wait_hours"] == 31.5 and e["a"]["zone_id"] == "ANCH_F"
assert e["b"]["state"] == "waiting" and e["b"]["vessel_type_group"] == "tanker" and e["b"]["wait_hours"] is None
assert st1.count() == 2
print("episodes OK (one batch): A berthed after 31.5 h, B still waiting")

# same data in two micro-batches, state passed between them like the Delta state table
cut = T0 + timedelta(hours=20)
p1, p2 = pos.where(F.col("event_time") < cut), pos.where(F.col("event_time") >= cut)
e1, s1 = run_episodes(p1, empty_state, rules)
e2, s2 = run_episodes(p2, s1, rules)
merged = {r["episode_id"]: r.asDict() for r in e1.collect()}
merged.update({r["episode_id"]: r.asDict() for r in e2.collect()})
single = {r["episode_id"]: r.asDict() for r in eps1.collect()}
assert merged == single, (merged, single)
print("episodes OK (two batches through applyInPandas + saved state) == one batch")

h0, h1 = T0, T0 + timedelta(hours=40)
# a position outside every zone (zone_id NULL) must not create a second 'ALL' row for its hour
stray = pos.limit(1).withColumn("zone_id", F.lit(None).cast("string")).withColumn("zone_type", F.lit(None).cast("string"))
cube = congestion_cube(spark, pos.unionByName(stray), eps1, zones, h0, h1, rules).persist()
assert cube.groupBy("hour_utc", "zone_id", "vessel_type_group").count().where("count > 1").count() == 0
row = lambda h, zid, g: cube.where((F.col("hour_utc") == T0 + timedelta(hours=h)) & (F.col("zone_id") == zid)
                                   & (F.col("vessel_type_group") == g)).first()
r = row(10, "ANCH_F", "cargo")
assert r["vessels_present"] == 1 and r["vessels_waiting"] == 1 and r["capacity_available"] == 10 and r["occupancy_pct"] == 10.0, r
r = row(5, "ALL", "ALL")
assert r["vessels_present"] == 2 and r["vessels_waiting"] == 2, r       # A at F, B at B: both waiting
r = row(1, "ALL", "ALL")
assert r["vessels_present"] == 2 and r["vessels_waiting"] == 1, r       # A still moving offshore
r = row(0, "ANCH_B", "tanker")
assert r["vessels_waiting"] == 1, r          # first hour counted: episode starts at the stationary run
r = row(2, "ANCH_F", "ALL")
assert r["arrivals"] == 1, r
r = row(33, "BERTH_LA", "ALL")
assert r["berthings"] == 1 and r["avg_dwell_hours"] == 31.5 and r["vessels_waiting"] == 0, r
assert cube.where("zone_id IS NULL OR vessel_type_group IS NULL").count() == 0
assert cube.where(F.col("hour_utc") > h1).count() == 0
print(f"cube OK: {cube.count()} rows; occupancy, waiting, arrivals, berthings and 'ALL' subtotals correct")
spark.stop()
print("ALL GOLD SPARK TESTS PASSED")
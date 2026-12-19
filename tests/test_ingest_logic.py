"""Tests of the ingest transformations without Kafka or Delta (local Spark only).

    python tests/test_ingest_logic.py [spool_dir_with_simulator_json]
Optional: set OPS_PASSWORD / IDMAP_PASSWORD / PGHOST / PGPORT to also test the PostgreSQL side.
"""
import glob
import json
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from spark.jobs.ingest import (idmap_rows, parse_typed, parse_zones, to_quarantine,  # noqa: E402
                               to_silver)
from spark.jobs.quality import load_suites  # noqa: E402

SALT = "test-salt"
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def bronze(values, topic="ais.replay"):
    rows = [(v, None, topic, 0, i, None) for i, v in enumerate(values)]
    return spark.createDataFrame(
        rows, "value string, kafka_key string, source_topic string, kafka_partition int, "
              "kafka_offset long, ingestion_timestamp timestamp")


def msg(**kw):
    base = dict(MMSI="368000001", BaseDateTime="2021-09-01T10:00:00", LAT="33.70", LON="-118.20",
                SOG="0.3", COG="120.5", Heading="90", VesselName="TEST VESSEL A", IMO="IMO9800001",
                CallSign="WDX0001", VesselType="70", Status="1", Length="300", Width="48",
                Draft="14.5", Cargo="70", TransceiverClass="A")
    base.update(kw)
    return json.dumps(base)


# ------------------------------------------------------------------ AIS
values = [
    msg(),                                                   # valid
    msg(),                                                   # exact duplicate -> deduplicated
    msg(MMSI="368000002", SOG="102.3", COG="360", Heading="511"),   # sentinels -> null, still valid
    msg(MMSI="368000003", IMO=None, CallSign=""),            # optional ids missing -> valid
    msg(MMSI="366999001", SOG="80.0"),                       # SOG 80 kn
    msg(MMSI="366999002", LAT="36.50"),                      # out of zone
    msg(MMSI="3669990"),                                     # 7 digits
    msg(MMSI="368000004", LAT="abc"),                        # garbage -> lat null + not parseable
    msg(MMSI="368000005", BaseDateTime="not a date"),        # bad timestamp
    msg(MMSI="368000006", Status="42"),                      # unknown status
    json.dumps(msg(MMSI="368000007", VesselName='SEA "STAR" \\ ONE')),  # double-encoded -> unwrapped
]
spool = sys.argv[1] if len(sys.argv) > 1 else None
if spool:  # plus real simulator output (all must be valid unless out of range)
    for f in sorted(glob.glob(f"{spool}/ais_*.json")):
        values += [line.strip() for line in open(f) if line.strip()]

suites = load_suites()
ais = suites["ais_silver_entry"]
typed = parse_typed(bronze(values))
routed = ais.route(typed).persist()

r = {row["mmsi"]: row for row in routed.where(F.col("mmsi").startswith("36699")
                                              | F.col("mmsi").isin("3669990", "368000002",
                                                                   "368000004", "368000005",
                                                                   "368000006")).collect()}
assert r["368000002"]["sog"] is None and r["368000002"]["cog"] is None and r["368000002"]["heading"] is None
assert r["368000002"]["failed_rules"] == [], r["368000002"]["failed_rules"]
assert r["366999001"]["failed_rules"] == ["sog_0_50"], r["366999001"]["failed_rules"]
assert r["366999002"]["failed_rules"] == ["lat_in_zone"], r["366999002"]["failed_rules"]
assert r["3669990"]["failed_rules"] == ["mmsi_9_digits"], r["3669990"]["failed_rules"]
assert set(r["368000004"]["failed_rules"]) == {"lat_not_null", "lat_parseable"}, r["368000004"]["failed_rules"]
assert r["368000005"]["failed_rules"] == ["event_time_not_null"], r["368000005"]["failed_rules"]
assert r["368000006"]["failed_rules"] == ["status_0_15"], r["368000006"]["failed_rules"]
dbl = routed.where(F.col("mmsi") == "368000007").first()
assert dbl is not None and dbl["failed_rules"] == [] and dbl["vessel_name"] == 'SEA "STAR" \\ ONE', dbl
assert dbl["lat"] == 33.70 and dbl["event_time"] is not None
print("routing OK: sentinels nulled, each bad row fails exactly the expected rules")

# GE and SQL must agree, rule by rule
report = ais.validate(routed)
sql_counts = {row["rule"]: row["n"] for row in
              routed.select(F.explode("failed_rules").alias("rule")).groupBy("rule")
              .agg(F.count("*").alias("n")).collect()}
for rule in [x["name"] for x in ais.rules]:
    ge_n = report["rules"][rule]["unexpected"]
    assert ge_n == sql_counts.get(rule, 0), (rule, ge_n, sql_counts.get(rule, 0))
assert report["ge_success"] is False
print(f"GE OK: {len(report['rules'])} expectations, unexpected counts identical to the SQL routing")

valid = routed.where(F.size("failed_rules") == 0)
invalid = routed.where(F.size("failed_rules") > 0)
n_total, n_bad = routed.count(), invalid.count()
silver = to_silver(valid, SALT)
assert silver.columns == [f.name for f in __import__("spark.jobs.ingest", fromlist=["x"]).SILVER_SCHEMA.fields]
n_valid, n_silver = valid.count(), silver.count()
assert n_silver == n_valid - 1, (n_silver, n_valid)                  # the one duplicate removed
leak = silver.where(F.col("mmsi_hash").rlike("^[0-9]{9}$")).count()
assert leak == 0 and silver.where(F.length("mmsi_hash") != 64).count() == 0
again = to_silver(valid, SALT).where(F.col("event_time") == "2021-09-01 10:00:00") \
    .select("mmsi_hash").orderBy("mmsi_hash").collect()
assert again == to_silver(valid, SALT).where(F.col("event_time") == "2021-09-01 10:00:00") \
    .select("mmsi_hash").orderBy("mmsi_hash").collect()
row3 = silver.where(F.col("mmsi_hash") == F.sha2(F.lit(f"{SALT}:mmsi:368000003"), 256)).first()
assert row3["imo_hash"] is None and row3["callsign_hash"] is None and row3["name_hash"] is not None
q = to_quarantine(invalid)
assert q.count() == n_bad and "failed_rules" in q.columns
ids = idmap_rows(valid, SALT).collect()
kinds = {k: sum(1 for x in ids if x["id_kind"] == k) for k in ("mmsi", "imo", "name", "callsign")}
print(f"silver OK: {n_total} rows -> {n_silver} silver (1 duplicate removed), {n_bad} quarantined, "
      f"no clear MMSI, hashes stable; id map {kinds}")

# ------------------------------------------------------------------ zones (Debezium)
poly = "POLYGON ((-118.27 33.74, -118.26 33.74, -118.26 33.745, -118.27 33.745, -118.27 33.74))"
z = dict(zone_id="B1", zone_type="berth", name="Berth 1", terminal="T", port="LA", capacity=1,
         berth_state="open", geometry_wkt=poly, updated_at="2021-09-01T00:00:00Z")
events = [
    {"before": None, "after": z, "op": "r", "ts_ms": 1000},
    {"before": z, "after": dict(z, berth_state="closed"), "op": "u", "ts_ms": 2000},
    {"before": None, "after": dict(z, zone_id="W1", zone_type="waiting_area", capacity=10), "op": "c", "ts_ms": 1500},
    {"before": None, "after": dict(z, zone_id="BAD", capacity=0), "op": "c", "ts_ms": 1600},
    {"before": dict(z, zone_id="OLD"), "after": None, "op": "d", "ts_ms": 1700},
]
zb = bronze([json.dumps(e) for e in events] + [None], topic="port.zones.cdc")
zones = {r["zone_id"]: r for r in parse_zones(zb).collect()}
assert zones["B1"]["berth_state"] == "closed" and zones["B1"]["cdc_op"] == "u"   # last event wins
assert zones["OLD"]["cdc_op"] == "d"
zsuite = suites["zones_silver_entry"]
zr = {r["zone_id"]: r["failed_rules"] for r in zsuite.route(parse_zones(zb).where("cdc_op != 'd'")).collect()}
assert zr["B1"] == [] and zr["W1"] == [] and zr["BAD"] == ["capacity_positive"], zr
zrep = zsuite.validate(zsuite.route(parse_zones(zb).where("cdc_op != 'd'")))
assert zrep["rules"]["capacity_positive"]["unexpected"] == 1
print("zones OK: last event per zone kept, deletes detected, capacity 0 rejected by SQL and GE")

# both suites validated in parallel threads (silver and silver_zones run concurrently in Spark)
import threading  # noqa: E402
errors = []
zrouted = zsuite.route(parse_zones(zb).where("cdc_op != 'd'")).persist()
small = routed.limit(200).persist()


def run(fn):
    try:
        for _ in range(3):
            fn()
    except Exception as exc:  # noqa: BLE001
        errors.append(repr(exc))


threads = [threading.Thread(target=run, args=(lambda: ais.validate(small),)),
           threading.Thread(target=run, args=(lambda: zsuite.validate(zrouted),))]
for th in threads:
    th.start()
for th in threads:
    th.join()
assert not errors, errors
print("concurrency OK: both suites validated 3 times each from two threads at once")

# ------------------------------------------------------------------ PostgreSQL side (optional)
if os.environ.get("OPS_PASSWORD"):
    from spark.jobs.ops import Ops
    ops = Ops("ingest", "full", "v1")
    ops.quality_run("ais_silver_entry", 7, n_total, n_bad, n_bad / n_total > 0.05, report)
    ops.quality_run("ais_silver_entry", 7, n_total, n_bad, True, report)       # retry = update
    ops.idmap([tuple(x) for x in ids])
    ops.idmap([tuple(x) for x in ids])                                         # replay = no dup
    ops.progress("silver", 7, "2026-12-14T08:00:00.000Z", 100.0, 3.0, 5.0)
    ops.progress("silver", 7, "2026-12-14T08:00:10.000Z", 0.0, 0.0, 0.0)       # idle heartbeat
    import psycopg2
    with psycopg2.connect(host=os.environ.get("PGHOST", "postgres"), port=os.environ.get("PGPORT", 5432),
                          dbname="ops", user="ops", password=os.environ["OPS_PASSWORD"]) as c, c.cursor() as cur:
        cur.execute("select count(*), bool_and(batch_failed) from quality_runs where batch_id = 7")
        assert cur.fetchone() == (1, True)
        cur.execute("select count(*) from stream_progress where query = 'silver' and batch_id = 7")
        assert cur.fetchone()[0] == 1
        cur.execute("select alive from active_jobs where job = 'ingest'")
        assert cur.fetchone()[0] is True
    with psycopg2.connect(host=os.environ.get("PGHOST", "postgres"), port=os.environ.get("PGPORT", 5432),
                          dbname="idmap", user="idmap", password=os.environ["IDMAP_PASSWORD"]) as c, c.cursor() as cur:
        cur.execute("select count(*) from vessel_idmap")
        assert cur.fetchone()[0] == len(ids)
    print("postgres OK: quality_runs upsert, idmap without duplicates, progress heartbeat, active_jobs")

spark.stop()
print("ALL INGEST TESTS PASSED")
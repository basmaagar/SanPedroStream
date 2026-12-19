"""Ingest service: Kafka -> Bronze -> Silver (cahier des charges §5, plan jour 2, membre 1).

Four streaming queries, all with the same code in both modes:
  bronze        Kafka ais.<topic>   -> bronze_ais_raw    (raw message + Kafka metadata + ingestion time)
  bronze_zones  Kafka port.zones.cdc -> bronze_port_cdc   (Debezium envelope, unchanged)
  silver        bronze_ais_raw      -> silver_ais_clean  (GE validation, quarantine, sentinels, types,
                                                          MERGE dedup on (mmsi_hash, event_time),
                                                          salted SHA-256 pseudonymisation, id map)
  silver_zones  bronze_port_cdc     -> silver_zones      (GE validation, last state per zone, deletes)

Modes:
  --mode batch       Trigger.availableNow: Bronze queries to completion, then Silver queries (Airflow / tests)
  --mode continuous  10-second micro-batches, all queries at once (streaming service, demo)
  --layer bronze|silver  (batch only) run one layer, as separate Airflow tasks do

  spark-submit spark/jobs/ingest.py --space full --version v1 --mode batch
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField, StructType,
                               TimestampType, ArrayType, DateType)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from spark.jobs.common import (checkpoint_path, kafka_options, metastore_db, spark_session,  # noqa: E402
                               table_path)
from spark.jobs.ops import Ops, progress_listener  # noqa: E402
from spark.jobs.quality import load_suites  # noqa: E402

log = logging.getLogger("sanpedro.ingest")
TOPICS = {"full": "ais.replay", "demo": "ais.demo"}
ZONES_TOPIC = "port.zones.cdc"

AIS_FIELDS = ["MMSI", "BaseDateTime", "LAT", "LON", "SOG", "COG", "Heading", "VesselName", "IMO",
              "CallSign", "VesselType", "Status", "Length", "Width", "Draft", "Cargo", "TransceiverClass"]
AIS_JSON = StructType([StructField(c, StringType()) for c in AIS_FIELDS])
ZONE_FIELDS = StructType([StructField(n, t) for n, t in [
    ("zone_id", StringType()), ("zone_type", StringType()), ("name", StringType()),
    ("terminal", StringType()), ("port", StringType()), ("capacity", IntegerType()),
    ("berth_state", StringType()), ("geometry_wkt", StringType()), ("updated_at", StringType())]])
DEBEZIUM_JSON = StructType([StructField("before", ZONE_FIELDS), StructField("after", ZONE_FIELDS),
                            StructField("op", StringType()), StructField("ts_ms", LongType())])

# ------------------------------------------------------------------ table schemas (docs/schemas.md §4)
BRONZE_SCHEMA = StructType([
    StructField("value", StringType()), StructField("kafka_key", StringType()),
    StructField("source_topic", StringType()), StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()), StructField("kafka_timestamp", TimestampType()),
    StructField("ingestion_timestamp", TimestampType()), StructField("ingest_date", DateType())])
SILVER_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("mmsi_hash", StringType()), ("imo_hash", StringType()), ("name_hash", StringType()),
    ("callsign_hash", StringType()), ("event_time", TimestampType()), ("lat", DoubleType()),
    ("lon", DoubleType()), ("sog", DoubleType()), ("cog", DoubleType()), ("heading", IntegerType()),
    ("vessel_type", IntegerType()), ("status", IntegerType()), ("length", DoubleType()),
    ("width", DoubleType()), ("draft", DoubleType()), ("cargo", IntegerType()),
    ("transceiver_class", StringType()), ("ingestion_timestamp", TimestampType()),
    ("event_date", DateType())]])
QUARANTINE_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("value", StringType()), ("kafka_key", StringType()), ("source_topic", StringType()),
    ("kafka_partition", IntegerType()), ("kafka_offset", LongType()),
    ("ingestion_timestamp", TimestampType()), ("failed_rules", ArrayType(StringType())),
    ("quarantined_at", TimestampType())]])
ZONES_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("zone_id", StringType()), ("zone_type", StringType()), ("name", StringType()),
    ("terminal", StringType()), ("port", StringType()), ("capacity", IntegerType()),
    ("berth_state", StringType()), ("geometry_wkt", StringType()), ("min_lat", DoubleType()),
    ("max_lat", DoubleType()), ("min_lon", DoubleType()), ("max_lon", DoubleType()),
    ("valid_from", TimestampType()), ("cdc_op", StringType())]])

TABLES = {  # name -> (layer, schema, partition columns)
    "bronze_ais_raw": ("bronze", BRONZE_SCHEMA, ["ingest_date"]),
    "bronze_port_cdc": ("bronze", BRONZE_SCHEMA, ["ingest_date"]),
    "silver_ais_clean": ("silver", SILVER_SCHEMA, ["event_date"]),
    "quarantine_ais": ("silver", QUARANTINE_SCHEMA, []),
    "silver_zones": ("silver", ZONES_SCHEMA, []),
}


def ensure_tables(spark: SparkSession, space: str, version: str) -> None:
    """Create every Delta table of this space/version (if missing) and declare it in the metastore."""
    for layer in ("bronze", "silver"):
        db = metastore_db(layer, space)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db} LOCATION 's3a://{layer}/{space}/_db'")
    for table, (layer, schema, parts) in TABLES.items():
        builder = (DeltaTable.createIfNotExists(spark)
                   .tableName(f"{metastore_db(layer, space)}.{table}_{version}")
                   .location(table_path(layer, space, version, table))
                   .addColumns(schema))
        if parts:
            builder = builder.partitionedBy(*parts)
        builder.execute()


# ------------------------------------------------------------------ pure transformations (tested)
def kafka_to_bronze(df: DataFrame) -> DataFrame:
    now = F.current_timestamp()
    return df.select(
        F.col("value").cast("string").alias("value"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        now.alias("ingestion_timestamp"),
        F.to_date(now).alias("ingest_date"))


def _blank_to_null(c):
    return F.when(F.trim(c) == "", None).otherwise(F.trim(c))


def unwrap_json_string(c):
    """A value that is a JSON *string* holding the JSON object ("{\\"MMSI\\":...}") is unwrapped.
    Some early messages of ais.replay were written this way (SchemaLess connector, 13-12-2026)."""
    inner = F.expr("substring(value, 2, length(value) - 2)")
    unescaped = F.regexp_replace(F.regexp_replace(inner, r'\\"', '"'), r'\\\\', r'\\')
    return F.when(c.startswith('"{') & c.endswith('}"'), unescaped).otherwise(c)


def parse_typed(bronze: DataFrame) -> DataFrame:
    """Raw JSON -> typed columns. AIS 'not available' sentinels become null (SOG 102.3, COG 360,
    heading 511). The raw text of parsed numbers is kept in _raw_* for the `parseable` rules.
    Bronze keeps the message exactly as received; only the parsing tolerates the double encoding."""
    m = F.from_json(unwrap_json_string(F.col("value")), AIS_JSON)
    d = bronze.withColumn("_m", m)
    raw = {c: _blank_to_null(F.col(f"_m.{c}")) for c in AIS_FIELDS}
    num = {c: raw[c].cast("double") for c in AIS_FIELDS}
    return d.select(
        "value", "kafka_key", "source_topic", "kafka_partition", "kafka_offset", "ingestion_timestamp",
        raw["MMSI"].alias("mmsi"),
        F.to_timestamp(raw["BaseDateTime"], "yyyy-MM-dd'T'HH:mm:ss").alias("event_time"),
        num["LAT"].alias("lat"),
        num["LON"].alias("lon"),
        F.when(num["SOG"] == 102.3, None).otherwise(num["SOG"]).alias("sog"),
        F.when(num["COG"] == 360.0, None).otherwise(num["COG"]).alias("cog"),
        F.when(num["Heading"] == 511, None).otherwise(num["Heading"]).cast("int").alias("heading"),
        num["VesselType"].cast("int").alias("vessel_type"),
        num["Status"].cast("int").alias("status"),
        num["Length"].alias("length"),
        num["Width"].alias("width"),
        num["Draft"].alias("draft"),
        num["Cargo"].cast("int").alias("cargo"),
        raw["TransceiverClass"].alias("transceiver_class"),
        raw["IMO"].alias("imo"),
        raw["VesselName"].alias("vessel_name"),
        raw["CallSign"].alias("callsign"),
        raw["LAT"].alias("_raw_lat"), raw["LON"].alias("_raw_lon"),
        raw["SOG"].alias("_raw_sog"), raw["VesselType"].alias("_raw_vessel_type"))


def pseudo(kind: str, col, salt: str):
    """Salted SHA-256; the kind is part of the input so an IMO and an MMSI never collide."""
    return F.when(col.isNotNull(), F.sha2(F.concat_ws(":", F.lit(salt), F.lit(kind), col), 256))


def to_silver(valid: DataFrame, salt: str) -> DataFrame:
    return valid.select(
        pseudo("mmsi", F.col("mmsi"), salt).alias("mmsi_hash"),
        pseudo("imo", F.col("imo"), salt).alias("imo_hash"),
        pseudo("name", F.col("vessel_name"), salt).alias("name_hash"),
        pseudo("callsign", F.col("callsign"), salt).alias("callsign_hash"),
        "event_time", "lat", "lon", "sog", "cog", "heading", "vessel_type", "status",
        "length", "width", "draft", "cargo", "transceiver_class", "ingestion_timestamp",
        F.to_date("event_time").alias("event_date")
    ).dropDuplicates(["mmsi_hash", "event_time"])


def idmap_rows(valid: DataFrame, salt: str) -> DataFrame:
    parts = [valid.select(pseudo(k, F.col(c), salt).alias("id_hash"), F.lit(k).alias("id_kind"),
                          F.col(c).alias("id_value"))
             for k, c in [("mmsi", "mmsi"), ("imo", "imo"), ("name", "vessel_name"),
                          ("callsign", "callsign")]]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out.where(F.col("id_hash").isNotNull()).dropDuplicates(["id_hash"])


def to_quarantine(invalid: DataFrame) -> DataFrame:
    return invalid.select("value", "kafka_key", "source_topic", "kafka_partition", "kafka_offset",
                          "ingestion_timestamp", "failed_rules",
                          F.current_timestamp().alias("quarantined_at"))


def parse_zones(bronze: DataFrame) -> DataFrame:
    """Debezium envelopes -> last event per zone in the micro-batch (tombstones skipped)."""
    e = (bronze.where(F.col("value").isNotNull())
         .withColumn("_e", F.from_json("value", DEBEZIUM_JSON))
         .withColumn("_z", F.when(F.col("_e.op") == "d", F.col("_e.before")).otherwise(F.col("_e.after")))
         .where(F.col("_z.zone_id").isNotNull()))
    w = Window.partitionBy("_z.zone_id").orderBy(F.col("_e.ts_ms").desc(), F.col("kafka_offset").desc())
    return (e.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select("_z.*", F.col("_e.op").alias("cdc_op"),
                    (F.col("_e.ts_ms") / 1000).cast("timestamp").alias("valid_from"),
                    "value", "kafka_key", "source_topic", "kafka_partition", "kafka_offset",
                    "ingestion_timestamp")
            .drop("updated_at"))


# ------------------------------------------------------------------ micro-batch handlers
class Ingest:
    def __init__(self, spark: SparkSession, space: str, version: str):
        self.spark, self.space, self.version = spark, space, version
        self.salt = os.environ["PSEUDO_SALT"]
        self.suites = load_suites()
        self.ops = Ops("ingest", space, version)
        self.path = {t: table_path(layer, space, version, t) for t, (layer, _, _) in TABLES.items()}

    def silver_batch(self, batch: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        suite = self.suites["ais_silver_entry"]
        routed = suite.route(parse_typed(batch)).persist()
        try:
            counts = routed.agg(F.count("*").alias("n"),
                                F.sum((F.size("failed_rules") > 0).cast("int")).alias("bad")).first()
            n, n_bad = counts["n"], counts["bad"] or 0
            if n == 0:
                return
            report = suite.validate(routed)                     # Great Expectations, whole micro-batch
            invalid = routed.where(F.size("failed_rules") > 0)
            valid = routed.where(F.size("failed_rules") == 0)

            if n_bad:   # idempotent on retry: keyed on the Kafka coordinates
                (DeltaTable.forPath(self.spark, self.path["quarantine_ais"]).alias("t")
                 .merge(to_quarantine(invalid).alias("s"),
                        "t.source_topic = s.source_topic AND t.kafka_partition = s.kafka_partition "
                        "AND t.kafka_offset = s.kafka_offset")
                 .whenNotMatchedInsertAll().execute())

            silver = to_silver(valid, self.salt)
            dates = [r[0] for r in silver.select("event_date").distinct().collect()]
            if dates:   # dedup across batches and replays; partition pruning on event_date
                in_dates = ", ".join(f"DATE'{d}'" for d in dates)
                (DeltaTable.forPath(self.spark, self.path["silver_ais_clean"]).alias("t")
                 .merge(silver.alias("s"),
                        f"t.event_date IN ({in_dates}) AND t.mmsi_hash = s.mmsi_hash "
                        "AND t.event_time = s.event_time")
                 .whenNotMatchedInsertAll().execute())

            self.ops.idmap([tuple(r) for r in idmap_rows(valid, self.salt).collect()])
            rate = n_bad / n
            failed = rate > suite.max_rejection_rate
            self.ops.quality_run(suite.name, batch_id, n, n_bad, failed, report)
            print(f"[silver] batch {batch_id}: {n} rows, {n_bad} quarantined ({rate:.2%})"
                  f"{'  BATCH FAILED' if failed else ''}, GE success={report['ge_success']}, "
                  f"{time.time() - t0:.1f}s", flush=True)
        finally:
            routed.unpersist()

    def zones_batch(self, batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        from shapely import wkt
        suite = self.suites["zones_silver_entry"]
        zones = parse_zones(batch)
        upserts = suite.route(zones.where("cdc_op != 'd'")).persist()
        try:
            report = suite.validate(upserts) if not upserts.isEmpty() else {"rules": {}}
            n_bad = upserts.where(F.size("failed_rules") > 0).count()
            good = upserts.where(F.size("failed_rules") == 0).drop("failed_rules").collect()
            rows = []
            for r in good:   # a few zones at most: bounds computed on the driver with shapely
                try:
                    minx, miny, maxx, maxy = wkt.loads(r["geometry_wkt"]).bounds
                except Exception:
                    n_bad += 1
                    continue
                rows.append((r["zone_id"], r["zone_type"], r["name"], r["terminal"], r["port"],
                             r["capacity"], r["berth_state"], r["geometry_wkt"], miny, maxy, minx,
                             maxx, r["valid_from"], r["cdc_op"]))
            deletes = [(r["zone_id"], r["valid_from"]) for r in
                       zones.where("cdc_op = 'd'").select("zone_id", "valid_from").collect()]
            rows += [(z, None, None, None, None, None, None, None, None, None, None, None, vf, "d")
                     for z, vf in deletes]
            if rows:
                src = self.spark.createDataFrame(rows, ZONES_SCHEMA)
                (DeltaTable.forPath(self.spark, self.path["silver_zones"]).alias("t")
                 .merge(src.alias("s"), "t.zone_id = s.zone_id")
                 .whenMatchedDelete(condition="s.cdc_op = 'd'")
                 .whenMatchedUpdateAll(condition="s.valid_from >= t.valid_from")
                 .whenNotMatchedInsertAll(condition="s.cdc_op != 'd'")
                 .execute())
            n = len(good) + n_bad + len(deletes)
            self.ops.quality_run(suite.name, batch_id, n, n_bad, n_bad > 0, report)
            print(f"[silver_zones] batch {batch_id}: {len(rows) - len(deletes)} upserts, "
                  f"{len(deletes)} deletes, {n_bad} rejected", flush=True)
        finally:
            upserts.unpersist()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=list(TOPICS), required=True)
    p.add_argument("--version", default="v1")
    p.add_argument("--mode", choices=["batch", "continuous"], default="batch")
    p.add_argument("--trigger-seconds", type=int, default=10)
    p.add_argument("--layer", choices=["all", "bronze", "silver"], default="all",
                   help="batch mode only: run Kafka->Bronze, Bronze->Silver, or both (default)")
    p.add_argument("--max-offsets", type=int, default=500_000,
                   help="Kafka messages per Bronze micro-batch (bounds memory during a replay)")
    p.add_argument("--max-bytes", default="32m",
                   help="Bronze data per Silver micro-batch (Delta maxBytesPerTrigger)")
    a = p.parse_args()
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("sanpedro").setLevel(logging.INFO)

    spark = spark_session(f"ingest-{a.space}-{a.version}")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    ensure_tables(spark, a.space, a.version)
    job = Ingest(spark, a.space, a.version)
    spark.streams.addListener(progress_listener(job.ops))

    def trig(w):
        return w.trigger(availableNow=True) if a.mode == "batch" else \
            w.trigger(processingTime=f"{a.trigger_seconds} seconds")

    def ck(q):
        return checkpoint_path(a.space, a.version, q)

    def start_bronze():
        qs = []
        for name, topic, table in [("bronze", TOPICS[a.space], "bronze_ais_raw"),
                                   ("bronze_zones", ZONES_TOPIC, "bronze_port_cdc")]:
            src = (spark.readStream.format("kafka").options(**kafka_options(topic))
                   .option("maxOffsetsPerTrigger", a.max_offsets).load())
            qs.append(trig(kafka_to_bronze(src).writeStream.format("delta").queryName(name)
                           .option("checkpointLocation", ck(name)))
                      .start(job.path[table]))
        return qs

    def start_silver():
        qs = []
        for name, table, handler in [("silver", "bronze_ais_raw", job.silver_batch),
                                     ("silver_zones", "bronze_port_cdc", job.zones_batch)]:
            src = (spark.readStream.format("delta").option("maxBytesPerTrigger", a.max_bytes)
                   .load(job.path[table]))
            qs.append(trig(src.writeStream.queryName(name).foreachBatch(handler)
                           .option("checkpointLocation", ck(name))).start())
        return qs

    if a.mode == "batch":
        if a.layer in ("all", "bronze"):
            for q in start_bronze():
                q.awaitTermination()
        if a.layer in ("all", "silver"):
            for q in start_silver():
                q.awaitTermination()
        shown = {"all": ("bronze_ais_raw", "bronze_port_cdc", "silver_ais_clean", "quarantine_ais", "silver_zones"),
                 "bronze": ("bronze_ais_raw", "bronze_port_cdc"),
                 "silver": ("silver_ais_clean", "quarantine_ais", "silver_zones")}[a.layer]
        for t in shown:
            layer = TABLES[t][0]
            n = spark.read.format("delta").load(job.path[t]).count()
            print(f"INGEST OK {metastore_db(layer, a.space)}.{t}_{a.version}: {n} rows", flush=True)
    else:
        start_bronze()
        start_silver()
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
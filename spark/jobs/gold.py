"""Gold service: Silver -> zones, waiting episodes, hourly congestion cube (cahier des charges §6.1).

For every Silver micro-batch (same code in batch and continuous mode):
  1. keep cargo / tankers (rules: vessel_types), assign each position to a zone
     (vectorised shapely point-in-polygon, priority berth > anchorage > waiting_area)
     -> gold_vessel_positions (MERGE, idempotent)
  2. replay the positions of each vessel on its saved state (gold_logic.run_vessel, applyInPandas)
     -> gold_waiting_episodes (MERGE on episode_id), gold_vessel_state (MERGE on mmsi_hash)
  3. close episodes silent for more than abandon.silence_hours (sweep)
  4. recompute the congestion cube for the hours touched:
     GROUP BY hour_utc, CUBE(zone_id, vessel_type_group)  ('ALL' = subtotal)
     -> gold_congestion_hourly (replaceWhere on the hour range)

  spark-submit spark/jobs/gold.py --space full --version v2 --mode batch [--rules config/rules_v1.yml]
  # history load (Kafka replay): day by day in event-time order, then the stream takes over
  spark-submit spark/jobs/gold.py --space full --version v2 --mode backfill [--reset]
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DateType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from spark.jobs.common import checkpoint_path, metastore_db, spark_session, table_path  # noqa: E402
from spark.jobs.features import add_features  # noqa: E402
from spark.jobs.gold_logic import Rules, VesselState, run_vessel  # noqa: E402
from spark.jobs.ops import Ops, progress_listener  # noqa: E402

log = logging.getLogger("sanpedro.gold")
PRIORITY = {"berth": 0, "anchorage": 1, "waiting_area": 2}

POSITIONS_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("mmsi_hash", StringType()), ("event_time", TimestampType()), ("lat", DoubleType()),
    ("lon", DoubleType()), ("sog", DoubleType()), ("cog", DoubleType()), ("heading", IntegerType()),
    ("vessel_type", IntegerType()), ("vessel_type_group", StringType()), ("length", DoubleType()),
    ("width", DoubleType()), ("draft", DoubleType()), ("zone_id", StringType()),
    ("zone_type", StringType()), ("event_date", DateType())]])
EPISODE_FIELDS = [
    ("episode_id", StringType()), ("mmsi_hash", StringType()), ("vessel_type", IntegerType()),
    ("vessel_type_group", StringType()), ("length", DoubleType()), ("width", DoubleType()),
    ("draft", DoubleType()), ("zone_id", StringType()), ("state", StringType()),
    ("wait_start", TimestampType()), ("transit_start", TimestampType()), ("berth_time", TimestampType()),
    ("berth_zone_id", StringType()), ("last_seen", TimestampType()), ("wait_hours", DoubleType())]
EPISODES_SCHEMA = StructType([StructField(n, t) for n, t in EPISODE_FIELDS])
STATE_FIELDS = [
    ("mmsi_hash", StringType()), ("last_seen", TimestampType()), ("stat_since", TimestampType()),
    ("stat_zone", StringType()), ("berth_since", TimestampType()), ("berth_zone", StringType()),
    ("ep_id", StringType()), ("ep_last_seen", TimestampType()), ("ep_json", StringType())]
STATE_SCHEMA = StructType([StructField(n, t) for n, t in STATE_FIELDS])
CUBE_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("hour_utc", TimestampType()), ("zone_id", StringType()), ("vessel_type_group", StringType()),
    ("vessels_present", LongType()), ("vessels_waiting", LongType()), ("capacity_available", LongType()),
    ("occupancy_pct", DoubleType()), ("arrivals", LongType()), ("berthings", LongType()),
    ("avg_dwell_hours", DoubleType())]])
# applyInPandas output: one 'state' row per vessel + one 'episode' row per touched episode
UDF_SCHEMA = StructType([StructField("kind", StringType())]
                        + [StructField(n, t) for n, t in EPISODE_FIELDS]
                        + [StructField(f"s_{n}", t) for n, t in STATE_FIELDS if n != "mmsi_hash"])

PREDICTIONS_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("episode_id", StringType()), ("mmsi_hash", StringType()), ("zone_id", StringType()),
    ("vessel_type_group", StringType()), ("state", StringType()), ("wait_start", TimestampType()),
    ("scored_at", TimestampType()), ("elapsed_h", DoubleType()), ("predicted_remaining_h", DoubleType()),
    ("predicted_berth_time", TimestampType()), ("model_version", StringType())]])

TABLES = {
    "gold_vessel_positions": (POSITIONS_SCHEMA, ["event_date"]),
    "gold_waiting_episodes": (EPISODES_SCHEMA, []),
    "gold_vessel_state": (STATE_SCHEMA, []),
    "gold_congestion_hourly": (CUBE_SCHEMA, []),
    "gold_wait_predictions": (PREDICTIONS_SCHEMA, []),
}


def load_rules(path: str) -> tuple[Rules, dict]:
    cfg = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return Rules.from_yaml(cfg), cfg


def ensure_tables(spark: SparkSession, space: str, version: str) -> None:
    db = metastore_db("gold", space)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db} LOCATION 's3a://gold/{space}/_db'")
    for table, (schema, parts) in TABLES.items():
        b = (DeltaTable.createIfNotExists(spark).tableName(f"{db}.{table}_{version}")
             .location(table_path("gold", space, version, table)).addColumns(schema))
        if parts:
            b = b.partitionedBy(*parts)
        b.execute()


# ------------------------------------------------------------------ pure transformations (tested)
def type_group(col):
    return F.when(col.between(70, 79), "cargo").when(col.between(80, 89), "tanker")


def zone_udf(zones: list[dict]):
    """Vectorised point-in-polygon: zone_id of each (lon, lat), highest priority zone first."""
    from pyspark.sql.functions import pandas_udf
    ordered = sorted(zones, key=lambda z: PRIORITY.get(z["zone_type"], 9))
    ids = [z["zone_id"] for z in ordered]
    wkts = [z["geometry_wkt"] for z in ordered]

    @pandas_udf("string")
    def assign(lon: pd.Series, lat: pd.Series) -> pd.Series:
        import numpy as np
        import shapely
        geoms = shapely.from_wkt(wkts)
        out = np.full(len(lon), None, dtype=object)
        x, y = lon.to_numpy(dtype=float), lat.to_numpy(dtype=float)
        for zid, g in zip(ids, geoms):
            hit = shapely.contains_xy(g, x, y) & (out == None)  # noqa: E711
            out[hit] = zid
        return pd.Series(out)
    return assign


def zoned_positions(silver: DataFrame, zones: list[dict], cfg: dict) -> DataFrame:
    vt = cfg["vessel_types"]
    until = cfg["periods"]["data_until"].replace("Z", "")
    types = F.create_map(*[x for z in zones for x in (F.lit(z["zone_id"]), F.lit(z["zone_type"]))])
    df = (silver.where(F.col("vessel_type").between(vt["min"], vt["max"])
                       & (F.col("event_time") <= F.lit(until).cast("timestamp")))
          .withColumn("zone_id", zone_udf(zones)(F.col("lon"), F.col("lat"))))
    return (df.withColumn("zone_type", types[F.col("zone_id")])
            .withColumn("vessel_type_group", type_group(F.col("vessel_type")))
            .select(*[f.name for f in POSITIONS_SCHEMA.fields]))


def episodes_fn(rules: Rules):
    """applyInPandas function: replays one vessel's micro-batch on its saved state."""
    state_cols = [n for n, _ in STATE_FIELDS if n != "mmsi_hash"]

    def fn(pdf):
        mmsi = pdf["mmsi_hash"].iloc[0]
        first = pdf.iloc[0]
        prev = {c: (None if pd.isna(first[f"s_{c}"]) else first[f"s_{c}"]) for c in state_cols}
        state = VesselState.from_row(mmsi, prev)
        pos = pdf.sort_values("event_time").to_dict("records")
        state, touched = run_vessel(state, pos, rules)
        rows = []
        for ep in touched:
            r = {k: getattr(ep, k) for k, _ in EPISODE_FIELDS if k != "vessel_type_group"}
            r["vessel_type_group"] = ("cargo" if ep.vessel_type is not None and 70 <= ep.vessel_type <= 79
                                      else "tanker" if ep.vessel_type is not None else None)
            rows.append(dict(r, kind="episode"))
        s = state.to_row()
        rows.append({"kind": "state", "mmsi_hash": mmsi, **{f"s_{c}": s[c] for c in state_cols}})
        out = pd.DataFrame(rows, columns=[f.name for f in UDF_SCHEMA.fields])
        for f in UDF_SCHEMA.fields:          # pandas -> Arrow: explicit, nullable column types
            if isinstance(f.dataType, IntegerType):
                out[f.name] = pd.to_numeric(out[f.name], errors="coerce").astype("Int32")
            elif isinstance(f.dataType, TimestampType):
                out[f.name] = pd.to_datetime(out[f.name], errors="coerce")
            elif isinstance(f.dataType, DoubleType):
                out[f.name] = pd.to_numeric(out[f.name], errors="coerce").astype("float64")
            else:
                out[f.name] = out[f.name].astype(object).where(out[f.name].notna(), None)
        return out
    return fn


def run_episodes(positions: DataFrame, prev_state: DataFrame, rules: Rules) -> tuple[DataFrame, DataFrame]:
    """Returns (episodes touched, new vessel states)."""
    prev = prev_state.select("mmsi_hash", *[F.col(n).alias(f"s_{n}") for n, _ in STATE_FIELDS
                                            if n != "mmsi_hash"])
    joined = positions.join(prev, "mmsi_hash", "left")
    out = joined.groupBy("mmsi_hash").applyInPandas(episodes_fn(rules), UDF_SCHEMA)
    episodes = out.where("kind = 'episode'").select(*[n for n, _ in EPISODE_FIELDS])
    states = out.where("kind = 'state'").select(
        "mmsi_hash", *[F.col(f"s_{n}").alias(n) for n, _ in STATE_FIELDS if n != "mmsi_hash"])
    return episodes, states


def effective_capacity(zones: list[dict]) -> dict[str, int]:
    cap = {}
    for z in zones:
        c = z["capacity"] or 0
        cap[z["zone_id"]] = 0 if z["berth_state"] == "closed" else (c + 1) // 2 if z["berth_state"] == "reduced" else c
    cap["ALL"] = sum(cap.values())
    return cap


def congestion_cube(spark: SparkSession, positions: DataFrame, episodes: DataFrame, zones: list[dict],
                    h0: datetime, h1: datetime, rules: Rules) -> DataFrame:
    """Hourly KPIs for hours in [h0, h1]; GROUP BY hour, CUBE(zone, type group); 'ALL' = subtotal."""
    lo, hi = F.lit(h0).cast("timestamp"), F.lit(h1).cast("timestamp")
    waiting_types = list(rules.waiting_zone_types)
    # positions outside every zone are left out: a NULL zone_id would collide with the 'ALL' subtotal
    pos_h = (positions.where(F.date_trunc("hour", "event_time").between(lo, hi) & F.col("zone_id").isNotNull())
             .select(F.date_trunc("hour", "event_time").alias("hour_utc"), "mmsi_hash", "zone_id",
                     "zone_type", "vessel_type_group").distinct())
    ep = episodes.select("mmsi_hash", F.date_trunc("hour", "wait_start").alias("w0"),
                         F.coalesce("berth_time", "last_seen").alias("w1"))
    flagged = (pos_h.alias("p").join(ep.alias("e"), (F.col("p.mmsi_hash") == F.col("e.mmsi_hash"))
                                     & (F.col("p.hour_utc") >= F.col("e.w0"))
                                     & (F.col("p.hour_utc") <= F.col("e.w1")), "left")
               .select("p.*", (F.col("e.w0").isNotNull() & F.col("p.zone_type").isin(waiting_types))
                       .alias("waiting"))
               .groupBy("hour_utc", "mmsi_hash", "zone_id", "vessel_type_group")
               .agg(F.max("waiting").alias("waiting")))
    flagged.createOrReplaceTempView("_pos_h")
    episodes.createOrReplaceTempView("_episodes")
    presence = spark.sql("""
        SELECT hour_utc, coalesce(zone_id, 'ALL') AS zone_id,
               coalesce(vessel_type_group, 'ALL') AS vessel_type_group,
               count(DISTINCT mmsi_hash) AS vessels_present,
               count(DISTINCT CASE WHEN waiting THEN mmsi_hash END) AS vessels_waiting
        FROM _pos_h GROUP BY hour_utc, CUBE(zone_id, vessel_type_group)""")
    arrivals = spark.sql(f"""
        SELECT date_trunc('hour', wait_start) AS hour_utc, coalesce(zone_id, 'ALL') AS zone_id,
               coalesce(vessel_type_group, 'ALL') AS vessel_type_group, count(*) AS arrivals
        FROM _episodes WHERE date_trunc('hour', wait_start) BETWEEN TIMESTAMP'{h0}' AND TIMESTAMP'{h1}'
        GROUP BY date_trunc('hour', wait_start), CUBE(zone_id, vessel_type_group)""")
    berthings = spark.sql(f"""
        SELECT date_trunc('hour', berth_time) AS hour_utc, coalesce(berth_zone_id, 'ALL') AS zone_id,
               coalesce(vessel_type_group, 'ALL') AS vessel_type_group, count(*) AS berthings,
               round(avg(wait_hours), 2) AS avg_dwell_hours
        FROM _episodes WHERE state = 'berthed'
          AND date_trunc('hour', berth_time) BETWEEN TIMESTAMP'{h0}' AND TIMESTAMP'{h1}'
        GROUP BY date_trunc('hour', berth_time), CUBE(berth_zone_id, vessel_type_group)""")
    keys = ["hour_utc", "zone_id", "vessel_type_group"]
    cap = effective_capacity(zones)
    cap_df = spark.createDataFrame([(k, int(v)) for k, v in cap.items()], "zone_id string, capacity_available long")
    cube = (presence.join(arrivals, keys, "full").join(berthings, keys, "full")
            .join(cap_df, "zone_id", "left")
            .fillna(0, ["vessels_present", "vessels_waiting", "arrivals", "berthings"])
            .withColumn("occupancy_pct", F.when(F.col("capacity_available") > 0,
                        F.round(F.col("vessels_present") * 100.0 / F.col("capacity_available"), 1))))
    return cube.select(*[f.name for f in CUBE_SCHEMA.fields])


# ------------------------------------------------------------------ live predictions
def score_open_episodes(model, version, open_eps: DataFrame, cube: DataFrame, berth_ids: list[str],
                        episodes: DataFrame) -> DataFrame:
    """open_eps: episodes + t (scoring time) -> rows of gold_wait_predictions."""
    rem = F.greatest(F.col("prediction_raw"), F.lit(0.0))
    return (model.transform(add_features(open_eps, cube, berth_ids, episodes))
            .select("episode_id", "mmsi_hash", "zone_id", "vessel_type_group", "state", "wait_start",
                    F.col("t").alias("scored_at"), "elapsed_h", rem.alias("predicted_remaining_h"),
                    F.timestamp_seconds(F.col("t").cast("double") + rem * 3600).alias("predicted_berth_time"),
                    F.lit(str(version)).alias("model_version")))


class Predictor:
    """The model registered as <name>@<alias> in MLflow, reloaded when the alias moves to another
    version (checked at most every `check_s` seconds). No model yet -> no prediction, no error."""

    def __init__(self, name: str = "waiting_time_model", alias: str = "reference", check_s: int = 60):
        self.name, self.alias, self.check_s = name, alias, check_s
        self.model, self.version, self.checked, self.warned = None, None, 0.0, False

    def get(self):
        if time.time() - self.checked < self.check_s:
            return self.model, self.version
        self.checked = time.time()
        try:
            import mlflow.spark
            from mlflow.tracking import MlflowClient
            mv = MlflowClient().get_model_version_by_alias(self.name, self.alias)
            if mv.version != self.version:
                self.model = mlflow.spark.load_model(f"models:/{self.name}/{mv.version}")
                self.version = mv.version
                print(f"[gold] model {self.name} v{mv.version} (@{self.alias}) loaded", flush=True)
        except Exception as e:   # MLflow down or no model registered yet: keep the current one
            if not self.warned:
                print(f"[gold] no model {self.name}@{self.alias} yet ({type(e).__name__}): "
                      "predictions skipped", flush=True)
                self.warned = True
        return self.model, self.version


# ------------------------------------------------------------------ micro-batch handler
class Gold:
    def __init__(self, spark: SparkSession, space: str, version: str, rules_file: str):
        self.spark, self.space, self.version = spark, space, version
        self.rules, self.cfg = load_rules(rules_file)
        self.ops = Ops("gold", space, version)
        self.path = {t: table_path("gold", space, version, t) for t in TABLES}
        self.zones_path = table_path("silver", space, version, "silver_zones")
        kp = self.cfg["periods"]
        self.kpi_from = datetime.fromisoformat(kp["kpi_from"].replace("Z", ""))
        self.kpi_until = datetime.fromisoformat(kp["kpi_until"].replace("Z", ""))
        self.predictor = Predictor()
        # sweep + predictions: at most every `housekeeping` of event time (both read whole tables;
        # a ship's remaining wait does not need refreshing every 10 s). Compaction every N batches.
        self.housekeeping = timedelta(minutes=30)
        self.last_housekeeping = None
        self.compact_every = 20
        self.batches = 0

    def compact(self) -> None:
        """Rewrites the small Gold tables into few files (MERGE every batch leaves many small ones)."""
        for t in ("gold_waiting_episodes", "gold_vessel_state", "gold_wait_predictions", "gold_congestion_hourly"):
            DeltaTable.forPath(self.spark, self.path[t]).optimize().executeCompaction()

    def zones(self) -> list[dict]:
        rows = (self.spark.read.format("delta").load(self.zones_path)
                .select("zone_id", "zone_type", "capacity", "berth_state", "geometry_wkt").collect())
        return [r.asDict() for r in rows]

    def batch(self, silver: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        zones = self.zones()
        if not zones:
            print(f"[gold] batch {batch_id}: no zone in silver_zones yet, skipped", flush=True)
            raise RuntimeError("silver_zones is empty: load the zones and run ingest first")
        pos = zoned_positions(silver, zones, self.cfg).persist()
        steps, mark = {}, [time.time()]

        def lap(name):   # time of each step, printed with the batch (where the latency goes)
            now = time.time()
            steps[name] = now - mark[0]
            mark[0] = now
        try:
            stats = pos.agg(F.count("*").alias("n"), F.min("event_time").alias("t0"),
                            F.max("event_time").alias("t1")).first()
            if not stats["n"]:
                return
            lap("zones")
            dates = [r[0] for r in pos.select("event_date").distinct().collect()]
            in_dates = ", ".join(f"DATE'{d}'" for d in dates)
            (DeltaTable.forPath(self.spark, self.path["gold_vessel_positions"]).alias("t")
             .merge(pos.alias("s"), f"t.event_date IN ({in_dates}) AND t.mmsi_hash = s.mmsi_hash "
                                    "AND t.event_time = s.event_time")
             .whenNotMatchedInsertAll().execute())
            lap("positions")

            vessels = pos.select("mmsi_hash").distinct()
            state_tbl = DeltaTable.forPath(self.spark, self.path["gold_vessel_state"])
            prev = state_tbl.toDF().join(vessels, "mmsi_hash")
            episodes, states = run_episodes(pos, prev, self.rules)
            episodes = episodes.persist()
            states = states.persist()
            n_ep = episodes.count()
            (DeltaTable.forPath(self.spark, self.path["gold_waiting_episodes"]).alias("t")
             .merge(episodes.alias("s"), "t.episode_id = s.episode_id")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
            (state_tbl.alias("t").merge(states.alias("s"), "t.mmsi_hash = s.mmsi_hash")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

            lap("episodes")
            # sweep: episodes silent for too long, relative to the latest event time of the stream
            housekeeping = (self.last_housekeeping is None
                            or stats["t1"] - self.last_housekeeping >= self.housekeeping)
            if housekeeping:
                cutoff = stats["t1"] - self.rules.silence
                DeltaTable.forPath(self.spark, self.path["gold_waiting_episodes"]).update(
                    f"state IN ('waiting', 'in_transit') AND last_seen < TIMESTAMP'{cutoff}'",
                    {"state": F.lit("abandoned")})
                state_tbl.update(f"ep_id IS NOT NULL AND ep_last_seen < TIMESTAMP'{cutoff}'",
                                 {"ep_id": F.lit(None).cast("string"), "ep_json": F.lit(None).cast("string"),
                                  "ep_last_seen": F.lit(None).cast("timestamp"),
                                  "stat_since": F.lit(None).cast("timestamp"),
                                  "stat_zone": F.lit(None).cast("string")})

            lap("sweep")
            # cube: hours touched by this batch (episodes may reach back to their wait_start)
            ep_min = episodes.agg(F.min("wait_start")).first()[0]
            h0 = min(x for x in (stats["t0"], ep_min) if x is not None).replace(minute=0, second=0, microsecond=0)
            h1 = stats["t1"].replace(minute=0, second=0, microsecond=0)
            h0, h1 = max(h0, self.kpi_from), min(h1, self.kpi_until)
            if h0 <= h1:
                all_eps = self.spark.read.format("delta").load(self.path["gold_waiting_episodes"])
                all_pos = (self.spark.read.format("delta").load(self.path["gold_vessel_positions"])
                           .where(F.col("event_date").between(F.lit(h0.date()), F.lit(h1.date()))))
                cube = congestion_cube(self.spark, all_pos, all_eps, zones, h0, h1, self.rules)
                (cube.write.format("delta").mode("overwrite")
                 .option("replaceWhere", f"hour_utc >= TIMESTAMP'{h0}' AND hour_utc <= TIMESTAMP'{h1}'")
                 .save(self.path["gold_congestion_hourly"]))
            lap("cube")
            n_pred = self.predict(zones, stats["t1"]) if housekeeping else 0
            if housekeeping:
                self.last_housekeeping = stats["t1"]
            lap("predict")
            self.batches += 1
            if self.batches % self.compact_every == 0:
                self.compact()
                lap("compact")
            cube_txt = f"cube {h0:%Y-%m-%d %H}h..{h1:%Y-%m-%d %H}h" if h0 <= h1 else "cube: outside KPI period"
            print(f"[gold] batch {batch_id}: {stats['n']} positions, {n_ep} episodes touched, {cube_txt}, "
                  f"{n_pred} predictions, {time.time() - t0:.1f}s "
                  f"({', '.join(f'{k} {v:.0f}s' for k, v in steps.items())})", flush=True)
        finally:
            pos.unpersist()

    def predict(self, zones: list[dict], now: datetime) -> int:
        """Remaining wait of every open episode at `now` (latest event time of the batch), with the
        @reference model -> gold_wait_predictions (one row per episode, the latest prediction)."""
        model, version = self.predictor.get()
        hour = now.replace(minute=0, second=0, microsecond=0)
        if model is None or not (self.kpi_from <= hour <= self.kpi_until):
            return 0   # the congestion features only exist over the KPI period
        all_eps = self.spark.read.format("delta").load(self.path["gold_waiting_episodes"])
        open_eps = (all_eps.where(F.col("state").isin("waiting", "in_transit"))
                    .withColumn("t", F.lit(now).cast("timestamp")))
        cube = (self.spark.read.format("delta").load(self.path["gold_congestion_hourly"])
                .where(F.col("hour_utc").between(F.lit(hour - timedelta(hours=169)), F.lit(hour))))
        berth_ids = [z["zone_id"] for z in zones if z["zone_type"] == "berth"]
        pred = (score_open_episodes(model, version, open_eps, cube, berth_ids, all_eps)
                .dropDuplicates(["episode_id"]).persist())   # MERGE needs one source row per episode
        try:
            n = pred.count()
            if n:
                (DeltaTable.forPath(self.spark, self.path["gold_wait_predictions"]).alias("t")
                 .merge(pred.alias("s"), "t.episode_id = s.episode_id")
                 .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
            return n
        finally:
            pred.unpersist()


def reset_gold(spark: SparkSession, space: str, version: str) -> None:
    """Drops the Gold tables and the Gold checkpoint of one space/version (Gold is derived data:
    it is always recomputable from Silver). Silver, Bronze and Kafka are not touched."""
    db = metastore_db("gold", space)
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    for table in TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {db}.{table}_{version}")
    for p in [table_path("gold", space, version, t) for t in TABLES] + [checkpoint_path(space, version, "gold")]:
        path = jvm.org.apache.hadoop.fs.Path(p)
        path.getFileSystem(conf).delete(path, True)
        print(f"[gold] reset: deleted {p}", flush=True)


def backfill(spark: SparkSession, job: "Gold", silver_path: str, chunk_days: int) -> int:
    """History load in event-time order, from a fixed Silver snapshot, in chunks of consecutive days.
    The vessel state machine ignores messages older than the last one seen for a vessel, so the
    history must not be fed in file order (a Kafka replay mixes days across micro-batches); inside a
    chunk, positions are sorted per vessel. Resumable: restarts at the last day present in
    gold_vessel_positions (that day is replayed; every write is idempotent and older messages are
    ignored by the state machine). Returns the Silver version that was processed."""
    v = DeltaTable.forPath(spark, silver_path).history(1).select("version").first()[0]
    snap = spark.read.format("delta").option("versionAsOf", v).load(silver_path)
    dates = sorted(r[0] for r in snap.select("event_date").distinct().collect() if r[0] is not None)
    if not dates:
        raise SystemExit(f"[gold] backfill: Silver is empty ({silver_path}): load the data first "
                         "(simulator, then the ingest service), then run the backfill again")
    done = (spark.read.format("delta").load(job.path["gold_vessel_positions"])
            .agg(F.max("event_date")).first()[0])
    todo = [d for d in dates if done is None or d >= done]
    print(f"[gold] backfill: Silver version {v}, {len(dates)} days {dates[0]}..{dates[-1]}"
          + (f", resuming at {done} ({len(todo)} days left)" if done else ""), flush=True)
    chunks = [todo[i:i + chunk_days] for i in range(0, len(todo), chunk_days)]
    for i, chunk in enumerate(chunks, 1):
        print(f"[gold] backfill chunk {i}/{len(chunks)}: {chunk[0]}..{chunk[-1]}", flush=True)
        job.batch(snap.where(F.col("event_date").between(F.lit(chunk[0]), F.lit(chunk[-1]))), i)
    return v


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], required=True)
    p.add_argument("--version", default="v1")
    p.add_argument("--mode", choices=["batch", "continuous", "backfill"], default="batch",
                   help="backfill: history day by day in event-time order, then hand over to the stream")
    p.add_argument("--reset", action="store_true",
                   help="backfill only: drop the Gold tables and checkpoint of this space/version first")
    p.add_argument("--backfill-days", type=int, default=7, help="days of history per backfill batch")
    p.add_argument("--rules", default=str(ROOT / "config" / "rules_v1.yml"))
    p.add_argument("--trigger-seconds", type=int, default=10)
    p.add_argument("--max-bytes", default="32m",
                   help="Silver data per Gold micro-batch (Delta maxBytesPerTrigger)")
    a = p.parse_args()
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    spark = spark_session(f"gold-{a.space}-{a.version}")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4" if a.mode != "continuous" else "2")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    silver_path = table_path("silver", a.space, a.version, "silver_ais_clean")
    ck = checkpoint_path(a.space, a.version, "gold")

    start_version = None
    if a.mode == "backfill":
        if a.reset:
            reset_gold(spark, a.space, a.version)
        jvm = spark._jvm
        ck_path = jvm.org.apache.hadoop.fs.Path(ck)
        if ck_path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(ck_path):
            raise SystemExit(f"{ck} exists: Gold already started for {a.space}/{a.version}. "
                             "Use --reset to rebuild it, or --mode continuous to resume.")
    ensure_tables(spark, a.space, a.version)
    job = Gold(spark, a.space, a.version, a.rules)
    spark.streams.addListener(progress_listener(job.ops))

    if a.mode == "backfill":
        t0 = time.time()
        v = backfill(spark, job, silver_path, a.backfill_days)
        job.compact()
        latest = DeltaTable.forPath(spark, silver_path).history(1).select("version").first()[0]
        start_version = str(v + 1) if latest > v else "latest"
        print(f"[gold] backfill done in {(time.time() - t0) / 60:.1f} min; "
              f"stream checkpoint starts at Silver version {start_version}", flush=True)

    reader = spark.readStream.format("delta").option("maxBytesPerTrigger", a.max_bytes)
    if start_version is not None:   # only read when the checkpoint is created
        reader = reader.option("startingVersion", start_version)
    src = reader.load(silver_path)
    w = (src.writeStream.queryName("gold").foreachBatch(job.batch).option("checkpointLocation", ck))
    w = (w.trigger(processingTime=f"{a.trigger_seconds} seconds") if a.mode == "continuous"
         else w.trigger(availableNow=True))
    q = w.start()
    q.awaitTermination()
    if a.mode in ("batch", "backfill"):
        for t in TABLES:
            n = spark.read.format("delta").load(job.path[t]).count()
            print(f"GOLD OK gold_{a.space}.{t}_{a.version}: {n} rows", flush=True)
        eps = spark.read.format("delta").load(job.path["gold_waiting_episodes"])
        eps.groupBy("state").agg(F.count("*").alias("n"), F.round(F.avg("wait_hours"), 1).alias("avg_wait_h")) \
            .orderBy("state").show(truncate=False)


if __name__ == "__main__":
    main()

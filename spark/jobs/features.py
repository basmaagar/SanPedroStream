"""Features of the waiting-time model (cahier des charges §7): one row per (waiting episode, snapshot time).

A snapshot is what the port knows about a waiting vessel at time t:
  - the vessel: zone where it waits, type group, length, width, draft
  - its wait so far: elapsed_h = t - wait_start
  - the port on the last COMPLETE hour before t (gold_congestion_hourly; the hour of t is not
    finished yet, so it would leak the future): vessels waiting (all zones and its zone), berth
    occupancy and capacity (berth closures), arrivals and berthings over the 24 h up to that hour
  - calendar: hour of day and day of week in local time of the port (America/Los_Angeles)
  - its place in the queue at t: ships that started waiting before it and are still waiting
    (all, and of its type group), berthings over the last 7 days, and queue_eta_h = queue ahead /
    berthing rate (the time a first-come-first-served queue would take to reach it)
Target (training only): remaining_h = berth_time - t.

The same function builds the training set (berthed episodes, snapshots every `step_hours`) and the
rows to score in the stream (open episodes, one snapshot at "now"), so features never drift apart.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATEGORICAL = ["zone_id", "vessel_type_group"]
NUMERIC = ["elapsed_h", "length", "width", "draft", "hour_of_day", "day_of_week",
           "waiting_total", "waiting_zone", "berth_present", "berth_capacity", "berth_occupancy",
           "arrivals_24h", "berthings_24h", "berthings_7d", "queue_ahead", "queue_ahead_group",
           "queue_eta_h"]
LABEL = "remaining_h"
LOCAL_TZ = "America/Los_Angeles"


def port_hourly(cube: DataFrame, berth_zone_ids: list[str]) -> DataFrame:
    """Port-level context per hour, from the congestion cube (rows with vessel_type_group = 'ALL')."""
    c = cube.where(F.col("vessel_type_group") == "ALL")
    total = (c.where(F.col("zone_id") == "ALL")
             .select("hour_utc", F.col("vessels_waiting").alias("waiting_total"),
                     F.col("arrivals").alias("arrivals_1h"), F.col("berthings").alias("berthings_1h")))
    berths = (c.where(F.col("zone_id").isin(berth_zone_ids)).groupBy("hour_utc")
              .agg(F.sum("vessels_present").alias("berth_present"),
                   F.sum("capacity_available").alias("berth_capacity")))
    order = F.col("hour_utc").cast("long")
    w24 = Window.orderBy(order).rangeBetween(-23 * 3600, 0)
    w7d = Window.orderBy(order).rangeBetween(-167 * 3600, 0)
    return (total.join(berths, "hour_utc", "full")
            .fillna(0, ["waiting_total", "arrivals_1h", "berthings_1h", "berth_present"])
            .withColumn("arrivals_24h", F.sum("arrivals_1h").over(w24))
            .withColumn("berthings_24h", F.sum("berthings_1h").over(w24))
            .withColumn("berthings_7d", F.sum("berthings_1h").over(w7d))
            .withColumn("berth_occupancy", F.when(F.col("berth_capacity") > 0,
                                                  F.col("berth_present") / F.col("berth_capacity")))
            .drop("arrivals_1h", "berthings_1h"))


def zone_hourly(cube: DataFrame) -> DataFrame:
    return (cube.where((F.col("vessel_type_group") == "ALL") & (F.col("zone_id") != "ALL"))
            .select("hour_utc", "zone_id", F.col("vessels_waiting").alias("waiting_zone")))


def queue_position(snaps: DataFrame, episodes: DataFrame) -> DataFrame:
    """(episode_id, t) -> ships that started waiting before this one and are still waiting at t.
    Still waiting at t = not berthed yet (berth_time > t) or, never berthed, still seen after t or
    still open. Uses only what is known at t, so it is the same in training and in the stream."""
    o = episodes.select(F.col("episode_id").alias("o_id"), F.col("wait_start").alias("o_start"),
                        F.col("berth_time").alias("o_berth"), F.col("last_seen").alias("o_last"),
                        F.col("state").alias("o_state"), F.col("vessel_type_group").alias("o_group"))
    k = snaps.select("episode_id", "t", "wait_start", "vessel_type_group").distinct()
    t = F.col("t")
    still = ((F.col("o_berth") > t) | (F.col("o_berth").isNull()
                                       & ((F.col("o_last") > t) | F.col("o_state").isin("waiting", "in_transit"))))
    cond = (F.col("o_start") < F.col("wait_start")) & (F.col("o_id") != F.col("episode_id")) & still
    return (k.join(F.broadcast(o), cond, "left")
            .groupBy("episode_id", "t")
            .agg(F.count("o_id").alias("queue_ahead"),
                 F.sum(F.when(F.col("o_group") == F.col("vessel_type_group"), 1).otherwise(0))
                 .alias("queue_ahead_group")))


def training_snapshots(episodes: DataFrame, step_hours: int, first_after_minutes: int,
                       max_wait_hours: float | None = None) -> DataFrame:
    """Berthed episodes -> one row every `step_hours`, from the moment the episode is known
    (wait_start + first_after_minutes) until berthing (excluded). Episodes longer than
    max_wait_hours (ships laid up or anchored for other reasons than the queue) are left out."""
    b = episodes.where((F.col("state") == "berthed") & F.col("berth_time").isNotNull()
                       & (F.col("berth_time") > F.col("wait_start")))
    if max_wait_hours:
        b = b.where(F.col("wait_hours") <= max_wait_hours)
    first = F.col("wait_start") + F.expr(f"INTERVAL {first_after_minutes} MINUTES")
    snaps = (b.withColumn("t", F.explode(F.sequence(first, F.col("berth_time"),
                                                     F.expr(f"INTERVAL {step_hours} HOURS"))))
             .where(F.col("t") < F.col("berth_time")))
    return snaps.withColumn(LABEL, (F.col("berth_time").cast("double") - F.col("t").cast("double")) / 3600.0)


def add_features(snaps: DataFrame, cube: DataFrame, berth_zone_ids: list[str],
                 episodes: DataFrame) -> DataFrame:
    """snaps: episode columns + t (snapshot time); episodes: all the episodes (queue position).
    Adds the model features."""
    local = F.from_utc_timestamp("t", LOCAL_TZ)
    s = (snaps.withColumn("hour_utc", F.date_trunc("hour", "t") - F.expr("INTERVAL 1 HOUR"))
         .withColumn("elapsed_h", (F.col("t").cast("double") - F.col("wait_start").cast("double")) / 3600.0)
         .withColumn("hour_of_day", F.hour(local).cast("double"))
         .withColumn("day_of_week", F.dayofweek(local).cast("double")))
    out = (s.join(port_hourly(cube, berth_zone_ids), "hour_utc", "left")
           .join(zone_hourly(cube), ["hour_utc", "zone_id"], "left")
           .join(queue_position(snaps, episodes), ["episode_id", "t"], "left")
           .fillna(0, ["waiting_total", "waiting_zone", "berth_present", "arrivals_24h", "berthings_24h",
                       "berthings_7d", "queue_ahead", "queue_ahead_group"])
           .withColumn("queue_eta_h", F.col("queue_ahead")
                       / F.greatest(F.col("berthings_7d") / 168.0, F.lit(0.05))))
    for c in NUMERIC:
        out = out.withColumn(c, F.col(c).cast("double"))
    return out.withColumn("vessel_type_group", F.coalesce("vessel_type_group", F.lit("unknown")))
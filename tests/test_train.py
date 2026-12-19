"""End-to-end test of the model training on synthetic Gold tables (local Spark, MLflow in a temp dir).

  python tests/test_train.py        (Java 17, pyspark 3.5, mlflow 2.19)
Checks: snapshots and labels, no snapshot at or after berthing, the 3 algorithms + median reference
are logged, the winner beats the median reference, is registered and gets the alias @reference,
and the registered model loads back and scores new rows.
"""
import math
import os
import random
import shutil
import sys
import tempfile
from datetime import datetime, timedelta
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

tmp = tempfile.mkdtemp(prefix="sanpedro_train_")
os.environ["MLFLOW_TRACKING_URI"] = f"sqlite:///{tmp}/mlflow.db"
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.chdir(tmp)   # MLflow artifacts (./mlruns) go to the temp dir, not into the repository

import mlflow  # noqa: E402
import yaml  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from spark.jobs import train  # noqa: E402
from spark.jobs.features import LABEL, add_features, training_snapshots  # noqa: E402
from spark.jobs.gold import CUBE_SCHEMA, EPISODES_SCHEMA  # noqa: E402

mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
         .config("spark.driver.memory", "2g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
cfg = yaml.safe_load(open(os.path.join(ROOT, "config", "rules_v2.yml"), encoding="utf-8"))
rnd = random.Random(7)

H0, H1 = datetime(2021, 9, 1), datetime(2021, 11, 16)
def level(h):  # synthetic congestion: waits are long when many ships wait
    return 40 + 30 * math.sin((h - H0).total_seconds() / 86400 / 9)

# --- cube: ALL/ALL, the 2 berths and 2 waiting zones, every hour
cube, h = [], H0
while h < H1:
    lv = level(h)
    cube.append((h, "ALL", "ALL", int(lv + 40), int(lv), None, None, rnd.randint(0, 3), rnd.randint(0, 3), None))
    for z, cap in (("BERTH_LA", 25), ("BERTH_LB_WEST", 20)):
        cube.append((h, z, "ALL", rnd.randint(10, cap), 0, cap, None, 0, rnd.randint(0, 2), None))
    for z in ("ANCH_F", "WAIT_OFFSHORE"):
        cube.append((h, z, "ALL", int(lv / 2), int(lv / 2), 10, None, 0, 0, None))
    h += timedelta(hours=1)
cube_df = spark.createDataFrame(cube, CUBE_SCHEMA)

# --- episodes: berthed ones (wait depends on congestion and size) + abandoned ones (ignored)
eps = []
for i in range(400):
    ws = H0 - timedelta(days=5) + timedelta(hours=rnd.uniform(0, 24 * 75))
    group = rnd.choice(["cargo", "tanker"])
    length = rnd.uniform(150, 400)
    wait = max(2.0, 2.2 * level(max(ws, H0)) + 0.1 * length + (20 if group == "tanker" else 0) + rnd.gauss(0, 8))
    bt = ws + timedelta(hours=wait)
    eps.append((f"e{i:04d}", f"m{i:04d}", 70 if group == "cargo" else 80, group, length, length / 7, 12.0,
                rnd.choice(["ANCH_F", "WAIT_OFFSHORE"]), "berthed", ws, ws + timedelta(hours=wait - 1), bt,
                "BERTH_LA", bt + timedelta(minutes=30), round(wait, 3)))
for i in range(50):
    ws = H0 + timedelta(hours=rnd.uniform(0, 24 * 70))
    eps.append((f"a{i:04d}", f"n{i:04d}", 70, "cargo", 200.0, 30.0, 10.0, "ANCH_F", "abandoned", ws,
                None, None, None, ws + timedelta(hours=30), None))
eps_df = spark.createDataFrame(eps, EPISODES_SCHEMA)

# --- features: labels and snapshot bounds
snaps = training_snapshots(eps_df, 2, 60)
assert snaps.where("state != 'berthed'").count() == 0
assert snaps.where(f"t >= berth_time OR {LABEL} <= 0").count() == 0
assert snaps.where("t < wait_start + INTERVAL 60 MINUTES").count() == 0
one = snaps.where("episode_id = 'e0000'").orderBy("t").first()
assert abs(one[LABEL] - ((one["berth_time"] - one["t"]).total_seconds() / 3600)) < 1e-6
feats = add_features(snaps, cube_df, ["BERTH_LA", "BERTH_LB_WEST"], eps_df)
r = feats.where("t >= TIMESTAMP'2021-09-10'").orderBy("t").first()
assert r["hour_utc"] == r["t"].replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
assert r["waiting_total"] > 0 and r["berth_capacity"] == 45 and 0 <= r["berth_occupancy"] <= 1
assert abs(r["elapsed_h"] - (r["t"] - r["wait_start"]).total_seconds() / 3600) < 1e-6
# queue position = brute force over the episodes
ep_rows = eps_df.collect()
for r in feats.orderBy(F.rand(3)).limit(25).collect():
    def still(o):
        if o["berth_time"] is not None:
            return o["berth_time"] > r["t"]
        return o["last_seen"] > r["t"] or o["state"] in ("waiting", "in_transit")
    ahead = [o for o in ep_rows if o["episode_id"] != r["episode_id"] and o["wait_start"] < r["wait_start"] and still(o)]
    assert r["queue_ahead"] == len(ahead), (r["queue_ahead"], len(ahead))
    assert r["queue_ahead_group"] == sum(o["vessel_type_group"] == r["vessel_type_group"] for o in ahead)
    assert r["berthings_7d"] >= r["berthings_24h"]
print("features OK:", feats.count(), "snapshots (queue position checked on 25 of them)")

# --- the whole comparison + registration
args = SimpleNamespace(space="full", version="vtest", step_hours=2, alias="reference", no_register=False,
                       families="linear_regression,random_forest,gbt")
res = train.run(eps_df, cube_df, ["BERTH_LA", "BERTH_LB_WEST"], cfg, args)
for fam in ("median_reference", "linear_regression", "random_forest", "gbt"):
    assert fam in res, res.keys()
win = res["registered"]["family"]
assert res[win]["val"]["mae"] == min(res[f]["val"]["mae"] for f in ("linear_regression", "random_forest", "gbt"))
assert res[win]["val"]["mae"] < res["median_reference"]["val"]["mae"], "winner must beat the median"

client = mlflow.tracking.MlflowClient()
mv = client.get_model_version_by_alias(train.MODEL_NAME, "reference")
assert str(mv.version) == str(res["registered"]["version"]), (mv.version, res["registered"])
assert mv.tags["family"] == win, mv.tags
exp = client.get_experiment_by_name(train.EXPERIMENT)
runs = client.search_runs([exp.experiment_id])
assert len(runs) == 1 + 3 + 6, len(runs)        # median + 3 parents + 6 nested configurations

import mlflow.spark  # noqa: E402
model = mlflow.spark.load_model(f"models:/{train.MODEL_NAME}@reference")
scored = model.transform(feats.limit(5))
assert scored.where("prediction_raw IS NULL").count() == 0
# live scoring of open episodes (what gold.py does every micro-batch)
from spark.jobs.gold import PREDICTIONS_SCHEMA, score_open_episodes  # noqa: E402
now = datetime(2021, 10, 20, 12, 30)
open_eps = (eps_df.where("episode_id IN ('e0001', 'e0002', 'a0001')").withColumn("state", F.lit("waiting"))
            .withColumn("wait_start", F.lit(now - timedelta(hours=30)).cast("timestamp"))
            .withColumn("t", F.lit(now).cast("timestamp")))
pred = score_open_episodes(model, mv.version, open_eps, cube_df, ["BERTH_LA", "BERTH_LB_WEST"], eps_df)
assert [f.name for f in pred.schema.fields] == [f.name for f in PREDICTIONS_SCHEMA.fields]
rows = pred.collect()
assert len(rows) == 3 and all(r["predicted_remaining_h"] >= 0 and abs(r["elapsed_h"] - 30) < 1e-6 for r in rows)
assert all(abs((r["predicted_berth_time"] - r["scored_at"]).total_seconds() / 3600 - r["predicted_remaining_h"]) < 0.01
           for r in rows)
print("live scoring OK:", [round(r["predicted_remaining_h"], 1) for r in rows])
print(f"registered + reloaded OK: {win} v{mv.version}, val MAE {res[win]['val']['mae']:.1f} h "
      f"(median {res['median_reference']['val']['mae']:.1f} h)")
spark.stop()
shutil.rmtree(tmp, ignore_errors=True)
print("TRAIN TEST PASSED")
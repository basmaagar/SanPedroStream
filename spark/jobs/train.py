"""Waiting-time model: 3 algorithms compared in MLflow, the best one registered as @reference.

Target: hours remaining before berthing for a vessel waiting at anchor (features: features.py).

Time-based validation (config/rules_*.yml, periods), never a random split:
  selection : expanding window over validation_from..train_until (October), 2 folds:
              fit on everything before Oct 1 -> score Oct 1-16, fit before Oct 16 -> score Oct 16-31;
              a configuration is judged on the mean of the 2 folds (val_mae, val_rmse, val_r2)
  final     : refit the chosen configuration on everything up to train_until (Sept + Oct),
              score once on the test period (Nov 1-15), never used for any choice
Models (Spark MLlib), each fitted on the hours (raw) and on log(1 + hours):
  linear_regression (baseline), random_forest, gbt  + a constant "median" reference
Berthed episodes longer than model.max_train_wait_hours (rules file) are left out.
MLflow (experiment "waiting_time"): one parent run per algorithm, one nested run per configuration;
the parent run holds the refitted model and its test metrics. The algorithm with the lowest
validation MAE is registered as waiting_time_model and gets the alias "reference", provided it
beats the median reference on validation (otherwise the alias is not moved).

  spark-submit --master local[2] spark/jobs/train.py --space full --version v3 --rules config/rules_v2.yml
"""
from __future__ import annotations

import argparse
import json
import os
import tempfile
import sys
import time
from datetime import datetime
from pathlib import Path

import yaml
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer, StandardScaler, StringIndexer,
                                VectorAssembler)
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from spark.jobs.features import (CATEGORICAL, LABEL, NUMERIC, add_features,  # noqa: E402
                                 training_snapshots)

EXPERIMENT = "waiting_time"
MODEL_NAME = "waiting_time_model"
SEED = 42
# each algorithm is tried on the remaining hours (target "raw") and on log(1 + hours) (target "log":
# long waits weigh less, predictions are turned back into hours inside the saved pipeline)
_LR = {"regParam": 0.1, "elasticNetParam": 0.0}
_RF = {"numTrees": 100, "maxDepth": 10, "minInstancesPerNode": 5}
_GBT = {"maxIter": 100, "maxDepth": 5, "stepSize": 0.1, "subsamplingRate": 0.8}
FAMILIES = {
    "linear_regression": (LinearRegression, [{"target": "raw", **_LR}, {"target": "log", **_LR}]),
    "random_forest": (RandomForestRegressor, [{"target": "raw", **_RF}, {"target": "log", **_RF}]),
    "gbt": (GBTRegressor, [{"target": "raw", **_GBT}, {"target": "log", **_GBT}]),
}
LABEL_LOG = "remaining_log"
METRICS = ("mae", "rmse", "r2")


def ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", ""))


def pipeline(family: str, params: dict) -> Pipeline:
    cls, _ = FAMILIES[family]
    params = dict(params)
    target = params.pop("target", "raw")
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    imp = Imputer(inputCols=NUMERIC, outputCols=[f"{c}_imp" for c in NUMERIC], strategy="median")
    num = [f"{c}_imp" for c in NUMERIC]
    if family == "linear_regression":   # one-hot + scaling for the linear model
        ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL],
                            outputCols=[f"{c}_ohe" for c in CATEGORICAL], handleInvalid="keep")
        asm = VectorAssembler(inputCols=[f"{c}_ohe" for c in CATEGORICAL] + num, outputCol="raw")
        scale = StandardScaler(inputCol="raw", outputCol="features", withMean=False, withStd=True)
        stages = idx + [imp, ohe, asm, scale]
    else:                               # trees: indexed categories, no scaling
        asm = VectorAssembler(inputCols=[f"{c}_idx" for c in CATEGORICAL] + num, outputCol="features")
        stages = idx + [imp, asm]
    extra = {"seed": SEED} if family != "linear_regression" else {}
    model = cls(featuresCol="features", labelCol=LABEL_LOG if target == "log" else LABEL,
                predictionCol="prediction_model", **extra, **params)
    if family != "linear_regression":
        model.setMaxBins(64)
    back = ("exp(prediction_model) - 1" if target == "log" else "prediction_model")
    to_hours = SQLTransformer(statement=f"SELECT *, {back} AS prediction_raw FROM __THIS__")
    return Pipeline(stages=stages + [model, to_hours])


def evaluate(pred: DataFrame) -> dict:
    """Metrics on predictions clipped at 0 h (a remaining wait is never negative)."""
    p = pred.withColumn("prediction", F.greatest(F.col("prediction_raw"), F.lit(0.0)))
    return {m: RegressionEvaluator(labelCol=LABEL, predictionCol="prediction", metricName=m).evaluate(p)
            for m in METRICS}


def importances(model, family: str) -> dict | None:
    last = model.stages[-2]
    names = [f"{c}_idx" for c in CATEGORICAL] + NUMERIC
    if family == "linear_regression":
        return None
    vals = last.featureImportances.toArray().tolist()
    return dict(sorted(zip(names, vals), key=lambda kv: -kv[1]))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], default="full")
    p.add_argument("--version", required=True)
    p.add_argument("--rules", default=str(ROOT / "config" / "rules_v1.yml"))
    p.add_argument("--step-hours", type=int, default=2, help="one training row every N hours of wait")
    p.add_argument("--alias", default="reference")
    p.add_argument("--no-register", action="store_true", help="compare only, do not register the winner")
    p.add_argument("--families", default=",".join(FAMILIES), help="comma-separated subset (tests)")
    a = p.parse_args()

    from spark.jobs.common import spark_session, table_path

    cfg = yaml.safe_load(Path(a.rules).read_text(encoding="utf-8"))

    spark = spark_session(f"train-{a.space}-{a.version}")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    gold = lambda t: spark.read.format("delta").load(table_path("gold", a.space, a.version, t))  # noqa: E731
    zones = spark.read.format("delta").load(table_path("silver", a.space, a.version, "silver_zones"))
    berth_ids = [r[0] for r in zones.where("zone_type = 'berth'").select("zone_id").collect()]
    run(gold("gold_waiting_episodes"), gold("gold_congestion_hourly"), berth_ids, cfg, a)


def run(episodes: DataFrame, cube: DataFrame, berth_ids: list[str], cfg: dict, a) -> dict:
    """Builds the dataset, compares the models in MLflow, registers the winner. Returns the results."""
    import mlflow
    import mlflow.spark
    from mlflow.models import infer_signature
    from mlflow.tracking import MlflowClient

    per = cfg["periods"]
    t_val, t_train_end = ts(per["validation_from"]), ts(per["train_until"])
    t_test0, t_test1 = ts(per["test_from"]), ts(per["test_until"])
    kpi0 = ts(per["kpi_from"])
    max_wait = (cfg.get("model") or {}).get("max_train_wait_hours")
    snaps = training_snapshots(episodes, a.step_hours, cfg["waiting"]["min_duration_minutes"], max_wait)
    n_out = episodes.where(f"state = 'berthed' AND wait_hours > {max_wait}").count() if max_wait else 0
    print(f"[train] berthed episodes over {max_wait} h left out: {n_out}", flush=True)
    data = (add_features(snaps, cube, berth_ids, episodes)
            .withColumn(LABEL_LOG, F.log1p(LABEL))
            .where((F.col("t") >= F.lit(kpi0)) & (F.col("t") <= F.lit(t_test1)))  # cube coverage
            .select("episode_id", "t", *CATEGORICAL, *NUMERIC, LABEL, LABEL_LOG).cache())
    # expanding-window validation: 2 folds over the validation period, each fitted on all the past
    t_mid = t_val + (t_train_end - t_val) / 2
    folds = [(t_val, t_mid), (t_mid, t_train_end)]
    t = F.col("t")
    splits = {
        "fold1_fit": data.where(t < F.lit(folds[0][0])),
        "fold1_val": data.where((t >= F.lit(folds[0][0])) & (t < F.lit(folds[0][1]))),
        "fold2_fit": data.where(t < F.lit(folds[1][0])),
        "fold2_val": data.where((t >= F.lit(folds[1][0])) & (t <= F.lit(folds[1][1]))),
        "fit_final": data.where(t <= F.lit(t_train_end)),
        "test": data.where((t >= F.lit(t_test0)) & (t <= F.lit(t_test1))),
    }
    fold_pairs = [("fold1_fit", "fold1_val"), ("fold2_fit", "fold2_val")]
    sizes = {k: v.count() for k, v in splits.items()}
    n_eps = {k: v.select("episode_id").distinct().count() for k, v in splits.items()}
    print("[train] rows:", sizes, "episodes:", n_eps, flush=True)
    if min(sizes.values()) == 0:
        raise SystemExit("an empty split: check the Gold tables and the periods of the rules file")

    def cross_val(predict) -> dict:
        """Mean of the metrics of the 2 folds; predict(fit_df, val_df) -> val_df + prediction_raw."""
        per_fold = [evaluate(predict(splits[f], splits[v])) for f, v in fold_pairs]
        out = {m: sum(r[m] for r in per_fold) / len(per_fold) for m in METRICS}
        for i, r in enumerate(per_fold, 1):
            out |= {f"fold{i}_{m}": v for m, v in r.items()}
        return out

    q = data.approxQuantile(LABEL, [0.1, 0.5, 0.9], 0.01)
    print(f"[train] remaining hours: p10 {q[0]:.0f}, median {q[1]:.0f}, p90 {q[2]:.0f}", flush=True)
    common_params = {"max_train_wait_hours": max_wait, "space": a.space, "lakehouse_version": a.version, "rules_version": cfg.get("version"),
                     "step_hours": a.step_hours, "features": ",".join(CATEGORICAL + NUMERIC),
                     "selection": (f"expanding window, 2 folds: validate {folds[0][0]:%Y-%m-%d}..{folds[0][1]:%Y-%m-%d} "
                                   f"and {folds[1][0]:%Y-%m-%d}..{folds[1][1]:%Y-%m-%d}, each fitted on all earlier rows"),
                     "test": f"{t_test0:%Y-%m-%d}..{t_test1:%Y-%m-%d}"}
    mlflow.set_experiment(EXPERIMENT)
    results = {}

    # constant reference: the median remaining wait of the training rows
    def median(df):
        return df.approxQuantile(LABEL, [0.5], 0.001)[0]
    med_final = median(splits["fit_final"])
    with mlflow.start_run(run_name="median_reference"):
        mlflow.set_tag("family", "median_reference")
        mlflow.log_params(common_params | {"median_h": round(med_final, 2)})
        val_m = cross_val(lambda fit, val: val.withColumn("prediction_raw", F.lit(median(fit))))
        test_m = evaluate(splits["test"].withColumn("prediction_raw", F.lit(med_final)))
        mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items()} | {f"test_{k}": v for k, v in test_m.items()})
    results["median_reference"] = {"val": val_m, "test": test_m, "run_id": None}

    for family in a.families.split(","):
        _, configs = FAMILIES[family]
        t0 = time.time()
        with mlflow.start_run(run_name=family) as parent:
            mlflow.set_tag("family", family)
            mlflow.log_params(common_params | {f"rows_{k}": v for k, v in sizes.items()})
            best = None
            for i, params in enumerate(configs, 1):
                with mlflow.start_run(run_name=f"{family}_cfg{i}", nested=True):
                    mlflow.set_tag("family", family)
                    mlflow.log_params(params)
                    m = cross_val(lambda fit, val: pipeline(family, params).fit(fit).transform(val))
                    mlflow.log_metrics({f"val_{k}": v for k, v in m.items()})
                    print(f"[train] {family} cfg{i} {params}: val MAE {m['mae']:.2f} h, "
                          f"RMSE {m['rmse']:.2f} h, R2 {m['r2']:.3f}", flush=True)
                    if best is None or m["mae"] < best[1]["mae"]:
                        best = (params, m)
            params, val_m = best
            model = pipeline(family, params).fit(splits["fit_final"])
            test_m = evaluate(model.transform(splits["test"]))
            mlflow.log_params({f"best_{k}": v for k, v in params.items()})
            mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items()}
                               | {f"test_{k}": v for k, v in test_m.items()})
            imp = importances(model, family)
            if imp:
                mlflow.log_dict(imp, "feature_importances.json")
            sample = splits["test"].select(*CATEGORICAL, *NUMERIC).limit(20)
            sig = infer_signature(sample.toPandas(),
                                  model.transform(sample).select("prediction_raw").toPandas())
            with tempfile.TemporaryDirectory() as d:   # saved locally, then uploaded by MLflow
                mlflow.spark.save_model(model, os.path.join(d, "model"), signature=sig)
                mlflow.log_artifacts(os.path.join(d, "model"), artifact_path="model")
            print(f"[train] {family}: best {params} -> val MAE {val_m['mae']:.2f} h, "
                  f"test MAE {test_m['mae']:.2f} h, R2 {test_m['r2']:.3f} ({time.time() - t0:.0f}s)",
                  flush=True)
            results[family] = {"val": val_m, "test": test_m, "run_id": parent.info.run_id, "params": params}

    print("\n[train] comparison (selection on validation MAE, test shown for information)")
    print(f"{'model':<20}{'val MAE':>9}{'val RMSE':>10}{'val R2':>8}{'test MAE':>10}{'test RMSE':>11}{'test R2':>9}")
    for name, r in sorted(results.items(), key=lambda kv: kv[1]["val"]["mae"]):
        v, t = r["val"], r["test"]
        print(f"{name:<20}{v['mae']:>9.2f}{v['rmse']:>10.2f}{v['r2']:>8.3f}{t['mae']:>10.2f}{t['rmse']:>11.2f}{t['r2']:>9.3f}")

    candidates = {k: r for k, r in results.items() if r["run_id"]}
    winner = min(candidates, key=lambda k: candidates[k]["val"]["mae"])
    print(f"\n[train] winner: {winner} (lowest validation MAE)", flush=True)
    if candidates[winner]["val"]["mae"] >= results["median_reference"]["val"]["mae"]:
        print(f"[train] {winner} does not beat the median reference on validation: "
              f"alias @{a.alias} not moved", flush=True)
        return results
    if a.no_register:
        return results
    client = MlflowClient()
    mv = mlflow.register_model(f"runs:/{candidates[winner]['run_id']}/model", MODEL_NAME)
    for k, v in {"family": winner, "lakehouse_version": a.version, "rules_version": str(cfg.get("version")),
                 "val_mae_h": f"{candidates[winner]['val']['mae']:.2f}",
                 "test_mae_h": f"{candidates[winner]['test']['mae']:.2f}",
                 "params": json.dumps(candidates[winner]["params"])}.items():
        client.set_model_version_tag(MODEL_NAME, mv.version, k, v)
    client.set_registered_model_alias(MODEL_NAME, a.alias, mv.version)
    print(f"[train] registered {MODEL_NAME} version {mv.version} with alias @{a.alias}", flush=True)
    results["registered"] = {"family": winner, "version": mv.version}
    return results


if __name__ == "__main__":
    main()
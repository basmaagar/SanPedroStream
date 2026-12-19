"""SanPedro-Stream pipeline (cahier des charges §8).

Mode batch (day 2): every Spark job runs once over what is available in Kafka (Trigger.availableNow),
then stops. Each task starts a short-lived container from the project's Spark image through the
restricted Docker socket proxy, so Airflow needs neither Java nor the Spark jars.

  bronze       Kafka -> Bronze (raw messages + Kafka metadata, AIS and zones CDC)
  silver       Bronze -> Silver (Great Expectations, quarantine, dedup, pseudonymisation, zones)
  gold         Silver -> zones, waiting episodes, congestion cube
  quality_gate fails the run if a micro-batch of this run went above its rejection threshold
  train        (param train = true) compares the 3 models in MLflow, registers the best as @reference
  kappa_check  (param switch_views = true) compares the new version with compare_with: counts,
               duplicates, episodes; fails the run on any problem, so the views never switch
  switch_views points the stable views gold_<space>.<table> to the new version (rollback =
               rerun with the old version)

Trigger from the UI ("Trigger DAG w/ config") or the CLI:
  airflow dags trigger sanpedro_pipeline -c '{"space": "full", "version": "v3", "rules": "rules_v2.yml", "train": true}'
Kappa replay of the demo space into v3 with new rules, checked against v2, then switched:
  airflow dags trigger sanpedro_pipeline -c '{"space": "demo", "version": "v3", "rules": "rules_v3.yml",
                                             "gold_mode": "backfill", "switch_views": true, "compare_with": "v2"}'
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

SPARK_IMAGE = "sanpedro/spark:3.5.3"
DOCKER_URL = os.environ.get("SANPEDRO_DOCKER_URL", "tcp://docker-proxy:2375")
NETWORK = os.environ.get("SANPEDRO_NETWORK", "sanpedro_default")
HOST_PROJECT_DIR = os.environ.get("HOST_PROJECT_DIR", "")   # host path of the repo, mounted on /app
JOB_ENV_KEYS = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "KAFKA_SPARK_PASSWORD", "PSEUDO_SALT",
                "OPS_PASSWORD", "IDMAP_PASSWORD"]
CLUSTER = ("--master spark://spark-master:7077 --conf spark.cores.max=2 "
           "--driver-memory 1g --executor-memory 1g")
LOCAL = "--master local[2] --driver-memory 2g --conf spark.ui.enabled=false"   # MLflow model export


def spark_task(task_id: str, script: str, extra: str = "", submit: str = CLUSTER,
               mem_limit: str = "2g", args: str | None = None) -> DockerOperator:
    args = args if args is not None else "--space {{ params.space }} --version {{ params.version }}"
    cmd = f"/opt/spark/bin/spark-submit {submit} /app/spark/jobs/{script} {args} {extra}"
    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=["bash", "-c", cmd],
        docker_url=DOCKER_URL,
        network_mode=NETWORK,
        mounts=[Mount(source=HOST_PROJECT_DIR, target="/app", type="bind", read_only=True)],
        environment={k: os.environ.get(k, "") for k in JOB_ENV_KEYS}
        | {"GX_ANALYTICS_ENABLED": "false", "MLFLOW_TRACKING_URI": "http://mlflow:5000"},
        auto_remove="success",
        mount_tmp_dir=False,
        mem_limit=mem_limit,
        tty=False,
        execution_timeout=timedelta(hours=3),
    )


def preflight(**_) -> None:
    if not HOST_PROJECT_DIR:
        raise AirflowFailException("HOST_PROJECT_DIR is empty: add the project folder path to .env "
                                   "and recreate the Airflow containers (see README, jour 2)")
    print(f"project mounted from {HOST_PROJECT_DIR}, Docker via {DOCKER_URL}, network {NETWORK}")


def quality_gate(params: dict, dag_run=None, **_) -> None:
    import psycopg2
    with psycopg2.connect(host="postgres", dbname="ops", user="ops",
                          password=os.environ["OPS_PASSWORD"]) as conn, conn.cursor() as cur:
        cur.execute("""SELECT suite, batch_id, rows_in, rows_rejected, round(rejection_rate::numeric, 4)
                       FROM quality_runs WHERE space = %s AND version = %s AND run_at >= %s
                         AND batch_failed ORDER BY run_at""",
                    (params["space"], params["version"], dag_run.start_date))
        failed = cur.fetchall()
        cur.execute("""SELECT count(*), coalesce(sum(rows_in), 0), coalesce(sum(rows_rejected), 0)
                       FROM quality_runs WHERE space = %s AND version = %s AND run_at >= %s""",
                    (params["space"], params["version"], dag_run.start_date))
        n, rows_in, rejected = cur.fetchone()
    print(f"{n} micro-batches validated in this run, {rows_in} rows, {rejected} quarantined")
    if failed:
        for f in failed:
            print("FAILED batch:", f)
        raise AirflowFailException(f"{len(failed)} micro-batch(es) above their rejection threshold")


def switch_requested(params: dict, **_) -> bool:
    if not params["switch_views"]:
        return False
    if not params["compare_with"] or params["compare_with"] == params["version"]:
        raise AirflowFailException("switch_views needs compare_with = the version currently served "
                                   "(e.g. v2), different from version")
    return True


with DAG(
    dag_id="sanpedro_pipeline",
    description="Kafka -> Bronze -> Silver -> Gold (mode batch)",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "space": Param("full", enum=["full", "demo"]),
        "version": Param("v3", type="string", pattern="^v[0-9]+$"),
        "rules": Param("rules_v2.yml", type="string"),
        "gold_mode": Param("batch", enum=["batch", "backfill"],
                           description="backfill for a new version replayed from the start"),
        "train": Param(False, type="boolean", description="retrain and register the model"),
        "switch_views": Param(False, type="boolean",
                              description="Kappa: check this version against compare_with, then serve it"),
        "compare_with": Param("", type="string", description="version currently served, e.g. v2"),
    },
    tags=["sanpedro"],
    doc_md=__doc__,
) as dag:
    check = PythonOperator(task_id="preflight", python_callable=preflight)
    bronze = spark_task("bronze", "ingest.py", extra="--mode batch --layer bronze")
    silver = spark_task("silver", "ingest.py", extra="--mode batch --layer silver")
    # backfill (new version replayed from offset 0): event-time order by 7-day chunks, in local mode
    # like the gold-backfill service; batch: whatever arrived since the last run, on the cluster.
    gold = spark_task("gold", "gold.py",
                      extra="--mode {{ params.gold_mode }} --rules /app/config/{{ params.rules }}",
                      submit="{{ '--master local[2] --driver-memory 1500m --conf spark.ui.enabled=false' "
                             "if params.gold_mode == 'backfill' else '" + CLUSTER + "' }}",
                      mem_limit="2800m")
    gate = PythonOperator(task_id="quality_gate", python_callable=quality_gate)
    want_train = ShortCircuitOperator(task_id="train_requested",
                                      python_callable=lambda params, **_: bool(params["train"]))
    train = spark_task("train", "train.py", extra="--rules /app/config/{{ params.rules }}",
                       submit=LOCAL, mem_limit="3g")
    train.execution_timeout = timedelta(hours=2)
    want_switch = ShortCircuitOperator(task_id="switch_requested", python_callable=switch_requested)
    kappa_check = spark_task("kappa_check", "compare_versions.py", submit=LOCAL,
                             args="--space {{ params.space }} --old {{ params.compare_with }} "
                                  "--new {{ params.version }}")
    switch = spark_task("switch_views", "switch_views.py", submit=LOCAL)
    check >> bronze >> silver >> gold >> gate
    gate >> want_train >> train
    gate >> want_switch >> kappa_check >> switch

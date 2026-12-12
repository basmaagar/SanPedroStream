#!/bin/sh
# One-shot: buckets, one identity per service, least-privilege policies. Safe to re-run.
set -eu
until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do sleep 2; done

for b in bronze silver gold checkpoints mlflow; do mc mb --ignore-existing "local/$b"; done

mc admin policy create local spark-jobs       /policies/spark-jobs.json
mc admin policy create local thrift-gold-ro   /policies/thrift-gold-ro.json
mc admin policy create local mlflow-artifacts /policies/mlflow-artifacts.json

mc admin user add local spark-jobs "$MINIO_SPARK_SECRET"
mc admin user add local thrift     "$MINIO_THRIFT_SECRET"
mc admin user add local mlflow     "$MINIO_MLFLOW_SECRET"

mc admin policy attach local spark-jobs       --user spark-jobs || true
mc admin policy attach local thrift-gold-ro   --user thrift     || true
mc admin policy attach local mlflow-artifacts --user mlflow     || true
echo "MinIO init done."

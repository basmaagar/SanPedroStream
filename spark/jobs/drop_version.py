"""Deletes one version of a space completely: its tables in the Hive Metastore, their Delta files and
its streaming checkpoints. Kafka, the other versions and the stable views are not touched.

  spark-submit spark/jobs/drop_version.py --space full --version v3 --yes

Use it to restart a version from Kafka offset 0 after a failed load (a version is rebuilt by running
the ingest and gold jobs again). Refuses to drop the version the stable views gold_<space>.* point to.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.jobs.common import spark_session  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--yes", action="store_true", help="really delete (otherwise only lists)")
    a = p.parse_args()
    if not re.fullmatch(r"v\d+", a.version):
        raise SystemExit("--version must look like v3")
    spark = spark_session(f"drop-{a.space}-{a.version}")
    spark.sparkContext.setLogLevel("ERROR")

    # the version served by the stable views must not disappear under the dashboards
    dbs = [r[0] for r in spark.sql("SHOW DATABASES").collect()]
    gold_db = f"gold_{a.space}"
    if gold_db in dbs:
        for row in spark.sql(f"SHOW VIEWS IN {gold_db}").collect():
            text = spark.sql(f"SHOW CREATE TABLE {gold_db}.{row.viewName}").collect()[0][0]
            if re.search(rf"_{a.version}\b", text):
                raise SystemExit(f"{gold_db}.{row.viewName} points to {a.version}: switch the views first")

    tables, paths = [], []
    for layer in ("bronze", "silver", "gold"):
        db = f"{layer}_{a.space}"
        if db not in dbs:
            continue
        for row in spark.sql(f"SHOW TABLES IN {db}").collect():
            if row.isTemporary or not row.tableName.endswith(f"_{a.version}"):
                continue
            tables.append(f"{db}.{row.tableName}")
        paths.append(f"s3a://{layer}/{a.space}/{a.version}")
    paths.append(f"s3a://checkpoints/{a.space}/{a.version}")

    for t in tables:
        print(("DROP " if a.yes else "would drop ") + t)
    for path in paths:
        print(("DELETE " if a.yes else "would delete ") + path)
    if not a.yes:
        print("nothing deleted (add --yes)")
        return

    for t in tables:
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    for path in paths:
        hp = jvm.org.apache.hadoop.fs.Path(path)
        fs = hp.getFileSystem(conf)
        if fs.exists(hp):
            fs.delete(hp, True)
    print(f"DROP OK {a.space}/{a.version}: {len(tables)} tables, {len(paths)} folders")


if __name__ == "__main__":
    main()

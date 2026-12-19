#!/usr/bin/env python3
"""Create the MLflow experiment and the registered model of the project (idempotent).

  python scripts/init_mlflow.py            # MLflow on http://localhost:5000
"""
import json
import os
import sys
import urllib.error
import urllib.request

URL = os.environ.get("MLFLOW_URL", "http://localhost:5000")
EXPERIMENT = "waiting_time"
MODEL = "waiting_time_model"


def post(path, body):
    req = urllib.request.Request(f"{URL}{path}", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        err = json.loads(e.read() or b"{}")
        if err.get("error_code") == "RESOURCE_ALREADY_EXISTS":
            return {"already": True}
        sys.exit(f"{path}: {e.code} {err}")


r = post("/api/2.0/mlflow/experiments/create", {"name": EXPERIMENT, "tags": [
    {"key": "project", "value": "SanPedro-Stream"}, {"key": "target", "value": "remaining waiting hours"}]})
print(f"experiment {EXPERIMENT}: {'already there' if r.get('already') else 'created, id ' + r['experiment_id']}")
r = post("/api/2.0/mlflow/registered-models/create", {"name": MODEL, "description":
         "Spark MLlib pipeline (best of linear regression, random forest, GBT): hours remaining before berthing. "
         "Alias reference: the model used by the stream (trained up to 2021-10-31)."})
print(f"registered model {MODEL}: {'already there' if r.get('already') else 'created'}")
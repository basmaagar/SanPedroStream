"""Creates (or updates) the Superset objects of one lakehouse space/version through the REST API.

  python scripts/superset_setup.py --space demo --version v1
  python scripts/superset_setup.py --space full --version v3
  python scripts/superset_setup.py --space demo --version current   # stable views (after switch_views.py)

Objects (idempotent, matched by name):
  database  "Lakehouse (Thrift)"  hive://superset:***@thrift:10000/default?auth=CUSTOM
            (Spark Thrift Server, login required, Gold only)
  datasets  congestion_<space>_<version>      gold_congestion_hourly
            episodes_<space>_<version>        gold_waiting_episodes
            live_wait_<space>_<version>       open episodes + their latest predicted remaining wait
            pred_quality_<space>_<version>    berthed episodes: latest prediction vs actual berth time
  dashboard "Congestion portuaire — <space> <version>" with 6 charts (layout built by Superset)

Reads SUPERSET_ADMIN_PASSWORD and THRIFT_SUPERSET_PASSWORD from the environment or from .env. Superset must be up on :8088.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parents[1]
DB_NAME = "Lakehouse (Thrift)"


def env(name: str) -> str:
    if os.environ.get(name):
        return os.environ[name]
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        m = re.match(rf"^{name}=(.*)$", line.strip())
        if m:
            return re.sub(r"\s+#.*$", "", m.group(1)).strip().strip('"')
    raise SystemExit(f"{name} not set (environment or .env)")


class Superset:
    def __init__(self, url: str, user: str, password: str):
        self.url, self.s = url.rstrip("/"), requests.Session()
        r = self.s.post(f"{self.url}/api/v1/security/login",
                        json={"username": user, "password": password, "provider": "db", "refresh": True})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.s.get(f"{self.url}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": self.url})

    def call(self, method: str, path: str, **kw):
        r = self.s.request(method, f"{self.url}/api/v1/{path}", **kw)
        if r.status_code >= 400:
            raise SystemExit(f"{method} {path} -> {r.status_code}: {r.text[:800]}")
        return r.json() if r.text else {}

    def find(self, resource: str, field: str, value: str):
        q = f"(filters:!((col:{field},opr:eq,value:'{value}')),page_size:100)"
        res = self.call("GET", f"{resource}/", params={"q": q})["result"]
        return res[0]["id"] if res else None

    def upsert(self, resource: str, field: str, value: str, body: dict) -> int:
        oid = self.find(resource, field, value)
        if oid:
            self.call("PUT", f"{resource}/{oid}", json=body)
            return oid
        return self.call("POST", f"{resource}/", json=body)["id"]


def datasets_sql(space: str, v: str) -> dict[str, str]:
    """v = 'current': the stable views (gold_<space>.<table>) switched by switch_views.py."""
    g = f"gold_{space}"
    sfx = "" if v == "current" else f"_{v}"
    return {
        f"congestion_{space}_{v}": f"SELECT * FROM {g}.gold_congestion_hourly{sfx}",
        f"episodes_{space}_{v}": f"SELECT * FROM {g}.gold_waiting_episodes{sfx}",
        f"live_wait_{space}_{v}": f"""
SELECT substr(e.mmsi_hash, 1, 10) AS vessel, e.zone_id, e.vessel_type_group, e.state, e.wait_start,
       p.scored_at, round(p.elapsed_h, 1) AS elapsed_h,
       round(p.predicted_remaining_h, 1) AS predicted_remaining_h,
       round(p.predicted_remaining_h / 24, 1) AS predicted_remaining_days,
       p.predicted_berth_time, p.model_version
FROM {g}.gold_waiting_episodes{sfx} e
JOIN {g}.gold_wait_predictions{sfx} p ON p.episode_id = e.episode_id
WHERE e.state IN ('waiting', 'in_transit')""",
        f"pred_quality_{space}_{v}": f"""
SELECT e.zone_id, e.vessel_type_group, e.wait_start, e.berth_time, p.predicted_berth_time,
       round(e.wait_hours, 1) AS actual_wait_h,
       round(abs(unix_timestamp(e.berth_time) - unix_timestamp(p.predicted_berth_time)) / 3600, 1) AS abs_error_h
FROM {g}.gold_waiting_episodes{sfx} e
JOIN {g}.gold_wait_predictions{sfx} p ON p.episode_id = e.episode_id
WHERE e.state = 'berthed'""",
    }


# Columns of the prediction datasets, declared when the predictions table is still empty.
DECLARED = {
    "live_wait": [("vessel", "STRING"), ("zone_id", "STRING"), ("vessel_type_group", "STRING"),
                  ("state", "STRING"), ("wait_start", "TIMESTAMP"), ("scored_at", "TIMESTAMP"),
                  ("elapsed_h", "DOUBLE"), ("predicted_remaining_h", "DOUBLE"),
                  ("predicted_remaining_days", "DOUBLE"), ("predicted_berth_time", "TIMESTAMP"),
                  ("model_version", "STRING")],
    "pred_quality": [("zone_id", "STRING"), ("vessel_type_group", "STRING"), ("wait_start", "TIMESTAMP"),
                     ("berth_time", "TIMESTAMP"), ("predicted_berth_time", "TIMESTAMP"),
                     ("actual_wait_h", "DOUBLE"), ("abs_error_h", "DOUBLE")],
}


def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


def charts(ds: dict[str, int], space: str, v: str) -> list[tuple[str, str, int, dict]]:
    c, live, q = ds[f"congestion_{space}_{v}"], ds[f"live_wait_{space}_{v}"], ds[f"pred_quality_{space}_{v}"]
    port = [where("zone_id = 'ALL'"), where("vessel_type_group = 'ALL'")]
    ts = {"x_axis": "hour_utc", "granularity_sqla": "hour_utc", "time_grain_sqla": "PT1H",
          "time_range": "No filter", "row_limit": 50000}
    return [
        ("Navires en attente (port)", "big_number", c,
         ts | {"metric": metric("SUM(vessels_waiting)", "Navires en attente"), "adhoc_filters": port,
               "show_trend_line": True, "start_y_axis_at_zero": True}),
        ("Navires en attente par zone", "echarts_timeseries_line", c,
         ts | {"metrics": [metric("SUM(vessels_waiting)", "Navires en attente")], "groupby": ["zone_id"],
               "adhoc_filters": [where("zone_id <> 'ALL'"), where("vessel_type_group = 'ALL'"),
                                 where("zone_id NOT LIKE 'BERTH%'")], "show_legend": True}),
        ("Occupation des postes à quai (%)", "echarts_timeseries_line", c,
         ts | {"metrics": [metric("MAX(occupancy_pct)", "Occupation %")], "groupby": ["zone_id"],
               "adhoc_filters": [where("zone_id LIKE 'BERTH%'"), where("vessel_type_group = 'ALL'")],
               "show_legend": True}),
        ("Arrivées en attente et accostages par heure", "echarts_timeseries_bar", c,
         ts | {"time_grain_sqla": "P1D",
               "metrics": [metric("SUM(arrivals)", "Arrivées en attente"), metric("SUM(berthings)", "Accostages")],
               "groupby": [], "adhoc_filters": port, "show_legend": True}),
        ("Navires en attente : attente restante prédite", "table", live,
         {"query_mode": "raw", "all_columns": ["vessel", "zone_id", "vessel_type_group",
                                               "predicted_remaining_days", "predicted_berth_time", "elapsed_h",
                                               "wait_start", "state", "predicted_remaining_h", "model_version"],
          "order_by_cols": [json.dumps(["predicted_berth_time", True])], "row_limit": 500,
          "time_range": "No filter", "adhoc_filters": []}),
        ("Qualité des prédictions : erreur absolue (h)", "table", q,
         {"query_mode": "aggregate", "groupby": ["vessel_type_group"],
          "metrics": [metric("COUNT(*)", "Navires accostés"), metric("ROUND(AVG(abs_error_h), 1)", "Erreur moyenne (h)"),
                      metric("ROUND(AVG(actual_wait_h), 1)", "Attente réelle moyenne (h)")],
          "time_range": "No filter", "adhoc_filters": [], "row_limit": 100}),
    ]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--space", choices=["full", "demo"], required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--url", default="http://localhost:8088")
    a = p.parse_args()
    sp = Superset(a.url, "admin", env("SUPERSET_ADMIN_PASSWORD"))

    uri = f"hive://superset:{quote(env('THRIFT_SUPERSET_PASSWORD'), safe='')}@thrift:10000/default?auth=CUSTOM"
    db = sp.upsert("database", "database_name", DB_NAME,
                   {"database_name": DB_NAME, "sqlalchemy_uri": uri, "expose_in_sqllab": True})
    print(f"database {DB_NAME} (id {db})")

    ds = {}
    for name, sql in datasets_sql(a.space, a.version).items():
        oid = sp.find("dataset", "table_name", name)
        if oid:
            sp.call("PUT", f"dataset/{oid}", json={"sql": sql.strip()})
        else:
            oid = sp.call("POST", "dataset/", json={"database": db, "schema": f"gold_{a.space}",
                                                    "table_name": name, "sql": sql.strip()})["id"]
        sp.call("PUT", f"dataset/{oid}/refresh")            # reads the columns through Thrift
        cols = sp.call("GET", f"dataset/{oid}")["result"]["columns"]
        if not cols and name.split(f"_{a.space}_")[0] in DECLARED:
            # empty result (no prediction yet, no model trained): PyHive returns no column description,
            # so the columns are declared here; the charts then show "No results" instead of an error
            print(f"dataset {name}: empty result, declaring its columns")
            # no override_columns: with it, Superset re-reads the columns from the (empty) query afterwards
            sp.call("PUT", f"dataset/{oid}", json={"columns": [
                {"column_name": c, "type": t, "is_dttm": t == "TIMESTAMP"}
                for c, t in DECLARED[name.split(f"_{a.space}_")[0]]]})
            cols = sp.call("GET", f"dataset/{oid}")["result"]["columns"]
        for col in cols:                                     # time columns usable as x axis
            if col["column_name"] in ("hour_utc", "wait_start", "berth_time", "scored_at") and not col["is_dttm"]:
                sp.call("PUT", f"dataset/{oid}", json={"columns": [
                    {"id": c["id"], "column_name": c["column_name"], "is_dttm": c["is_dttm"]
                     or c["column_name"] in ("hour_utc", "wait_start", "berth_time", "scored_at")} for c in cols]})
                break
        ds[name] = oid
        print(f"dataset {name} (id {oid}, {len(cols)} columns)")

    label = "version active" if a.version == "current" else a.version
    title = f"Congestion portuaire — {a.space} {label}"
    # charts refresh by themselves every minute: the live demo shows new data without reloading the page
    dash = sp.upsert("dashboard", "dashboard_title", title,
                     {"dashboard_title": title, "slug": f"congestion-{a.space}-{a.version}", "published": True,
                      "json_metadata": json.dumps({"refresh_frequency": 60})})
    for name, viz, ds_id, params in charts(ds, a.space, a.version):
        params = params | {"datasource": f"{ds_id}__table", "viz_type": viz}
        full_name = f"{name} ({a.space} {a.version})"
        cid = sp.upsert("chart", "slice_name", full_name,
                        {"slice_name": full_name, "viz_type": viz, "datasource_id": ds_id,
                         "datasource_type": "table", "params": json.dumps(params), "dashboards": [dash]})
        print(f"chart {full_name} (id {cid})")
    print(f"\ndashboard: {a.url}/superset/dashboard/congestion-{a.space}-{a.version}/")


if __name__ == "__main__":
    try:
        main()
    except requests.ConnectionError:
        sys.exit("Superset is not reachable on http://localhost:8088 (docker compose ps superset)")

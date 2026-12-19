"""Generates grafana/provisioning/dashboards/json/sanpedro_ops.json (provisioned at Grafana start).

  python grafana/build_dashboard.py
Sources: Prometheus (kafka-exporter: offsets per topic) and the Ops PostgreSQL database
(stream_progress written by the Spark StreamingQueryListener, quality_runs, active_jobs).
"""
import json
from pathlib import Path

PG = {"type": "grafana-postgresql-datasource", "uid": "ops"}
PROM = {"type": "prometheus", "uid": "prometheus"}
OUT = Path(__file__).resolve().parent / "provisioning" / "dashboards" / "json" / "sanpedro_ops.json"
_id = iter(range(1, 100))


def sql(q, fmt="time_series"):
    return {"refId": "A", "datasource": PG, "rawSql": q.strip(), "format": fmt, "rawQuery": True, "editorMode": "code"}


def prom(expr, legend):
    return {"refId": "A", "datasource": PROM, "expr": expr, "legendFormat": legend, "editorMode": "code"}


def panel(title, kind, target, x, y, w, h, unit=None, desc=None, thresholds=None, ds=PG):
    p = {"id": next(_id), "title": title, "type": kind, "datasource": ds, "targets": [target],
         "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "fieldConfig": {"defaults": {}, "overrides": []}, "options": {}}
    if desc:
        p["description"] = desc
    if unit:
        p["fieldConfig"]["defaults"]["unit"] = unit
    if thresholds:
        p["fieldConfig"]["defaults"]["thresholds"] = {"mode": "absolute", "steps": thresholds}
        p["fieldConfig"]["defaults"]["color"] = {"mode": "thresholds"}
    if kind == "stat":
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "background", "graphMode": "none", "textMode": "value"}
    if kind == "timeseries":
        p["options"] = {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi"}}
    return p


green, red = {"color": "green", "value": None}, "red"
S = "space = '$space'"
panels = [
    panel("Jobs de streaming vivants", "stat",
          sql(f"SELECT count(*) FILTER (WHERE alive) AS vivants FROM active_jobs WHERE {S}", "table"),
          0, 0, 6, 4, desc="Jobs avec un micro-lot ou un signal de vie depuis moins de 2 minutes",
          thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}]),
    panel("Micro-lots en échec qualité (24 h)", "stat",
          sql(f"SELECT count(*) AS echecs FROM quality_runs WHERE batch_failed "
              f"AND run_at > now() - interval '24 hours' AND {S}", "table"),
          6, 0, 6, 4, thresholds=[green, {"color": red, "value": 1}]),
    panel("Retard Spark max (5 min)", "stat",
          sql(f"SELECT coalesce(max(avg_offsets_behind), 0) AS retard FROM stream_progress "
              f"WHERE recorded_at > now() - interval '5 minutes' AND {S}", "table"),
          12, 0, 6, 4, unit="short", desc="Messages Kafka (Bronze) ou fichiers Delta (Silver, Gold) en attente",
          thresholds=[green, {"color": "orange", "value": 10000}, {"color": red, "value": 100000}]),
    panel("Taux de rejet (1 h)", "stat",
          sql(f"SELECT coalesce(100.0 * sum(rows_rejected) / nullif(sum(rows_in), 0), 0) AS rejet "
              f"FROM quality_runs WHERE run_at > now() - interval '1 hour' AND {S}", "table"),
          18, 0, 6, 4, unit="percent", thresholds=[green, {"color": "orange", "value": 1}, {"color": red, "value": 5}]),
    panel("Débit d'ingestion Kafka (messages/s)", "timeseries",
          prom('sum by (topic) (rate(kafka_topic_partition_current_offset{topic=~"ais\\\\..*"}[1m]))', "{{topic}}"),
          0, 4, 12, 8, unit="short", ds=PROM),
    panel("Débit Spark par requête (lignes/s)", "timeseries",
          sql(f"SELECT recorded_at AS time, query AS metric, input_rows_per_sec AS value FROM stream_progress "
              f"WHERE $__timeFilter(recorded_at) AND {S} ORDER BY 1"),
          12, 4, 12, 8, unit="short"),
    panel("Retard Spark par requête", "timeseries",
          sql(f"SELECT recorded_at AS time, query AS metric, avg_offsets_behind AS value FROM stream_progress "
              f"WHERE $__timeFilter(recorded_at) AND {S} ORDER BY 1"),
          0, 12, 12, 8, unit="short", desc="Bronze : offsets Kafka en retard ; Silver et Gold : fichiers Delta en attente"),
    panel("Taux de rejet par micro-lot (%)", "timeseries",
          sql(f"SELECT run_at AS time, suite AS metric, rejection_rate * 100 AS value FROM quality_runs "
              f"WHERE $__timeFilter(run_at) AND {S} ORDER BY 1"),
          12, 12, 12, 8, unit="percent"),
    panel("Événements CDC du référentiel des zones (par 5 min)", "timeseries",
          prom('sum(increase(kafka_topic_partition_current_offset{topic="port.zones.cdc"}[5m]))', "port.zones.cdc"),
          0, 20, 12, 8, unit="short", ds=PROM),
    panel("Jobs de streaming", "table",
          sql("SELECT job, space, version, last_seen, alive FROM active_jobs ORDER BY last_seen DESC", "table"),
          12, 20, 12, 8),
]
dashboard = {
    "uid": "sanpedro-ops", "title": "SanPedro-Stream — supervision du pipeline", "tags": ["sanpedro"],
    "timezone": "utc", "refresh": "10s", "schemaVersion": 39, "version": 1, "editable": True,
    "time": {"from": "now-3h", "to": "now"},
    "templating": {"list": [{"name": "space", "label": "Espace", "type": "custom", "query": "demo,full",
                             "current": {"text": "demo", "value": "demo"},
                             "options": [{"text": "demo", "value": "demo", "selected": True},
                                         {"text": "full", "value": "full", "selected": False}]}]},
    "panels": panels,
}
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=1, ensure_ascii=False), encoding="utf-8")
print("written", OUT, len(panels), "panels")

#!/usr/bin/env python3
"""Validate zones/zones.geojson and upsert it into PostgreSQL port_ref.zones (the CDC source).

Each feature: a Polygon (WGS84, lon/lat) with properties
  zone_id, zone_type (waiting_area | anchorage | berth), name, terminal, port (LA | LB),
  capacity (> 0), berth_state (open | closed | reduced, default open)

Usage:
  python zones/load_zones.py --dry-run                 # validate only
  PORT_REF_PASSWORD=... python zones/load_zones.py     # upsert (localhost:5432)
  PORT_REF_PASSWORD=... python zones/load_zones.py --prune   # also delete zones absent from the file
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from shapely.geometry import shape
from shapely.validation import explain_validity

ZONE_TYPES = {"waiting_area", "anchorage", "berth"}
BERTH_STATES = {"open", "closed", "reduced"}
BBOX = (-118.7, 33.3, -117.7, 34.0)  # lon_min, lat_min, lon_max, lat_max


def validate(fc: dict) -> tuple[list[dict], list[str]]:
    rows, errors, seen = [], [], set()
    for i, f in enumerate(fc.get("features", [])):
        p = f.get("properties") or {}
        zid = p.get("zone_id") or f"<feature {i}>"
        err = lambda m: errors.append(f"{zid}: {m}")
        if zid in seen:
            err("duplicate zone_id")
        seen.add(zid)
        if p.get("zone_type") not in ZONE_TYPES:
            err(f"zone_type must be one of {sorted(ZONE_TYPES)}")
        if p.get("port") not in ("LA", "LB"):
            err("port must be LA or LB")
        cap = p.get("capacity")
        if not isinstance(cap, int) or cap <= 0:
            err("capacity must be a positive integer")
        state = p.get("berth_state", "open")
        if state not in BERTH_STATES:
            err(f"berth_state must be one of {sorted(BERTH_STATES)}")
        geom = f.get("geometry") or {}
        if geom.get("type") != "Polygon":
            err("geometry must be a Polygon")
            continue
        ring = geom["coordinates"][0]
        if len(ring) < 4 or ring[0] != ring[-1]:
            err("polygon must have >= 3 vertices and be closed")
            continue
        poly = shape(geom)
        if not poly.is_valid:
            err(f"invalid polygon: {explain_validity(poly)}")
        minx, miny, maxx, maxy = poly.bounds
        if minx < BBOX[0] or miny < BBOX[1] or maxx > BBOX[2] or maxy > BBOX[3]:
            err("polygon outside the study bounding box")
        rows.append(dict(zone_id=zid, zone_type=p.get("zone_type"), name=p.get("name") or zid,
                         terminal=p.get("terminal"), port=p.get("port"), capacity=cap,
                         berth_state=state, geometry_wkt=poly.wkt))
    if not rows and not errors:
        errors.append("no feature found")
    return rows, errors


UPSERT = """
INSERT INTO zones (zone_id, zone_type, name, terminal, port, capacity, berth_state, geometry_wkt)
VALUES (%(zone_id)s, %(zone_type)s, %(name)s, %(terminal)s, %(port)s, %(capacity)s, %(berth_state)s, %(geometry_wkt)s)
ON CONFLICT (zone_id) DO UPDATE SET
  zone_type = EXCLUDED.zone_type, name = EXCLUDED.name, terminal = EXCLUDED.terminal,
  port = EXCLUDED.port, capacity = EXCLUDED.capacity, berth_state = EXCLUDED.berth_state,
  geometry_wkt = EXCLUDED.geometry_wkt
WHERE (zones.zone_type, zones.name, zones.terminal, zones.port, zones.capacity, zones.berth_state, zones.geometry_wkt)
  IS DISTINCT FROM
      (EXCLUDED.zone_type, EXCLUDED.name, EXCLUDED.terminal, EXCLUDED.port, EXCLUDED.capacity, EXCLUDED.berth_state, EXCLUDED.geometry_wkt)
"""


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--file", default=Path(__file__).with_name("zones.geojson"), type=Path)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--host", default=os.environ.get("PGHOST", "localhost"))
    p.add_argument("--prune", action="store_true", help="delete zones that are not in the file")
    a = p.parse_args()
    rows, errors = validate(json.loads(a.file.read_text()))
    for e in errors:
        print("ERROR", e, file=sys.stderr)
    if errors:
        sys.exit(1)
    print(f"{len(rows)} zones valid: " + ", ".join(
        f"{t}={sum(r['zone_type'] == t for r in rows)}" for t in sorted(ZONE_TYPES)))
    if a.dry_run:
        return
    import psycopg2
    with psycopg2.connect(host=a.host, port=int(os.environ.get("PGPORT", "5432")), dbname="port_ref", user="port_ref",
                          password=os.environ["PORT_REF_PASSWORD"]) as conn, conn.cursor() as cur:
        for r in rows:
            cur.execute(UPSERT, r)
        deleted = []
        if a.prune:
            cur.execute("DELETE FROM zones WHERE NOT (zone_id = ANY(%s)) RETURNING zone_id",
                        ([r["zone_id"] for r in rows],))
            deleted = [x[0] for x in cur.fetchall()]
    print(f"upserted {len(rows)} zones (unchanged zones produce no CDC event)"
          + (f"; deleted {deleted}" if deleted else ""))


if __name__ == "__main__":
    main()
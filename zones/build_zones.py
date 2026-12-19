"""Builds zones/zones.geojson: official anchorages + one berth zone per port + offshore waiting area.

Why (finding on full/v3): with two approximate terminal rectangles, a ship moored at a quay outside
them (Pier J, eastern Long Beach, tanker and bulk berths) was stopped inside WAIT_OFFSHORE, which
covered the whole box, port included: its time at the quay counted as waiting.

New layout, so that "berthed" no longer depends on drawing every terminal:
  - ANCH_B..ANCH_G : official anchorages (33 CFR 110.214), unchanged, taken from the current file
  - BERTH_LA / BERTH_LB : the inner harbour of each port (all quays), inside the breakwaters,
    north of the outer-harbour waters, minus the anchorages. A ship stopped there is at a quay.
  - WAIT_OFFSHORE : the study box minus the two berth zones (outer harbours and open sea).
Overlaps are removed geometrically, so the result does not depend on the zone priority.
The harbour outline is drawn from the chart at about 300 m precision (land included, it holds no
ship); check it with zones/calibrate_zones.py on real positions.

  python zones/build_zones.py            # rewrites zones/zones.geojson
  python zones/build_zones.py --check    # only prints areas and overlaps
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from shapely.geometry import Polygon, box, mapping, shape
from shapely.ops import unary_union

HERE = Path(__file__).resolve().parent
BBOX = box(-118.7, 33.3, -117.7, 34.0)

# inside the federal breakwaters, lon/lat: west shore of San Pedro, San Pedro / Middle / Long Beach
# breakwaters, Long Beach shore, inner harbours up to the bridges
HARBOUR = Polygon([
    (-118.293, 33.706), (-118.251, 33.708), (-118.244, 33.712), (-118.186, 33.712),
    (-118.180, 33.720), (-118.113, 33.733), (-118.110, 33.760), (-118.150, 33.766),
    (-118.185, 33.771), (-118.215, 33.800), (-118.250, 33.800), (-118.290, 33.795),
    (-118.293, 33.740), (-118.293, 33.706)])
LA_LB_SPLIT = -118.244      # Cerritos Channel: west = Port of Los Angeles, east = Port of Long Beach
LA_INNER_FROM = 33.720      # south of this, the Los Angeles outer harbour (ships anchor there)
LB_INNER_FROM = 33.728      # south of this, the Long Beach outer harbour around the anchorages

BERTHS = {
    "BERTH_LA": dict(port="LA", capacity=25, name="Port of Los Angeles, inner harbour (all terminals)",
                     area=box(-118.30, LA_INNER_FROM, LA_LB_SPLIT, 33.81)),
    "BERTH_LB": dict(port="LB", capacity=22, name="Port of Long Beach, inner harbour (all terminals)",
                     area=box(LA_LB_SPLIT, LB_INNER_FROM, -118.10, 33.81)),
}


def single_polygon(g, zid):
    if g.geom_type == "MultiPolygon":       # keep the main part, drop slivers left by the cuts
        parts = sorted(g.geoms, key=lambda p: p.area, reverse=True)
        if parts[1].area > 0.02 * parts[0].area:
            raise SystemExit(f"{zid}: split into several large parts, check the outline")
        g = parts[0]
    if g.geom_type != "Polygon" or not g.is_valid:
        raise SystemExit(f"{zid}: not a valid polygon ({g.geom_type})")
    return g


def build() -> dict:
    current = json.loads((HERE / "zones.geojson").read_text(encoding="utf-8"))
    anchorages = [f for f in current["features"] if f["properties"]["zone_type"] == "anchorage"]
    anch_union = unary_union([shape(f["geometry"]) for f in anchorages])
    features = list(anchorages)
    berth_geoms = []
    for zid, b in BERTHS.items():
        g = single_polygon(HARBOUR.intersection(b["area"]).difference(anch_union), zid)
        berth_geoms.append(g)
        features.append({"type": "Feature", "properties": {
            "zone_id": zid, "zone_type": "berth", "name": b["name"], "terminal": None, "port": b["port"],
            "capacity": b["capacity"], "berth_state": "open",
            "source": "inner harbour from the chart (build_zones.py), anchorages removed"},
            "geometry": mapping(g)})
    wait = single_polygon(BBOX.difference(unary_union(berth_geoms)), "WAIT_OFFSHORE")
    features.append({"type": "Feature", "properties": {
        "zone_id": "WAIT_OFFSHORE", "zone_type": "waiting_area",
        "name": "Offshore and outer-harbour waiting area (study box minus the inner harbours)",
        "terminal": None, "port": "LB", "capacity": 150, "berth_state": "open",
        "source": "study box minus BERTH_LA and BERTH_LB (build_zones.py)"},
        "geometry": mapping(wait)})
    return {"type": "FeatureCollection", "features": features}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--check", action="store_true")
    a = p.parse_args()
    fc = build()
    geoms = {f["properties"]["zone_id"]: shape(f["geometry"]) for f in fc["features"]}
    for zid, g in geoms.items():
        print(f"{zid:<14} {g.area * 111 * 93:8.1f} km2  bounds {tuple(round(v, 3) for v in g.bounds)}")
    berths = [z for z in geoms if z.startswith("BERTH")]
    for zid, g in geoms.items():
        for bz in berths:
            if zid != bz and g.intersection(geoms[bz]).area > 1e-9:
                raise SystemExit(f"overlap {zid} / {bz}")
    print("no zone overlaps a berth zone")
    if not a.check:
        (HERE / "zones.geojson").write_text(json.dumps(fc, indent=1), encoding="utf-8")
        print("written", HERE / "zones.geojson")


if __name__ == "__main__":
    main()

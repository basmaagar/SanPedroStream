#!/usr/bin/env python3
"""Check the zone polygons against real AIS data (run on the host, no Docker needed).

Plots where cargo ships and tankers (VesselType 70-89) are stationary (SOG < 0.5 kn) over the
polygons of zones/zones.geojson, and prints how many stationary positions fall in each zone.
Berth areas should cover the clusters along the quays; anchorages the clusters at anchor;
very few stationary positions should be left in the offshore waiting area near the harbour.

  python zones/calibrate_zones.py --days 2021-09-01:2021-09-07
  -> zones/calibration_bay.png (whole study box) and zones/calibration_harbor.png (zoom)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

import numpy as np
import pandas as pd
import shapely
from shapely.geometry import shape

PRIORITY = {"berth": 0, "anchorage": 1, "waiting_area": 2}
COLORS = {"berth": "#d62728", "anchorage": "#1f77b4", "waiting_area": "#7f7f7f"}


def load_positions(parquet: Path, start: dt.date, end: dt.date) -> pd.DataFrame:
    frames, day = [], start
    while day <= end:
        f = parquet / f"date={day}" / "part.parquet"
        if f.exists():
            frames.append(pd.read_parquet(f, columns=["MMSI", "LAT", "LON", "SOG", "VesselType"]))
        day += dt.timedelta(days=1)
    if not frames:
        raise SystemExit(f"no Parquet file between {start} and {end} in {parquet}")
    df = pd.concat(frames, ignore_index=True)
    for c in ("LAT", "LON", "SOG", "VesselType"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df[df["VesselType"].between(70, 89) & (df["SOG"] < 0.5)].dropna(subset=["LAT", "LON"])


def assign(zones: list[dict], lon: np.ndarray, lat: np.ndarray) -> np.ndarray:
    """Zone id per point, highest priority first (berth > anchorage > waiting_area)."""
    out = np.full(len(lon), None, dtype=object)
    for z in sorted(zones, key=lambda z: PRIORITY[z["zone_type"]]):
        hit = shapely.contains_xy(z["geom"], lon, lat) & (out == None)  # noqa: E711
        out[hit] = z["zone_id"]
    return out


def plot(df, zones, extent, path, title):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(11, 9), dpi=110)
    sub = df[df["LON"].between(extent[0], extent[1]) & df["LAT"].between(extent[2], extent[3])]
    ax.hexbin(sub["LON"], sub["LAT"], gridsize=180, bins="log", cmap="YlOrBr", mincnt=1,
              extent=extent)
    for z in zones:
        if z["zone_type"] == "waiting_area":
            continue
        x, y = z["geom"].exterior.xy
        ax.plot(x, y, color=COLORS[z["zone_type"]], lw=1.6)
        c = z["geom"].representative_point()
        ax.annotate(z["zone_id"], (c.x, c.y), color=COLORS[z["zone_type"]], fontsize=8,
                    ha="center", weight="bold")
    ax.set_xlim(extent[0], extent[1])
    ax.set_ylim(extent[2], extent[3])
    ax.set_aspect(1 / np.cos(np.radians(33.7)))
    ax.set_title(title, fontsize=11)
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)
    print(f"wrote {path}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--days", default="2021-09-01:2021-09-07")
    p.add_argument("--parquet", default="data/parquet", type=Path)
    p.add_argument("--zones", default=Path(__file__).with_name("zones.geojson"), type=Path)
    a = p.parse_args()
    start, end = (dt.date.fromisoformat(x) for x in a.days.split(":"))
    fc = json.loads(a.zones.read_text())
    zones = [dict(f["properties"], geom=shape(f["geometry"])) for f in fc["features"]]
    df = load_positions(a.parquet, start, end)
    df["zone_id"] = assign(zones, df["LON"].to_numpy(), df["LAT"].to_numpy())
    types = {z["zone_id"]: z["zone_type"] for z in zones}
    summary = (df.groupby("zone_id", dropna=False)
               .agg(stationary_positions=("MMSI", "size"), vessels=("MMSI", "nunique"))
               .reset_index())
    summary["zone_type"] = summary["zone_id"].map(types).fillna("none")
    summary["share"] = (summary["stationary_positions"] / len(df) * 100).round(1)
    print(f"\n{len(df):,} stationary cargo/tanker positions, {df['MMSI'].nunique()} vessels, {a.days}")
    print(summary.sort_values("stationary_positions", ascending=False).to_string(index=False))
    out = a.zones.parent
    plot(df, zones, (-118.70, -117.70, 33.30, 34.00), out / "calibration_bay.png",
         f"Stationary cargo/tankers (SOG<0.5) {a.days} - whole study box")
    plot(df, zones, (-118.30, -118.10, 33.68, 33.79), out / "calibration_harbor.png",
         f"Stationary cargo/tankers (SOG<0.5) {a.days} - harbour zoom (red = berths, blue = anchorages)")


if __name__ == "__main__":
    main()
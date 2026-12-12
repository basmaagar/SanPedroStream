#!/usr/bin/env python3
"""Generate a fake NOAA-format daily ZIP (AIS_2021_MM_DD.zip) for tests.

Not project data: only used to test scripts before the real files arrive.
Includes vessels inside and outside the bounding box, sentinel values and a few bad rows.
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import random
import zipfile
from pathlib import Path

HEADER = ("MMSI,BaseDateTime,LAT,LON,SOG,COG,Heading,VesselName,IMO,CallSign,VesselType,"
          "Status,Length,Width,Draft,Cargo,TransceiverClass")


def make_day(day: dt.date, n_in: int = 20, n_out: int = 30, step_min: int = 10, seed: int = 0) -> str:
    rnd = random.Random(seed + day.toordinal())
    lines = [HEADER]
    vessels = []
    for i in range(n_in + n_out):
        inside = i < n_in
        lat = rnd.uniform(33.4, 33.9) if inside else rnd.uniform(40, 45)
        lon = rnd.uniform(-118.6, -117.8) if inside else rnd.uniform(-75, -70)
        vessels.append((f"{367000000 + i:09d}", lat, lon, rnd.choice([70, 71, 80, 31, 37]), inside))
    t = dt.datetime.combine(day, dt.time())
    while t.date() == day:
        for mmsi, lat, lon, vt, inside in vessels:
            sog = round(rnd.uniform(0, 0.8), 1) if vt >= 70 else round(rnd.uniform(0, 12), 1)
            heading = 511 if rnd.random() < 0.05 else rnd.randint(0, 359)
            lines.append(",".join(map(str, [
                mmsi, t.strftime("%Y-%m-%dT%H:%M:%S"), round(lat + rnd.gauss(0, 1e-3), 5),
                round(lon + rnd.gauss(0, 1e-3), 5), sog, round(rnd.uniform(0, 359.9), 1), heading,
                f"VESSEL {mmsi[-3:]}", f"IMO{9000000 + int(mmsi[-3:])}", f"WDC{mmsi[-4:]}", vt,
                1 if sog < 1 else 0, 300, 48, 14.5, vt, "A"])))
        t += dt.timedelta(minutes=step_min)
    lines.append(f"12345,{day}T12:00:00,33.70,-118.20,80.0,10,10,BAD,,,70,0,300,48,14.5,70,A")
    return "\n".join(lines) + "\n"


def write_zip(day: dt.date, out_dir: Path, **kw) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"AIS_{day:%Y_%m_%d}.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"AIS_{day:%Y_%m_%d}.csv", make_day(day, **kw))
    return path


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--days", default="2021-09-01:2021-09-02")
    p.add_argument("--out", default="data/raw", type=Path)
    a = p.parse_args()
    s, e = (dt.date.fromisoformat(x) for x in a.days.split(":"))
    while s <= e:
        print(write_zip(s, a.out))
        s += dt.timedelta(days=1)

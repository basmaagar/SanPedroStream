#!/usr/bin/env python3
"""Download NOAA Marine Cadastre AIS 2021 daily files, keep the LA / Long Beach
bounding box, write one Parquet file per day, then delete the raw ZIP.

Resumable: a day whose Parquet file already exists is skipped.

Usage:
  python ingestion/download_noaa.py                       # whole project period, priority order
  python ingestion/download_noaa.py --days 2021-09-01:2021-09-07
  python ingestion/download_noaa.py --from-zip AIS_2021_09_01.zip   # process a file already downloaded
  python ingestion/download_noaa.py --stats               # volume measured so far + extrapolation
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import sys
import time
import zipfile
from pathlib import Path

import pandas as pd

BASE_URL = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021/AIS_2021_{m:02d}_{d:02d}.zip"
BBOX = {"lat_min": 33.3, "lat_max": 34.0, "lon_min": -118.7, "lon_max": -117.7}
COLUMNS = [
    "MMSI", "BaseDateTime", "LAT", "LON", "SOG", "COG", "Heading", "VesselName", "IMO",
    "CallSign", "VesselType", "Status", "Length", "Width", "Draft", "Cargo", "TransceiverClass",
]
# Read every column as text: identifiers keep leading zeros and nothing is altered before Bronze.
DTYPES = {c: "string" for c in COLUMNS}
OPTIONAL = {"Cargo", "TransceiverClass"}
PROJECT_START, PROJECT_END = dt.date(2021, 8, 25), dt.date(2021, 11, 30)
CHUNK_ROWS = 1_000_000


def daterange(a: dt.date, b: dt.date):
    while a <= b:
        yield a
        a += dt.timedelta(days=1)


def priority_order() -> list[dt.date]:
    """Dev week first, then train months, then warm-up and November."""
    dev = list(daterange(dt.date(2021, 9, 1), dt.date(2021, 9, 7)))
    train = [d for d in daterange(dt.date(2021, 9, 8), dt.date(2021, 10, 31))]
    rest = list(daterange(PROJECT_START, dt.date(2021, 8, 31))) + list(
        daterange(dt.date(2021, 11, 1), PROJECT_END))
    return dev + train + rest


def out_path(out_dir: Path, day: dt.date) -> Path:
    return out_dir / f"date={day.isoformat()}" / "part.parquet"


def filter_zip(zip_path: Path) -> tuple[pd.DataFrame, int]:
    """Return rows inside the bounding box and the number of rows read."""
    kept, total = [], 0
    with zipfile.ZipFile(zip_path) as zf:
        members = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(members) != 1:
            raise ValueError(f"{zip_path}: expected one CSV, found {members}")
        with zf.open(members[0]) as fh:
            for chunk in pd.read_csv(fh, dtype=DTYPES, chunksize=CHUNK_ROWS, keep_default_na=False,
                                     na_values=[""]):
                total += len(chunk)
                missing = set(COLUMNS) - set(chunk.columns)
                if missing - OPTIONAL:
                    raise ValueError(f"{zip_path}: missing columns {sorted(missing)}")
                for col in missing:  # optional columns absent in some files
                    chunk[col] = pd.NA
                lat = pd.to_numeric(chunk["LAT"], errors="coerce")
                lon = pd.to_numeric(chunk["LON"], errors="coerce")
                mask = lat.between(BBOX["lat_min"], BBOX["lat_max"]) & lon.between(
                    BBOX["lon_min"], BBOX["lon_max"])
                kept.append(chunk.loc[mask, COLUMNS])
    df = pd.concat(kept, ignore_index=True) if kept else pd.DataFrame(columns=COLUMNS).astype(DTYPES)
    return df, total


def write_day(df: pd.DataFrame, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".parquet.tmp")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, target)  # atomic: a half-written day is never seen as done


def append_manifest(out_dir: Path, day: dt.date, rows_in: int, df: pd.DataFrame) -> None:
    manifest = out_dir / "_manifest.csv"
    new = not manifest.exists()
    with manifest.open("a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["date", "rows_read", "rows_kept", "vessels", "processed_at"])
        w.writerow([day.isoformat(), rows_in, len(df), df["MMSI"].nunique(),
                    dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")])


def download(day: dt.date, raw_dir: Path, retries: int = 4) -> Path:
    import requests

    url = BASE_URL.format(m=day.month, d=day.day)
    raw_dir.mkdir(parents=True, exist_ok=True)
    dest = raw_dir / url.rsplit("/", 1)[1]
    part = dest.with_suffix(".zip.part")
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=60) as r:
                r.raise_for_status()
                with part.open("wb") as fh:
                    for block in r.iter_content(chunk_size=1 << 20):
                        fh.write(block)
            os.replace(part, dest)
            return dest
        except Exception as exc:  # network errors: retry with backoff
            print(f"  {day}: attempt {attempt}/{retries} failed: {exc}", file=sys.stderr)
            time.sleep(10 * attempt)
    raise RuntimeError(f"{day}: download failed after {retries} attempts")


def process_zip(zip_path: Path, day: dt.date, out_dir: Path) -> None:
    t0 = time.time()
    df, rows_in = filter_zip(zip_path)
    write_day(df, out_path(out_dir, day))
    append_manifest(out_dir, day, rows_in, df)
    print(f"  {day}: {rows_in:,} read, {len(df):,} kept, {df['MMSI'].nunique()} vessels "
          f"({time.time() - t0:.0f}s)")


def day_from_name(name: str) -> dt.date:
    # AIS_2021_09_01.zip
    _, y, m, d = Path(name).stem.split("_")
    return dt.date(int(y), int(m), int(d))


def stats(out_dir: Path) -> None:
    manifest = out_dir / "_manifest.csv"
    if not manifest.exists():
        print("No day processed yet.")
        return
    m = pd.read_csv(manifest).drop_duplicates("date", keep="last")
    n_days = (PROJECT_END - PROJECT_START).days + 1
    avg = m["rows_kept"].mean()
    print(f"Days processed: {len(m)}/{n_days}")
    print(f"Rows kept: {m['rows_kept'].sum():,} (avg {avg:,.0f}/day, "
          f"avg {m['vessels'].mean():.0f} vessels/day)")
    print(f"Extrapolated to {n_days} days: {avg * n_days:,.0f} messages")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default="data/parquet", type=Path)
    p.add_argument("--raw", default="data/raw", type=Path)
    p.add_argument("--days", help="START:END (ISO dates); default = project period, priority order")
    p.add_argument("--from-zip", nargs="+", type=Path, help="process ZIP files already downloaded")
    p.add_argument("--keep-raw", action="store_true", help="do not delete the ZIP after filtering")
    p.add_argument("--stats", action="store_true")
    a = p.parse_args()

    if a.stats:
        stats(a.out)
        return
    if a.from_zip:
        for z in a.from_zip:
            process_zip(z, day_from_name(z.name), a.out)
        return

    if a.days:
        s, e = (dt.date.fromisoformat(x) for x in a.days.split(":"))
        days = list(daterange(s, e))
    else:
        days = priority_order()
    todo = [d for d in days if not out_path(a.out, d).exists()]
    print(f"{len(days) - len(todo)} day(s) already done, {len(todo)} to go")
    for day in todo:
        z = download(day, a.raw)
        try:
            process_zip(z, day, a.out)
        finally:
            if not a.keep_raw:
                z.unlink(missing_ok=True)
    stats(a.out)


if __name__ == "__main__":
    main()

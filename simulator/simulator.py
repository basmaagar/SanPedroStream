#!/usr/bin/env python3
"""Replay real AIS messages (filtered Parquet) as a live feed.

Messages are written, unchanged, as small JSON Lines files (one message per line, every
field a string) into a spool directory that the Kafka Connect SpoolDir connector watches. Each file is written under a temporary name
and then renamed, so the connector never reads a half-written file.

Two speeds:
  --speed full   as fast as possible (initial load of a topic), batches of --max-rows
  --speed N      paced on event time, N times faster than real time (1 = real time, 60 = demo)

Examples:
  # initial load of the whole history into ais.replay
  python simulator/simulator.py --from 2021-08-25 --to 2021-11-30 --spool data/spool/replay --speed full
  # live display during the demo: one day at x60
  python simulator/simulator.py --from 2021-11-08 --to 2021-11-08 --spool data/spool/demo --speed 60
  # resume a live demo exactly where the data stopped, up to the end of 2021-11-15
  python simulator/simulator.py --start-at 2021-11-12T08:07:00 --to 2021-11-15 --spool data/spool/demo/in --speed 30
  # inject the demo's corrupted rows
  python simulator/simulator.py --inject-bad --spool data/spool/demo
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import sys
import time
from pathlib import Path

import pandas as pd

COLUMNS = [
    "MMSI", "BaseDateTime", "LAT", "LON", "SOG", "COG", "Heading", "VesselName", "IMO",
    "CallSign", "VesselType", "Status", "Length", "Width", "Draft", "Cargo", "TransceiverClass",
]
FILE_PREFIX = "ais_"
_stop = False


def _handle_stop(*_):
    global _stop
    _stop = True


class SpoolWriter:
    """Writes JSON Lines batches atomically: <spool>/.ais_<seq>.json.tmp -> <spool>/ais_<seq>.json"""

    def __init__(self, spool: Path, run_id: str):
        self.spool = spool
        self.spool.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id
        self.seq = 0
        self.rows = 0

    def write(self, df: pd.DataFrame) -> Path | None:
        if df.empty:
            return None
        self.seq += 1
        name = f"{FILE_PREFIX}{self.run_id}_{self.seq:08d}.json"
        tmp = self.spool / f".{name}.tmp"  # does not match the connector's ^ais_.*\.json$ pattern
        lines = []
        for rec in df[COLUMNS].astype(object).where(df[COLUMNS].notna(), None).itertuples(index=False):
            # every value stays the original text; empty -> null
            lines.append(json.dumps({c: (v if v not in ("",) else None) for c, v in zip(COLUMNS, rec)},
                                    ensure_ascii=False, separators=(",", ":")))
        tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
        final = self.spool / name
        os.replace(tmp, final)
        self.rows += len(df)
        return final


def iter_days(parquet_dir: Path, start: dt.date, end: dt.date):
    day = start
    while day <= end:
        path = parquet_dir / f"date={day.isoformat()}" / "part.parquet"
        if path.exists():
            df = pd.read_parquet(path)
            for c in COLUMNS:  # keep every value exactly as text
                df[c] = df[c].astype("string") if c in df else pd.Series(pd.NA, index=df.index, dtype="string")
            df["_t"] = pd.to_datetime(df["BaseDateTime"], utc=True, errors="coerce")
            yield day, df.sort_values("_t", kind="stable")
        else:
            print(f"warning: {path} missing, day skipped", file=sys.stderr)
        day += dt.timedelta(days=1)


def run_full(days, writer: SpoolWriter, max_rows: int) -> None:
    for day, df in days:
        for i in range(0, len(df), max_rows):
            if _stop:
                return
            writer.write(df.iloc[i:i + max_rows])
        print(f"{day}: {len(df):,} rows, total {writer.rows:,}", flush=True)


def run_paced(days, writer: SpoolWriter, speed: float, window_s: int) -> None:
    """Emit one file per --window-seconds of event time; wall clock follows event time / speed."""
    t0_event = None
    t0_wall = time.monotonic()
    for day, df in days:
        df = df.dropna(subset=["_t"])
        if df.empty:
            continue
        if t0_event is None:
            t0_event = df["_t"].iloc[0].floor(f"{window_s}s")
        bucket = ((df["_t"] - t0_event).dt.total_seconds() // window_s).astype("int64")
        for b, part in df.groupby(bucket, sort=True):
            if _stop:
                return
            window_end = (b + 1) * window_s  # event seconds since start
            wait = t0_wall + window_end / speed - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            writer.write(part)
        print(f"{day}: {len(df):,} rows, total {writer.rows:,}", flush=True)


def bad_rows(event_time: str | None = None) -> pd.DataFrame:
    """Corrupted rows shown in the demo: they must end in quarantine_ais."""
    now = event_time or dt.datetime.now(dt.timezone.utc).replace(microsecond=0, tzinfo=None).isoformat()
    base = dict(BaseDateTime=now, COG="10.0", Heading="10", VesselName="DEMO BAD ROW", IMO="",
                CallSign="", VesselType="70", Status="1", Length="300", Width="48", Draft="14.5",
                Cargo="70", TransceiverClass="A")
    rows = [
        dict(base, MMSI="366999001", LAT="33.72", LON="-118.21", SOG="80.0"),   # SOG 80 knots
        dict(base, MMSI="366999002", LAT="36.50", LON="-118.21", SOG="0.2"),    # latitude out of zone
        dict(base, MMSI="3669990", LAT="33.72", LON="-118.21", SOG="0.2"),      # MMSI with 7 digits
    ]
    return pd.DataFrame(rows, columns=COLUMNS)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--parquet", default="data/parquet", type=Path)
    p.add_argument("--spool", required=True, type=Path, help="directory watched by SpoolDir")
    p.add_argument("--from", dest="start", type=dt.date.fromisoformat)
    p.add_argument("--to", dest="end", type=dt.date.fromisoformat)
    p.add_argument("--start-at", type=dt.datetime.fromisoformat,
                   help="skip messages before this UTC time (resume a live demo); sets --from to its date")
    p.add_argument("--speed", default="full", help="'full' or a multiplier (1 = real time)")
    p.add_argument("--max-rows", type=int, default=50_000, help="rows per file in full mode")
    p.add_argument("--window-seconds", type=int, default=60, help="event time per file in paced mode")
    p.add_argument("--inject-bad", action="store_true", help="write the demo's corrupted rows and exit")
    p.add_argument("--bad-time", help="BaseDateTime of the corrupted rows, e.g. 2021-11-08T12:00:00 (default: now)")
    a = p.parse_args()

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)
    writer = SpoolWriter(a.spool, run_id=dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S"))

    if a.inject_bad:
        print(writer.write(bad_rows(a.bad_time)))
        return
    if a.start_at:
        a.start = a.start_at.date()
    if not (a.start and a.end):
        p.error("--from and --to are required unless --inject-bad")

    days = iter_days(a.parquet, a.start, a.end)
    if a.start_at:
        cut = pd.Timestamp(a.start_at, tz="UTC") if a.start_at.tzinfo is None else pd.Timestamp(a.start_at)
        days = ((d, df[df["_t"] >= cut]) for d, df in days)
    t = time.monotonic()
    if a.speed == "full":
        run_full(days, writer, a.max_rows)
    else:
        run_paced(days, writer, float(a.speed), a.window_seconds)
    print(f"done: {writer.rows:,} rows in {writer.seq} files, {time.monotonic() - t:.1f}s")


if __name__ == "__main__":
    main()

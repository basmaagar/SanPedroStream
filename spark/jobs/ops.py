"""PostgreSQL side of the streaming jobs: progress/heartbeat (ops), quality runs (ops), id map (idmap).

Credentials come from the environment (OPS_PASSWORD, IDMAP_PASSWORD); host from PGHOST (default postgres).
Failures here are logged, never fatal: monitoring must not stop the data pipeline.
"""
from __future__ import annotations

import json
import logging
import os
import threading
from typing import Iterable

import psycopg2
from psycopg2.extras import execute_values

log = logging.getLogger("sanpedro.ops")
PGHOST = os.environ.get("PGHOST", "postgres")
PGPORT = int(os.environ.get("PGPORT", "5432"))

OPS_DDL = """
CREATE TABLE IF NOT EXISTS quality_runs (
  suite          text NOT NULL,
  space          text NOT NULL,
  version        text NOT NULL,
  batch_id       bigint NOT NULL,
  run_at         timestamptz NOT NULL DEFAULT now(),
  rows_in        bigint NOT NULL,
  rows_rejected  bigint NOT NULL,
  rejection_rate double precision NOT NULL,
  batch_failed   boolean NOT NULL,
  details        jsonb,
  PRIMARY KEY (suite, space, version, batch_id)
);
"""


def _connect(db: str, user: str, password_env: str):
    conn = psycopg2.connect(host=PGHOST, port=PGPORT, dbname=db, user=user,
                            password=os.environ[password_env], connect_timeout=10)
    conn.autocommit = True
    return conn


class Ops:
    """One connection per database, re-opened on failure. Thread-safe (listener runs in another thread)."""

    def __init__(self, job: str, space: str, version: str):
        self.job, self.space, self.version = job, space, version
        self._lock = threading.Lock()
        self._conns: dict[str, object] = {}
        self._exec("ops", OPS_DDL)

    def _conn(self, db: str):
        c = self._conns.get(db)
        if c is None or c.closed:
            c = _connect(db, db, f"{db.upper()}_PASSWORD")
            self._conns[db] = c
        return c

    def _exec(self, db: str, sql: str, params=None, many: Iterable | None = None) -> bool:
        with self._lock:
            for attempt in (1, 2):
                try:
                    with self._conn(db).cursor() as cur:
                        if many is not None:
                            execute_values(cur, sql, list(many), page_size=1000)
                        else:
                            cur.execute(sql, params)
                    return True
                except Exception as exc:  # reconnect once, then give up quietly
                    log.warning("postgres %s failed (attempt %d): %s", db, attempt, exc)
                    self._conns.pop(db, None)
        return False

    # ---------------------------------------------------------------- progress / heartbeat
    def progress(self, query: str, batch_id: int, batch_time: str, rows_per_sec,
                 avg_behind, max_behind) -> None:
        self._exec("ops", """
            INSERT INTO stream_progress (job, space, version, query, batch_id, batch_time,
                                         input_rows_per_sec, avg_offsets_behind, max_offsets_behind)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (job, space, version, query, batch_id)
            DO UPDATE SET recorded_at = now(),
                          avg_offsets_behind = EXCLUDED.avg_offsets_behind,
                          max_offsets_behind = EXCLUDED.max_offsets_behind
        """, (self.job, self.space, self.version, query, batch_id, batch_time,
              rows_per_sec, avg_behind, max_behind))

    # ---------------------------------------------------------------- quality
    def quality_run(self, suite: str, batch_id: int, rows_in: int, rows_rejected: int,
                    batch_failed: bool, details: dict) -> None:
        rate = (rows_rejected / rows_in) if rows_in else 0.0
        self._exec("ops", """
            INSERT INTO quality_runs (suite, space, version, batch_id, rows_in, rows_rejected,
                                      rejection_rate, batch_failed, details)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (suite, space, version, batch_id) DO UPDATE SET
              run_at = now(), rows_in = EXCLUDED.rows_in, rows_rejected = EXCLUDED.rows_rejected,
              rejection_rate = EXCLUDED.rejection_rate, batch_failed = EXCLUDED.batch_failed,
              details = EXCLUDED.details
        """, (suite, self.space, self.version, batch_id, rows_in, rows_rejected, rate,
              batch_failed, json.dumps(details)))

    # ---------------------------------------------------------------- id map (operator only)
    def idmap(self, rows: list[tuple[str, str, str]]) -> None:
        """rows = [(id_hash, id_kind, id_value)]; existing hashes are left untouched."""
        if rows:
            self._exec("idmap", "INSERT INTO vessel_idmap (id_hash, id_kind, id_value) VALUES %s "
                                "ON CONFLICT (id_hash) DO NOTHING", many=rows)


def progress_listener(ops: Ops):
    """StreamingQueryListener writing every micro-batch (and idle heartbeats) to ops.stream_progress."""
    from pyspark.sql.streaming import StreamingQueryListener

    class _Listener(StreamingQueryListener):
        """Lag per query: Kafka sources report offsets behind; Delta sources report files outstanding."""

        def __init__(self):
            self.last: dict[str, tuple[int, str]] = {}  # query id -> (last batch id, query name)

        def _name(self, qid, name=None):
            return name or self.last.get(str(qid), (-1, str(qid)))[1]

        def onQueryStarted(self, event):
            self.last[str(event.id)] = (-1, event.name or str(event.id))

        def onQueryProgress(self, event):
            p = event.progress
            name = self._name(p.id, p.name)
            src = p.sources[0] if p.sources else None
            metrics = (src.metrics or {}) if src is not None else {}

            def f(*keys):
                for key in keys:
                    v = metrics.get(key)
                    if v not in (None, ""):
                        return float(v)
                return None
            self.last[str(p.id)] = (p.batchId, name)
            ops.progress(name, p.batchId, p.timestamp, p.inputRowsPerSecond,
                         f("avgOffsetsBehindLatest", "numFilesOutstanding"),
                         f("maxOffsetsBehindLatest", "numFilesOutstanding"))

        def onQueryIdle(self, event):  # Spark 3.5: keeps the heartbeat alive when no data
            batch_id, name = self.last.get(str(event.id), (-1, str(event.id)))
            ops.progress(name, batch_id, event.timestamp, 0.0, 0.0, 0.0)

        def onQueryTerminated(self, event):
            pass

    return _Listener()
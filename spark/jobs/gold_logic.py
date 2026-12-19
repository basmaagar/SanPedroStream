"""Waiting-episode state machine, one vessel at a time (pure Python, no Spark).

Used by the Gold job inside applyInPandas: for each vessel, the micro-batch positions (sorted by
time) are replayed on top of the vessel's saved state. Processing a day in one batch or in many
micro-batches gives the same episodes (tested), which is what Kappa replays rely on.

Episode states (cahier des charges §6.1):
  waiting     stationary (SOG < waiting.max_sog_knots) in an anchorage or the waiting area for
              at least waiting.min_duration_minutes; wait_start = start of that stationary run
  in_transit  a waiting ship moving at >= transit.min_sog_knots (back to waiting if it stops
              again in a waiting zone: repositioning between anchorages)
  berthed     stationary in a berth area for berth.min_stationary_minutes; berth_time = start
              of that stationary run; wait_hours = berth_time - wait_start
  abandoned   no message for abandon.silence_hours, or in transit longer than
              transit.max_hours_to_berth without berthing
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Any, Iterable, Optional

WAITING, IN_TRANSIT, BERTHED, ABANDONED = "waiting", "in_transit", "berthed", "abandoned"
OPEN_STATES = (WAITING, IN_TRANSIT)


@dataclass(frozen=True)
class Rules:
    max_sog: float = 1.0
    min_wait: timedelta = timedelta(minutes=60)
    waiting_zone_types: tuple = ("waiting_area", "anchorage")
    transit_sog: float = 3.0
    max_transit: timedelta = timedelta(hours=6)
    berth_min: timedelta = timedelta(minutes=30)
    silence: timedelta = timedelta(hours=6)
    open_from: datetime = datetime(2021, 8, 25)
    open_until: datetime = datetime(2021, 11, 15, 23, 59, 59)

    @staticmethod
    def from_yaml(cfg: dict) -> "Rules":
        def ts(s):
            return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)
        return Rules(
            max_sog=float(cfg["waiting"]["max_sog_knots"]),
            min_wait=timedelta(minutes=cfg["waiting"]["min_duration_minutes"]),
            waiting_zone_types=tuple(cfg["waiting"]["zone_types"]),
            transit_sog=float(cfg["transit"]["min_sog_knots"]),
            max_transit=timedelta(hours=cfg["transit"]["max_hours_to_berth"]),
            berth_min=timedelta(minutes=cfg["berth"]["min_stationary_minutes"]),
            silence=timedelta(hours=cfg["abandon"]["silence_hours"]),
            open_from=ts(cfg["periods"]["episodes_open_from"]),
            open_until=ts(cfg["periods"]["episodes_open_until"]))


@dataclass
class Episode:
    episode_id: str
    mmsi_hash: str
    vessel_type: Optional[int]
    length: Optional[float]
    width: Optional[float]
    draft: Optional[float]
    zone_id: str
    state: str
    wait_start: datetime
    transit_start: Optional[datetime] = None
    berth_time: Optional[datetime] = None
    berth_zone_id: Optional[str] = None
    last_seen: Optional[datetime] = None
    wait_hours: Optional[float] = None


@dataclass
class VesselState:
    mmsi_hash: str
    last_seen: Optional[datetime] = None
    stat_since: Optional[datetime] = None      # start of the current stationary run in a waiting zone
    stat_zone: Optional[str] = None
    berth_since: Optional[datetime] = None     # start of the current stationary run in a berth area
    berth_zone: Optional[str] = None
    episode: Optional[Episode] = field(default=None)

    # -------- (de)serialisation for the gold_vessel_state table
    def to_row(self) -> dict[str, Any]:
        ep = self.episode
        return {"mmsi_hash": self.mmsi_hash, "last_seen": self.last_seen,
                "stat_since": self.stat_since, "stat_zone": self.stat_zone,
                "berth_since": self.berth_since, "berth_zone": self.berth_zone,
                "ep_id": ep.episode_id if ep else None,
                "ep_last_seen": ep.last_seen if ep else None,
                "ep_json": json.dumps(asdict(ep), default=str) if ep else None}

    @staticmethod
    def from_row(mmsi_hash: str, row: Optional[dict]) -> "VesselState":
        if not row or row.get("last_seen") is None:
            return VesselState(mmsi_hash)
        ep = None
        if row.get("ep_json"):
            d = json.loads(row["ep_json"])
            for k in ("wait_start", "transit_start", "berth_time", "last_seen"):
                if d.get(k):
                    d[k] = datetime.fromisoformat(d[k])
            ep = Episode(**d)
        return VesselState(mmsi_hash, _py(row["last_seen"]), _py(row.get("stat_since")),
                           row.get("stat_zone"), _py(row.get("berth_since")), row.get("berth_zone"), ep)


def _py(v):
    """pandas Timestamp / NaT / None -> naive datetime or None."""
    if v is None:
        return None
    try:
        import pandas as pd
        if pd.isna(v):
            return None
        if isinstance(v, pd.Timestamp):
            v = v.to_pydatetime()
    except ImportError:
        pass
    return v.replace(tzinfo=None) if isinstance(v, datetime) else v


def _num(v):
    try:
        import math
        return None if v is None or (isinstance(v, float) and math.isnan(v)) else v
    except TypeError:
        return v


def run_vessel(state: VesselState, positions: Iterable[dict], rules: Rules) -> tuple[VesselState, list[Episode]]:
    """Replays positions (dicts with event_time, sog, zone_id, zone_type, vessel_type, length,
    width, draft), sorted by event_time, on the vessel state.
    Returns the new state and every episode created or changed (closed ones included)."""
    touched: dict[str, Episode] = {}

    def close(ep: Episode, new_state: str):
        ep.state = new_state
        touched[ep.episode_id] = ep
        state.episode = None
        state.stat_since = state.stat_zone = None
        state.berth_since = state.berth_zone = None

    for p in positions:
        t = _py(p["event_time"])
        if t is None or (state.last_seen is not None and t <= state.last_seen):
            continue                                   # late or duplicate message: ignored
        sog, zone_type, zone_id = _num(p.get("sog")), p.get("zone_type"), p.get("zone_id")
        ep = state.episode

        # silence: no message for too long -> abandoned at the last message
        if ep is not None and state.last_seen is not None and t - state.last_seen > rules.silence:
            close(ep, ABANDONED)
            ep = None
        if state.last_seen is not None and t - state.last_seen > rules.silence:
            state.stat_since = state.stat_zone = state.berth_since = state.berth_zone = None

        stationary = sog is not None and sog < rules.max_sog
        in_waiting_zone = zone_type in rules.waiting_zone_types

        if ep is None:
            if in_waiting_zone and stationary:
                if state.stat_since is None:
                    state.stat_since, state.stat_zone = t, zone_id
                elif (t - state.stat_since >= rules.min_wait
                      and rules.open_from <= state.stat_since <= rules.open_until):
                    ep = Episode(
                        episode_id=f"{state.mmsi_hash[:16]}_{state.stat_since:%Y%m%dT%H%M%S}",
                        mmsi_hash=state.mmsi_hash, vessel_type=_num(p.get("vessel_type")),
                        length=_num(p.get("length")), width=_num(p.get("width")),
                        draft=_num(p.get("draft")), zone_id=state.stat_zone, state=WAITING,
                        wait_start=state.stat_since, last_seen=t)
                    state.episode = ep
                    touched[ep.episode_id] = ep
            elif sog is not None:
                state.stat_since = state.stat_zone = None
        else:
            if zone_type == "berth" and stationary:
                if state.berth_since is None:
                    state.berth_since, state.berth_zone = t, zone_id
                elif t - state.berth_since >= rules.berth_min:
                    ep.berth_time, ep.berth_zone_id = state.berth_since, state.berth_zone
                    ep.wait_hours = round((ep.berth_time - ep.wait_start).total_seconds() / 3600, 3)
                    ep.last_seen = t
                    close(ep, BERTHED)
                    state.last_seen = t
                    continue
            elif sog is not None:
                state.berth_since = state.berth_zone = None
                if ep.state == WAITING and sog >= rules.transit_sog:
                    ep.state, ep.transit_start = IN_TRANSIT, t
                elif ep.state == IN_TRANSIT:
                    if in_waiting_zone and stationary:
                        ep.state, ep.transit_start = WAITING, None      # repositioning
                    elif t - ep.transit_start > rules.max_transit:
                        ep.last_seen = state.last_seen
                        close(ep, ABANDONED)
                        state.last_seen = t
                        continue
            ep.last_seen = t
            touched[ep.episode_id] = ep

        state.last_seen = t
    return state, list(touched.values())


def sweep_silent(state: VesselState, now: datetime, rules: Rules) -> Optional[Episode]:
    """Closes the open episode of a vessel that has been silent longer than abandon.silence_hours
    relative to `now` (latest event time seen by the stream)."""
    ep = state.episode
    if ep is not None and state.last_seen is not None and now - state.last_seen > rules.silence:
        ep.state = ABANDONED
        state.episode = None
        state.stat_since = state.stat_zone = state.berth_since = state.berth_zone = None
        return ep
    return None
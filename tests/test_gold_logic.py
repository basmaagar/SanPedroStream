"""Unit tests of the waiting-episode state machine (pure Python).   python tests/test_gold_logic.py"""
import os
import random
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from spark.jobs.gold_logic import Rules, VesselState, run_vessel, sweep_silent  # noqa: E402

R = Rules()
T0 = datetime(2021, 9, 1, 0, 0)


def seg(start, minutes, sog, zone_id, zone_type, step=1):
    """Positions every `step` minutes for `minutes` minutes."""
    return [dict(event_time=start + timedelta(minutes=i), sog=sog, zone_id=zone_id, zone_type=zone_type,
                 vessel_type=70, length=300.0, width=48.0, draft=14.5)
            for i in range(0, minutes, step)]


def track(*segments, start=T0):
    out, t = [], start
    for minutes, sog, zid, zt in segments:
        out += seg(t, minutes, sog, zid, zt)
        t += timedelta(minutes=minutes)
    return out


def run(positions, mmsi="v" * 64, chunks=None):
    """Runs positions in one batch, or in chunks with a state serialisation round trip in between
    (exactly what the Spark job does between micro-batches)."""
    state = VesselState(mmsi)
    eps = {}
    parts = [positions] if not chunks else chunks
    for part in parts:
        state = VesselState.from_row(mmsi, state.to_row())
        state, touched = run_vessel(state, part, R)
        for e in touched:
            eps[e.episode_id] = e
    return state, sorted(eps.values(), key=lambda e: e.wait_start)


WAIT, ANCH, BERTH = "waiting_area", "anchorage", "berth"

# 1. arrives, waits 30 h at anchorage F, transits 90 min, berths
normal = track((120, 10.0, "WAIT_OFFSHORE", WAIT), (30 * 60, 0.2, "ANCH_F", ANCH),
               (90, 8.0, "WAIT_OFFSHORE", WAIT), (120, 0.1, "BERTH_LA", BERTH))
st, eps = run(normal)
assert len(eps) == 1, eps
e = eps[0]
assert e.state == "berthed" and e.zone_id == "ANCH_F" and e.berth_zone_id == "BERTH_LA"
assert e.wait_start == T0 + timedelta(minutes=120)
assert e.transit_start == T0 + timedelta(minutes=120 + 1800)
assert e.berth_time == T0 + timedelta(minutes=120 + 1800 + 90)
assert e.wait_hours == 31.5, e.wait_hours
assert st.episode is None
print("1 OK  wait 30 h + transit 1.5 h -> berthed, wait_hours = 31.5")

# 2. short stop (40 min) at anchorage: no episode
_, eps = run(track((40, 0.2, "ANCH_G", ANCH), (60, 9.0, "WAIT_OFFSHORE", WAIT)))
assert eps == []
print("2 OK  40-minute stop -> no episode")

# 3. repositioning F -> G then berth: one episode, opened in F
rep = track((300, 0.2, "ANCH_F", ANCH), (20, 8.0, "WAIT_OFFSHORE", WAIT), (300, 0.3, "ANCH_G", ANCH),
            (60, 7.0, "WAIT_OFFSHORE", WAIT), (60, 0.0, "BERTH_LB_WEST", BERTH))
_, eps = run(rep)
assert len(eps) == 1 and eps[0].state == "berthed" and eps[0].zone_id == "ANCH_F"
assert eps[0].wait_hours == round((300 + 20 + 300 + 60) / 60, 3), eps[0].wait_hours
print("3 OK  repositioning between anchorages stays one episode")

# 4. silence of 7 h while waiting -> abandoned at the last message before the gap
gap = track((180, 0.2, "ANCH_B", ANCH)) + seg(T0 + timedelta(minutes=180 + 7 * 60), 90, 0.2, "ANCH_B", ANCH)
_, eps = run(gap)
assert [x.state for x in eps] == ["abandoned", "waiting"], [x.state for x in eps]
assert eps[0].last_seen == T0 + timedelta(minutes=179)
print("4 OK  7-hour silence -> abandoned; a new waiting episode starts after")

# 5. leaves for 7 h at sea without berthing -> abandoned
_, eps = run(track((180, 0.2, "ANCH_F", ANCH), (7 * 60 + 5, 11.0, "WAIT_OFFSHORE", WAIT)))
assert len(eps) == 1 and eps[0].state == "abandoned"
print("5 OK  transit longer than 6 h -> abandoned")

# 6. same result in one batch or in random micro-batches (state saved between batches)
random.seed(7)
for trial in range(20):
    cuts = sorted(random.sample(range(1, len(normal)), 12))
    chunks = [normal[i:j] for i, j in zip([0] + cuts, cuts + [len(normal)])]
    _, eps_chunked = run(normal, chunks=chunks)
    _, eps_single = run(normal)
    assert [vars(x) for x in eps_chunked] == [vars(x) for x in eps_single]
print("6 OK  20 random micro-batch splits give exactly the single-batch episodes")

# 7. stationary at berth from the start: no episode
_, eps = run(track((600, 0.0, "BERTH_LA", BERTH)))
assert eps == []
print("7 OK  vessel already at berth -> no episode")

# 8. waiting started before the opening period: no episode
_, eps = run(track((180, 0.2, "ANCH_F", ANCH), start=datetime(2021, 8, 20)))
assert eps == []
print("8 OK  stationary run before 25 Aug -> no episode")

# 9. late and duplicate messages are ignored
dup = normal[:300] + normal[100:200] + normal[300:]
_, eps = run(dup)
assert len(eps) == 1 and eps[0].wait_hours == 31.5
print("9 OK  late / duplicate messages ignored")

# 10. silent vessel closed by the sweep
st, eps = run(track((180, 0.2, "ANCH_F", ANCH)))
assert st.episode is not None and sweep_silent(st, T0 + timedelta(hours=8), R) is None
closed = sweep_silent(st, T0 + timedelta(hours=9, minutes=1), R)
assert closed is not None and closed.state == "abandoned" and st.episode is None
print("10 OK sweep closes an episode silent for more than 6 h")

# 11. missing SOG never opens or breaks a stationary run
nosog = track((30, 0.2, "ANCH_F", ANCH), (30, None, "ANCH_F", ANCH), (40, 0.2, "ANCH_F", ANCH))
_, eps = run(nosog)
assert len(eps) == 1 and eps[0].wait_start == T0
print("11 OK missing SOG keeps the stationary run")

# 12. rules v2: a ship that leaves the area while waiting and comes back within 48 h keeps one wait
import yaml  # noqa: E402
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
R2 = Rules.from_yaml(yaml.safe_load(open(os.path.join(ROOT, "config", "rules_v2.yml"), encoding="utf-8")))
out_and_back = (track((20 * 60, 0.3, "WAIT_OFFSHORE", WAIT), (60, 9.0, "WAIT_OFFSHORE", WAIT))
                + track((50 * 60, 0.3, "WAIT_OFFSHORE", WAIT), (60, 8.0, "WAIT_OFFSHORE", WAIT),
                        (120, 0.1, "BERTH_LB_WEST", BERTH), start=T0 + timedelta(hours=51)))
_, eps_v1 = run(out_and_back)
assert [e.state for e in eps_v1] == ["abandoned", "berthed"], [e.state for e in eps_v1]
R_saved, R = R, R2
_, eps_v2 = run(out_and_back)
R = R_saved
assert len(eps_v2) == 1 and eps_v2[0].state == "berthed" and eps_v2[0].wait_start == T0, eps_v2
assert eps_v2[0].wait_hours == 51 + 50 + 1, eps_v2[0].wait_hours
print("12 OK rules v2: 30 h away then back -> one berthed episode (v1: abandoned + new episode)")

print("ALL GOLD LOGIC TESTS PASSED")
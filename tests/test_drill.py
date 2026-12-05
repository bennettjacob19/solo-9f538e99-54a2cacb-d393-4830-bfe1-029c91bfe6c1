"""End-to-end tests: two real HTTP /metrics targets, real scrape rounds.

Run with:  python -m pytest tests -q
"""
from __future__ import annotations

import threading
import time

import pytest
import requests
from werkzeug.serving import make_server

from app.engine import MigrationDrill, parse_sample
from app.target_app import create_target_app


class LiveTarget:
    def __init__(self):
        self.app = create_target_app()
        self.server = make_server("127.0.0.1", 0, self.app, threaded=True)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def old_url(self):
        return f"http://127.0.0.1:{self.port}/old/metrics"

    @property
    def new_url(self):
        return f"http://127.0.0.1:{self.port}/new/metrics"

    def stop(self):
        self.server.shutdown()


@pytest.fixture()
def live():
    t = LiveTarget()
    yield t
    t.stop()


def wait_idle(drill: MigrationDrill, rounds: int, timeout: float = 10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        state = drill.state()
        if len(state["rounds"]) >= rounds:
            done = [r for r in state["rounds"][:rounds] if r["in_flight"] == 0]
            if len(done) == rounds:
                return state
        time.sleep(0.05)
    raise AssertionError("rounds did not settle")


def test_real_http_scrape_admits_first_sample(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=3, timeout_s=2,
                    old_mode="slow", old_slow_ms=120, new_mode="fast")
    drill.open_round()
    state = wait_idle(drill, 1)
    # cap=3: fixed(old) + shared: old then new -> 3 dispatched.
    assert state["rounds"][0]["dispatched"] == 3
    assert state["rounds"][0]["by_shard"] == {"old": 2, "new": 1}
    # New (fast) beat old (120ms) in round 1 -> cutover round 1.
    assert state["takeover_round"] == 1
    assert state["rounds"][0]["targets"]["migrated"]["source"].startswith("new#")

    # Round 2 planned after cutover: old no longer scraped for migrated, so
    # only the fixed target's reserved slot goes to old and new gets one
    # shared slot; the remaining shared slot stays unused.
    drill.open_round()
    state = wait_idle(drill, 2)
    rnd2 = state["rounds"][1]
    assert rnd2["by_shard"] == {"old": 1, "new": 1}
    assert rnd2["unused_slots"] == 1
    assert rnd2["targets"]["migrated"]["source"].startswith("new#")
    assert rnd2["targets"]["fixed"]["source"].startswith("old#")


def test_takeover_on_first_round_after_old_last_round(live):
    """Shared remainder of exactly one slot: old owns it until it stops."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=2, cap=2, timeout_s=2)
    for _ in range(3):
        drill.open_round()
        state = wait_idle(drill, len(drill.state()["rounds"]))
        rnd = state["rounds"][-1]
        if rnd["round"] <= 2:
            assert rnd["dispatched"] == 2
            assert rnd["by_shard"] == {"old": 2, "new": 0}
            assert rnd["targets"]["migrated"]["source"].startswith("old#")
            assert rnd["targets"]["fixed"]["source"].startswith("old#")
        else:
            # Old shard retired; new gets the single shared slot.  The fixed
            # target's reserved slot cannot be filled (it only exists on old),
            # so the fixed target goes missing from round 3 on.
            assert rnd["dispatched"] == 1
            assert rnd["unused_slots"] == 1
            assert rnd["by_shard"] == {"old": 0, "new": 1}
            assert rnd["targets"]["migrated"]["source"].startswith("new#")
            assert rnd["targets"]["fixed"]["missing"] is True
    assert state["takeover_round"] == 3


def test_shared_remainder_only_one_scrape_when_cap_two(live):
    """cap=2 -> one fixed + one shared; old owns the shared slot while allowed."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=2, cap=2, timeout_s=2,
                    old_mode="fast", new_mode="fast")
    for _ in range(4):
        drill.open_round()
        state = wait_idle(drill, len(drill.state()["rounds"]))
    r1, r2, r3, r4 = state["rounds"]
    assert r1["dispatched"] == 2 and r1["by_shard"] == {"old": 2, "new": 0}
    assert r1["targets"]["migrated"]["source"].startswith("old#")
    assert r1["targets"]["fixed"]["source"].startswith("old#")
    assert r2["by_shard"] == {"old": 2, "new": 0}
    # Old retired after round 2: new captures the only shared slot.
    assert r3["by_shard"] == {"old": 0, "new": 1}
    assert r3["unused_slots"] == 1
    assert r3["fixed_slot_used"] is False
    assert r3["targets"]["fixed"]["missing"] is True
    assert state["takeover_round"] == 3
    assert r4["targets"]["migrated"]["source"].startswith("new#")


def test_old_last_round_zero_is_no_old_requests(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=0, cap=3, timeout_s=2)
    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["by_shard"]["old"] == 0
    assert rnd["dispatched"] == 1
    assert rnd["targets"]["fixed"]["missing"] is True
    assert rnd["targets"]["migrated"]["source"].startswith("new#")


def test_failure_consumes_shared_slot(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=1, cap=2, timeout_s=2, old_mode="fail")
    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["by_shard"] == {"old": 2, "new": 0}
    assert rnd["targets"]["migrated"]["missing"] is True
    assert rnd["targets"]["migrated"]["failed"] == 1
    # Old's failure consumed the shared slot; next round old stops.
    drill.open_round()
    state = wait_idle(drill, 2)
    assert state["rounds"][1]["by_shard"] == {"old": 0, "new": 1}
    assert state["takeover_round"] == 2


def test_late_old_reply_after_takeover_dropped(live):
    """New slow (300ms), old slow (150ms): old leaves after new cutover."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=3, timeout_s=3,
                    old_mode="slow", old_slow_ms=800,
                    new_mode="slow", new_slow_ms=150)
    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["takeover"] is True
    migrated = rnd["targets"]["migrated"]
    assert migrated["sample"]["shard"] == "new"
    dropped = [a for a in migrated["attempts"] if a["status"] == "dropped"]
    assert len(dropped) == 1 and dropped[0]["shard"] == "old"
    assert dropped[0]["seq"] is not None
    assert dropped[0]["duration_ms"] >= 800


def test_round_can_open_while_previous_in_flight(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=1,
                    old_mode="slow", old_slow_ms=2500)
    started = time.time()
    for _ in range(3):
        drill.open_round()  # must not block on any earlier round
    assert time.time() - started < 0.5
    state = drill.state()
    assert len(state["rounds"]) == 3
    # Every round has its own in-flight requests while the next opens.
    assert all(r["in_flight"] > 0 for r in state["rounds"])
    state = wait_idle(drill, 3)
    # old owns the only shared slot in each round and times out at 1s.
    for r in state["rounds"]:
        assert r["targets"]["migrated"]["missing"] is True
        assert r["targets"]["migrated"]["failed"] == 1
    assert [r["in_flight"] for r in state["rounds"]] == [0, 0, 0]
    # Failing consumes the shared slot, so each round still has 2 dispatches.
    assert [r["dispatched"] for r in state["rounds"]] == [2, 2, 2]


def test_duplicate_in_same_round_dropped(live):
    """cap=3 gives old + new in one round; the loser is dropped, not missing.

    With the split, cap=3 leaves two shared slots: one to old, one to new.
    """
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=3, timeout_s=2)
    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["targets"]["migrated"]["missing"] is False
    assert rnd["targets"]["migrated"]["admitted"] == 1
    assert rnd["targets"]["migrated"]["dropped"] == 1
    assert rnd["dispatched"] == 3


def test_config_validation():
    drill = MigrationDrill("http://x/old", "http://x/new")
    with pytest.raises(Exception):
        drill.configure(cap=0)
    with pytest.raises(Exception):
        drill.configure(old_mode="whatever")


def test_parse_sample_roundtrip():
    text = (
        '# TYPE demo_seq counter\n'
        'demo_seq{shard="old",target="migrated",seq="7"} 7\n'
        'demo_served_at{shard="old",target="migrated",seq="7"} 1.5\n'
    )
    assert parse_sample(text, "old", "migrated")["seq"] == "7"
    assert parse_sample(text, "new", "migrated") is None
    assert parse_sample(text, "old", "fixed") is None
    assert parse_sample("garbage", "old", "migrated") is None


def test_reconfigure_during_flight_discards_stale_replies(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=2,
                    old_mode="slow", old_slow_ms=500)
    drill.open_round()
    time.sleep(0.1)
    drill.configure(old_last_round=5, cap=2, timeout_s=2)  # resets rounds
    time.sleep(0.6)  # old round's replies land now; must not crash/corrupt
    state = drill.state()
    assert state["rounds"] == []
    drill.open_round()
    state = wait_idle(drill, 1)
    assert state["rounds"][0]["targets"]["fixed"]["source"].startswith("old#")
    assert state["rounds"][0]["targets"]["migrated"]["source"].startswith("old#")


def test_app_api_endpoints(live):
    from app.main import create_app

    app = create_app()
    app.config["TESTING"] = True
    client = app.test_client()
    assert client.get("/api/state").status_code == 200
    bad = client.post("/api/config", json={"cap": 0})
    assert bad.status_code == 400 and "error" in bad.get_json()
    ok = client.post("/api/config", json={
        "old_last_round": 2, "cap": 3, "timeout_s": 3,
        "old_mode": "fast", "new_mode": "fast",
    })
    assert ok.status_code == 200
    client.post("/api/config", json={
        "old_last_round": 1, "cap": 2, "timeout_s": 3,
        "old_mode": "fast", "new_mode": "fast",
    })
    assert client.get("/api/state").get_json()["next_round"] == 1

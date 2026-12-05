"""End-to-end tests: real HTTP /metrics + /batch targets, real scrape rounds.

The drill now merges the old shard's fixed + migrated fetches into one
``/old/batch`` HTTP request (charged to the fixed reserved slot); the saved
shared slot goes to the new shard.  These tests lock that semantics:

* one batch request == one actual dispatch, even on whole-batch failure;
* the two batch items are adjudicated independently (partial failure / invalid);
* cap=1 sends only the reserved batch (both items), no new request;
* cap=2 sends old batch + new migrated every round;
* a batch still in flight at takeover settles fixed normally while its
  migrated old item is dropped;
* rounds can still be opened while earlier rounds are in flight.

Run with:  PYTHONPATH=/tmp/pylibs python -m pytest tests -q
"""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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
    def base(self):
        return f"http://127.0.0.1:{self.port}"

    @property
    def old_url(self):
        return f"{self.base}/old/metrics"

    @property
    def new_url(self):
        return f"{self.base}/new/metrics"

    def state(self):
        return requests.get(f"{self.base}/targets/state", timeout=5).json()

    def hits(self):
        return dict(self.state().get("endpoint_hits", {}))

    def seq(self):
        return dict(self.state().get("seq", {}))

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
        time.sleep(0.02)
    raise AssertionError("rounds did not settle")


def wait_for(drill: MigrationDrill, predicate, timeout: float = 3.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = drill.state()
        if predicate(last):
            return last
        time.sleep(0.02)
    return last


# ---------------------------------------------------------------------------
# Batch endpoint itself
# ---------------------------------------------------------------------------

def test_batch_endpoint_returns_independent_items_and_counts_hits(live):
    h0 = live.hits()
    s0 = live.seq()

    # Partial failure inside the batch: fixed ok, migrated explicitly failed.
    r = requests.get(
        f"{live.base}/old/batch?targets=fixed,migrated&migrated_fail=1",
        timeout=5)
    assert r.status_code == 200
    data = r.json()
    assert data["batch"] is True and data["shard"] == "old"
    assert [x["target"] for x in data["results"]] == ["fixed", "migrated"]
    by = {x["target"]: x for x in data["results"]}
    assert by["fixed"]["ok"] is True
    assert parse_sample(by["fixed"]["text"], "old", "fixed")["seq"] == \
        by["fixed"]["seq"]
    assert by["migrated"]["ok"] is False
    assert by["migrated"]["http_status"] == 503

    h1 = live.hits()
    assert h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1
    s1 = live.seq()
    assert s1.get("old/fixed", 0) - s0.get("old/fixed", 0) == 1
    assert s1.get("old/migrated", 0) - s0.get("old/migrated", 0) == 0

    # Per-item slow control delays only the batch response duration.
    t0 = time.time()
    r = requests.get(
        f"{live.base}/old/batch?targets=fixed,migrated"
        f"&migrated_latency_ms=150", timeout=5)
    elapsed = (time.time() - t0) * 1000
    assert r.status_code == 200 and elapsed >= 140
    assert all(x["ok"] for x in r.json()["results"])

    # Batch-level fail is a whole-batch 503 but still one hit.
    h2 = live.hits()
    r = requests.get(f"{live.base}/old/batch?fail=1", timeout=5)
    assert r.status_code == 503
    h3 = live.hits()
    assert h3.get("old/batch", 0) - h2.get("old/batch", 0) == 1

    # Standalone metrics endpoints remain available and counted separately.
    h4 = live.hits()
    assert requests.get(f"{live.old_url}?target=fixed", timeout=5).status_code == 200
    h5 = live.hits()
    assert h5.get("old/metrics", 0) - h4.get("old/metrics", 0) == 1


# ---------------------------------------------------------------------------
# Core merge semantics through the engine
# ---------------------------------------------------------------------------

def test_cap_two_merges_old_two_fetches_into_one_batch_and_frees_slot(live):
    """cap=2: one reserved batch (fixed+migrated) + one new migrated request."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=3,
                    batch_migrated_mode="slow", batch_migrated_slow_ms=150,
                    new_mode="fast")
    h0 = live.hits()
    s0 = live.seq()

    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]

    # Exactly TWO real HTTP requests: one merged old batch and one new scrape.
    assert rnd["dispatched"] == 2
    assert rnd["by_shard"] == {"old": 1, "new": 1}
    assert rnd["batch_count"] == 1
    assert rnd["unused_slots"] == 0
    assert state["totals"]["batch_dispatched"] == 1

    old_d = [d for d in rnd["dispatches"] if d["shard"] == "old"][0]
    new_d = [d for d in rnd["dispatches"] if d["shard"] == "new"][0]
    assert old_d["kind"] == "batch" and old_d["path"] == "/old/batch"
    assert old_d["targets"] == ["fixed", "migrated"]
    assert old_d["status"] == "ok" and old_d["http_status"] == 200
    assert new_d["kind"] == "metrics" and new_d["path"] == "/new/metrics"
    assert new_d["targets"] == ["migrated"]

    # Server-side proof: the single batch produced both target sequences and
    # hit /old/batch exactly once; /old/metrics was never called by the drill.
    h1 = live.hits()
    assert h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1
    assert h1.get("new/metrics", 0) - h0.get("new/metrics", 0) == 1
    assert h1.get("old/metrics", 0) - h0.get("old/metrics", 0) == 0
    s1 = live.seq()
    assert s1.get("old/fixed", 0) - s0.get("old/fixed", 0) == 1
    assert s1.get("old/migrated", 0) - s0.get("old/migrated", 0) == 1

    # New is fast while the batch's migrated item is delayed: new admits and
    # takes over in round 1; the batch's migrated item is the late old sample.
    assert state["takeover_round"] == 1
    assert rnd["takeover"] is True
    fixed = rnd["targets"]["fixed"]
    migrated = rnd["targets"]["migrated"]
    assert fixed["sample"]["source"].startswith("old#")
    assert fixed["sample"]["batched"] is True
    assert fixed["sample"]["admitted_elapsed_ms"] is not None
    assert fixed["sample"]["admitted_elapsed_ms"] >= 140
    assert migrated["sample"]["source"].startswith("new#")

    batch_mig = [a for a in migrated["attempts"]
                 if a["dispatch_id"] == old_d["id"]][0]
    assert batch_mig["status"] == "dropped"
    assert "接管后迟到" in batch_mig["reason"]
    assert batch_mig["seq"] is not None
    assert batch_mig["duration_ms"] >= 140
    batch_fixed = [a for a in fixed["attempts"]
                   if a["dispatch_id"] == old_d["id"]][0]
    assert batch_fixed["status"] == "admitted"


def test_cap_one_reserved_batch_only_carries_both_items(live):
    """Boundary cap=1: the reserved slot funds exactly one merged batch."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=1, timeout_s=2)
    h0 = live.hits()

    drill.open_round()
    state = wait_idle(drill, 1)
    r1 = state["rounds"][0]
    assert r1["dispatched"] == 1
    assert r1["by_shard"] == {"old": 1, "new": 0}
    assert r1["unused_slots"] == 0
    assert r1["batch_count"] == 1
    old_d = r1["dispatches"][0]
    assert old_d["kind"] == "batch" and old_d["targets"] == ["fixed", "migrated"]
    assert old_d["status"] == "ok"
    # Both items settle from the one batch; no new request can ever be planned.
    assert r1["targets"]["fixed"]["source"].startswith("old#")
    assert r1["targets"]["migrated"]["source"].startswith("old#")
    assert state["takeover_round"] is None
    assert any("上限为 1" in w for w in state["diagnostics"]["warnings"])

    h1 = live.hits()
    assert h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1
    assert h1.get("new/metrics", 0) - h0.get("new/metrics", 0) == 0

    # A second cap=1 round behaves the same; still no takeover.
    drill.open_round()
    state = wait_idle(drill, 2)
    r2 = state["rounds"][1]
    assert r2["dispatched"] == 1 and r2["by_shard"] == {"old": 1, "new": 0}
    assert r2["targets"]["fixed"]["source"].startswith("old#")
    assert r2["targets"]["migrated"]["source"].startswith("old#")
    assert state["takeover_round"] is None


def test_partial_batch_failure_fixed_still_admitted_and_new_takes_over(live):
    """Trial: batch migrated item fails independently; fixed item is recorded."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=3,
                     batch_migrated_mode="fail",
                     batch_migrated_slow_ms=0, new_mode="fast")
    h0 = live.hits()

    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]

    assert rnd["dispatched"] == 2  # batch still one request + new one
    old_d = [d for d in rnd["dispatches"] if d["shard"] == "old"][0]
    # The batch HTTP call itself succeeded (200 envelope); only its item failed.
    assert old_d["status"] == "ok" and old_d["http_status"] == 200
    item_by_target = {i["target"]: i for i in old_d["items"]}
    assert item_by_target["fixed"]["status"] == "admitted"
    assert item_by_target["migrated"]["status"] == "failed"
    assert item_by_target["migrated"]["http_status"] == 503

    fixed = rnd["targets"]["fixed"]
    migrated = rnd["targets"]["migrated"]
    assert fixed["sample"] is not None and fixed["source"].startswith("old#")
    assert fixed["admitted"] == 1 and fixed["failed"] == 0
    # The failed batch item leaves migrated empty for old; the new request wins.
    assert migrated["sample"]["source"].startswith("new#")
    assert migrated["admitted"] == 1 and migrated["failed"] == 1
    assert state["takeover_round"] == 1
    assert state["diagnostics"]["batch_partial_failures"] == [
        {"round": 1, "target": "migrated", "status": "failed",
         "reason": item_by_target["migrated"]["reason"]},
    ]
    assert any("批内" in w and "迁移目标" in w
               for w in state["diagnostics"]["warnings"])

    h1 = live.hits()
    assert h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1


def test_batch_item_invalid_other_item_still_admitted(live):
    """An unparseable batch item is 'invalid'; the sibling item is admitted."""
    valid_fixed = (
        '# TYPE demo_seq counter\n'
        'demo_seq{shard="old",target="fixed",seq="9001"} 9001\n'
        'demo_served_at{shard="old",target="fixed",seq="9001"} 1.5\n'
    )
    envelope = json.dumps({
        "batch": True, "shard": "old", "targets": ["fixed", "migrated"],
        "results": [
            {"target": "fixed", "ok": True, "http_status": 200,
             "seq": "9001", "text": valid_fixed},
            {"target": "migrated", "ok": True, "http_status": 200,
             "seq": "9002", "text": "this is not a metrics exposition\n"},
        ],
    }).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.startswith("/old/batch"):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(envelope)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, *args):
            pass

    stub = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = stub.server_address[1]
    t = threading.Thread(target=stub.serve_forever, daemon=True)
    t.start()
    try:
        drill = MigrationDrill(
            f"http://127.0.0.1:{port}/old/metrics", live.new_url)
        drill.configure(old_last_round=5, cap=2, timeout_s=3)
        drill.open_round()
        state = wait_idle(drill, 1)
        rnd = state["rounds"][0]
        fixed = rnd["targets"]["fixed"]
        migrated = rnd["targets"]["migrated"]
        assert fixed["sample"] is not None
        assert fixed["sample"]["source"] == "old#9001"
        # The stub's migrated item is invalid; the real new shard supplies the
        # admitted migrated sample and triggers takeover.
        assert migrated["sample"]["shard"] == "new"
        bad = [a for a in migrated["attempts"]
               if a["shard"] == "old" and a["status"] == "invalid"]
        assert len(bad) == 1 and "可解析" in bad[0]["reason"]
        assert state["takeover_round"] == 1
    finally:
        stub.shutdown()


def test_takeover_while_old_batch_in_flight_late_batch_credits_fixed(live):
    """Trial C: 900ms batch migration item; new takes over while batch flies."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=5,
                    batch_migrated_mode="slow",
                    batch_migrated_slow_ms=900, new_mode="fast")

    drill.open_round()

    # Catch the window where takeover has happened but the old batch is still
    # the single in-flight HTTP request and fixed has not settled yet.
    mid = wait_for(drill, lambda s: (
        s["takeover_round"] == 1
        and s["rounds"][0]["dispatches"][0]["status"] == "in_flight"
        and any(d["kind"] == "batch" and d["status"] == "in_flight"
                for d in s["rounds"][0]["dispatches"])))
    rmid = mid["rounds"][0]
    assert rmid["targets"]["fixed"]["missing"] is True
    assert any(d["kind"] == "batch" and d["status"] == "in_flight"
               for d in rmid["dispatches"])

    state = wait_idle(drill, 1, timeout=10)
    rnd = state["rounds"][0]
    old_d = [d for d in rnd["dispatches"] if d["kind"] == "batch"][0]

    assert rnd["dispatched"] == 2
    assert old_d["status"] == "ok"
    assert old_d["duration_ms"] >= 850
    # The late old batch still credits the fixed target ...
    fixed = rnd["targets"]["fixed"]
    assert fixed["sample"]["shard"] == "old"
    assert fixed["sample"]["source"].startswith("old#")
    assert fixed["sample"]["admitted_elapsed_ms"] >= 850
    # ... while its migrating old sample is discarded after takeover.
    migrated = rnd["targets"]["migrated"]
    assert migrated["sample"]["shard"] == "new"
    assert migrated["sample"]["source"].startswith("new#")
    old_mig = [a for a in migrated["attempts"] if a["shard"] == "old"]
    assert len(old_mig) == 1 and old_mig[0]["status"] == "dropped"
    assert "接管后迟到" in old_mig[0]["reason"]
    assert old_mig[0]["duration_ms"] >= 850
    assert state["takeover_events"][0]["seq"] == migrated["sample"]["seq"]


def test_migrated_first_valid_wins_between_batch_and_new(live):
    """Both migrated samples are valid: first admitted, the other dropped."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=2)
    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]

    assert rnd["dispatched"] == 2
    migrated = rnd["targets"]["migrated"]
    assert migrated["admitted"] == 1
    assert migrated["dropped"] == 1
    assert rnd["targets"]["fixed"]["admitted"] == 1

    winners = {migrated["sample"]["shard"]}
    dropped = [a for a in migrated["attempts"] if a["status"] == "dropped"]
    assert len(dropped) == 1
    if winners == {"new"}:
        # New won the race and cut over; the batch's old item is a late drop.
        assert state["takeover_round"] == 1
        assert dropped[0]["shard"] == "old"
        assert "接管后迟到" in dropped[0]["reason"]
    else:
        # The batch's old sample landed first; the new duplicate is dropped and
        # no cutover happens this round (a later round can still cut over).
        assert state["takeover_round"] is None
        assert dropped[0]["shard"] == "new"
        assert "重复样本" in dropped[0]["reason"]


def test_cap_two_arc_old_last_round_retirement(live):
    """Rounds 1-2 carry both targets in the batch; round 3+ old is retired."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=2, cap=2, timeout_s=3,
                    batch_migrated_mode="slow", batch_migrated_slow_ms=120)
    for _ in range(3):
        drill.open_round()
        state = wait_idle(drill, len(drill.state()["rounds"]))

    r1, r2, r3 = state["rounds"]
    assert state["takeover_round"] == 1

    assert r1["dispatched"] == 2 and r1["by_shard"] == {"old": 1, "new": 1}
    assert r1["dispatches"][0]["targets"] == ["fixed", "migrated"]
    assert r1["targets"]["fixed"]["source"].startswith("old#")
    assert r1["targets"]["migrated"]["source"].startswith("new#")

    # After round-1 cutover the round-2 old batch carries fixed only.
    assert r2["dispatched"] == 2 and r2["by_shard"] == {"old": 1, "new": 1}
    old_d2 = [d for d in r2["dispatches"] if d["shard"] == "old"][0]
    assert old_d2["targets"] == ["fixed"]
    assert not r2["old_sent_for_migrated"]
    assert r2["targets"]["fixed"]["source"].startswith("old#")
    assert r2["targets"]["migrated"]["source"].startswith("new#")

    # Old shard's last allowed round was 2: round 3 has no old dispatch, the
    # reserved fixed slot stays empty (fixed missing), new keeps the shared slot.
    assert r3["dispatched"] == 1
    assert r3["by_shard"] == {"old": 0, "new": 1}
    assert r3["unused_slots"] == 1
    assert r3["fixed_slot_used"] is False
    assert r3["targets"]["fixed"]["missing"] is True
    assert r3["targets"]["migrated"]["source"].startswith("new#")
    assert state["diagnostics"]["old_last_send_round"] == 2


def test_old_last_round_zero_has_no_old_batch(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=0, cap=2, timeout_s=2)
    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["by_shard"] == {"old": 0, "new": 1}
    assert rnd["dispatched"] == 1 and rnd["unused_slots"] == 1
    assert rnd["batch_count"] == 0
    assert rnd["targets"]["fixed"]["missing"] is True
    assert rnd["fixed_slot_used"] is False
    assert rnd["targets"]["migrated"]["source"].startswith("new#")
    assert state["takeover_round"] == 1


def test_whole_batch_failure_counts_once_and_new_takes_over(live):
    """old_mode=fail fails the whole batch HTTP call; still one dispatch."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=3, cap=2, timeout_s=2, old_mode="fail")
    h0 = live.hits()

    drill.open_round()
    state = wait_idle(drill, 1)
    r1 = state["rounds"][0]
    assert r1["dispatched"] == 2  # failed batch is still one real request
    old_d = [d for d in r1["dispatches"] if d["shard"] == "old"][0]
    assert old_d["status"] == "failed" and old_d["http_status"] == 503
    assert all(i["status"] == "failed" for i in old_d["items"])
    assert r1["targets"]["fixed"]["missing"] is True
    assert r1["targets"]["migrated"]["sample"]["source"].startswith("new#")
    assert state["takeover_round"] == 1

    h1 = live.hits()
    assert h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1

    # Round 2: cutover means the failing old batch only carries fixed now.
    drill.open_round()
    state = wait_idle(drill, 2)
    r2 = state["rounds"][1]
    old_d2 = [d for d in r2["dispatches"] if d["shard"] == "old"][0]
    assert old_d2["targets"] == ["fixed"]
    assert old_d2["status"] == "failed"
    assert r2["dispatched"] == 2
    assert r2["targets"]["fixed"]["missing"] is True
    assert r2["targets"]["migrated"]["source"].startswith("new#")


def test_round_can_open_while_previous_in_flight(live):
    """Three rounds opened back-to-back; slow batches time out independently."""
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=1,
                    old_mode="slow", old_slow_ms=2500, new_mode="fail")
    started = time.time()
    for _ in range(3):
        drill.open_round()  # must not block on any earlier round
    assert time.time() - started < 0.5
    state = drill.state()
    assert len(state["rounds"]) == 3
    # Each round has its old batch still outstanding (1s client timeout vs 2.5s
    # server delay) while the fast new failure has already settled.
    assert all(r["in_flight"] >= 1 for r in state["rounds"])

    state = wait_idle(drill, 3, timeout=10)
    for r in state["rounds"]:
        assert r["dispatched"] == 2
        assert r["by_shard"] == {"old": 1, "new": 1}
        # Whole-batch timeout marks both batch items timeout ...
        assert r["targets"]["fixed"]["missing"] is True
        assert any(a["status"] == "timeout"
                   for a in r["targets"]["fixed"]["attempts"])
        mig_status = {a["status"] for a in r["targets"]["migrated"]["attempts"]}
        assert "timeout" in mig_status and "failed" in mig_status
        assert r["targets"]["migrated"]["missing"] is True
        assert r["in_flight"] == 0
    assert [r["dispatched"] for r in state["rounds"]] == [2, 2, 2]
    assert state["takeover_round"] is None


def test_reconfigure_during_flight_discards_stale_batches(live):
    drill = MigrationDrill(live.old_url, live.new_url)
    drill.configure(old_last_round=5, cap=2, timeout_s=2,
                    old_mode="slow", old_slow_ms=500)
    drill.open_round()
    time.sleep(0.1)
    drill.configure(old_last_round=5, cap=2, timeout_s=2)  # resets rounds
    time.sleep(0.7)  # stale slow batch replies land now; must not touch state
    state = drill.state()
    assert state["rounds"] == []

    drill.open_round()
    state = wait_idle(drill, 1)
    rnd = state["rounds"][0]
    assert rnd["dispatched"] == 2
    assert rnd["targets"]["fixed"]["source"].startswith("old#")
    assert rnd["targets"]["migrated"]["sample"] is not None


# ---------------------------------------------------------------------------
# Validation / parsing / HTTP API
# ---------------------------------------------------------------------------

def test_config_validation():
    drill = MigrationDrill("http://x/old", "http://x/new")
    with pytest.raises(Exception):
        drill.configure(cap=0)
    with pytest.raises(Exception):
        drill.configure(old_mode="whatever")
    with pytest.raises(Exception):
        drill.configure(batch_migrated_mode="whatever")
    with pytest.raises(Exception):
        drill.configure(batch_migrated_slow_ms=-1)
    cfg = drill.configure(cap=2, batch_migrated_mode="fail",
                          batch_migrated_slow_ms=250)["config"]
    assert cfg["batch_migrated_mode"] == "fail"
    assert cfg["batch_migrated_slow_ms"] == 250.0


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


def test_app_api_endpoints_and_page_controls(live):
    from app.main import create_app

    app = create_app()
    app.config["TESTING"] = True
    client = app.test_client()
    assert client.get("/api/state").status_code == 200
    bad = client.post("/api/config", json={"cap": 0})
    assert bad.status_code == 400 and "error" in bad.get_json()

    ok = client.post("/api/config", json={
        "old_last_round": 2, "cap": 2, "timeout_s": 3,
        "old_mode": "fast", "new_mode": "fast",
        "batch_migrated_mode": "fail", "batch_migrated_slow_ms": 300,
    })
    assert ok.status_code == 200
    cfg = ok.get_json()["config"]
    assert cfg["cap"] == 2
    assert cfg["batch_migrated_mode"] == "fail"
    assert cfg["batch_migrated_slow_ms"] == 300.0

    page = client.get("/")
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert "batch_migrated_mode" in html
    assert "batch_migrated_slow_ms" in html
    assert "/old/batch" in html

    js = client.get("/static/app.js")
    assert js.status_code == 200
    assert "renderDispatches" in js.get_data(as_text=True)

    client.post("/api/config", json={
        "old_last_round": 1, "cap": 2, "timeout_s": 3,
        "old_mode": "fast", "new_mode": "fast",
    })
    assert client.get("/api/state").get_json()["next_round"] == 1

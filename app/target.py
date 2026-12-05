"""Two real HTTP /metrics endpoints acting as the old and new scrape shards.

A request may carry `target` (which fixed/migrating target is being scraped),
`latency_ms` (artificial slow reply) and `fail=1` (return 503).  Every valid
exposition carries a per-target sequence number so the UI can prove which
request produced the admitted sample.
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict

from flask import Response, request

_lock = threading.Lock()
_seq = defaultdict(int)


def _arg_float(name: str) -> float:
    try:
        return max(0.0, float(request.args.get(name, "0")))
    except ValueError:
        return 0.0


def _seq_for(shard: str, target: str) -> int:
    with _lock:
        key = (shard, target)
        _seq[key] += 1
        return _seq[key]


def _exposition(shard: str, target: str, seq: int) -> str:
    stamp = f"{time.time():.6f}"
    return "\n".join([
        "# HELP demo_up Scrape target reachable",
        "# TYPE demo_up gauge",
        f'demo_up{{shard="{shard}",target="{target}",seq="{seq}"}} 1',
        "# HELP demo_seq Monotonic sample sequence on this shard",
        "# TYPE demo_seq counter",
        f'demo_seq{{shard="{shard}",target="{target}",seq="{seq}"}} {seq}',
        "# HELP demo_served_at Unix time the sample was produced",
        "# TYPE demo_served_at gauge",
        f'demo_served_at{{shard="{shard}",target="{target}",seq="{seq}"}} {stamp}',
    ]) + "\n"


def _scrape(shard: str) -> Response:
    target = request.args.get("target", "migrated")
    delay = _arg_float("latency_ms") / 1000.0
    if delay:
        time.sleep(delay)
    if request.args.get("fail") == "1":
        resp = Response(f'{shard} shard unavailable\n', status=503,
                        mimetype="text/plain")
        resp.headers["X-Sample-Shard"] = shard
        return resp
    seq = _seq_for(shard, target)
    resp = Response(_exposition(shard, target, seq), status=200,
                    mimetype="text/plain")
    resp.headers["X-Sample-Shard"] = shard
    return resp


def register_targets(app) -> None:
    @app.get("/old/metrics")
    def old_metrics():
        return _scrape("old")

    @app.get("/new/metrics")
    def new_metrics():
        return _scrape("new")

    @app.get("/targets/state")
    def targets_state():
        with _lock:
            return {"seq": {f"{s}/{t}": n for (s, t), n in _seq.items()}}

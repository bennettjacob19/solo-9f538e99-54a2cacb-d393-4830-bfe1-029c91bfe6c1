"""Two real HTTP /metrics endpoints acting as the old and new scrape shards.

A request may carry `target` (which fixed/migrating target is being scraped),
`latency_ms` (artificial slow reply) and `fail=1` (return 503).  Every valid
exposition carries a per-target sequence number so the UI can prove which
request produced the admitted sample.

The drill merges the old shard's two per-target fetches (``fixed`` and
``migrated``) into a single HTTP request against ``/<shard>/batch``.  The batch
endpoint returns one independent result per requested target:

* ``targets=fixed,migrated`` selects the items;
* batch-level ``latency_ms`` / ``fail=1`` slow down or fail the whole request;
* ``<target>_latency_ms`` / ``<target>_fail=1`` affect only one item, so the
  in-batch migrated target can be slowed or failed while the fixed item still
  succeeds (partial batch failure).

A batch-level HTTP 200 with per-item ``ok: false`` results is a *partial*
failure; a non-200 batch response is a *whole* batch failure.  Either way the
call is one HTTP request and therefore counts as one actual dispatch.
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict

from flask import Response, jsonify, request

_lock = threading.Lock()
_seq = defaultdict(int)
# Count actual HTTP requests per endpoint so tests / live checks can prove that
# two per-target scrapes were merged into one batch request.
_hits = defaultdict(int)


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


def _count_hit(kind: str, shard: str) -> None:
    with _lock:
        _hits[f"{shard}/{kind}"] += 1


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
    _count_hit("metrics", shard)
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


def _batch_targets() -> list[str]:
    raw = request.args.get("targets", "fixed,migrated")
    targets: list[str] = []
    for part in raw.split(","):
        name = part.strip()
        if name and name not in targets:
            targets.append(name)
    # A batch never carries an unbounded number of items in this drill.
    return targets[:8] or ["migrated"]


def _batch_scrape(shard: str) -> Response:
    _count_hit("batch", shard)
    targets = _batch_targets()

    # Batch-level simulation applies to the single merged HTTP request.
    batch_delay = _arg_float("latency_ms") / 1000.0
    if batch_delay:
        time.sleep(batch_delay)
    if request.args.get("fail") == "1":
        resp = Response(f'{shard} batch unavailable\n', status=503,
                        mimetype="text/plain")
        resp.headers["X-Sample-Shard"] = shard
        resp.headers["X-Batch-Targets"] = ",".join(targets)
        return resp

    results = []
    for target in targets:
        # Per-item controls: only this target's sample is slowed / failed.
        item_delay = _arg_float(f"{target}_latency_ms") / 1000.0
        if item_delay:
            time.sleep(item_delay)
        if request.args.get(f"{target}_fail") == "1":
            results.append({
                "target": target,
                "ok": False,
                "http_status": 503,
                "reason": f"{shard} shard target={target} simulated failure",
            })
            continue
        seq = _seq_for(shard, target)
        results.append({
            "target": target,
            "ok": True,
            "http_status": 200,
            "seq": str(seq),
            "text": _exposition(shard, target, seq),
        })

    payload = {"batch": True, "shard": shard, "targets": targets,
               "results": results}
    resp = jsonify(payload)
    resp.headers["X-Sample-Shard"] = shard
    resp.headers["X-Batch-Targets"] = ",".join(targets)
    return resp


def register_targets(app) -> None:
    @app.get("/old/metrics")
    def old_metrics():
        return _scrape("old")

    @app.get("/new/metrics")
    def new_metrics():
        return _scrape("new")

    @app.get("/old/batch")
    def old_batch():
        return _batch_scrape("old")

    @app.get("/new/batch")
    def new_batch():
        return _batch_scrape("new")

    @app.get("/targets/state")
    def targets_state():
        with _lock:
            return {
                "seq": {f"{s}/{t}": n for (s, t), n in _seq.items()},
                "endpoint_hits": dict(_hits),
            }

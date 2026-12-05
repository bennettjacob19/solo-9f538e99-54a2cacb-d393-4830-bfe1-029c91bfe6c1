"""Scrape-round engine for a quota-limited Prometheus shard migration drill.

Data model
----------
There are two *targets*: ``fixed`` (never migrated) and ``migrated`` (the one
being moved).  There are two *shards*: ``old`` and ``new``, each exposing a
real HTTP ``/metrics`` (and, for the merged old-shard fetch, a ``/batch``)
endpoint.  The fixed target is only ever scraped from the old shard; the
migrated target starts on the old shard and moves to the new shard.

Batch merge (this iteration)
----------------------------
While the old shard still owns both targets, a round used to send two HTTP
requests to the same sample endpoint (``/old/metrics?target=fixed`` and
``/old/metrics?target=migrated``).  They are now merged into **one** HTTP
request to ``/old/batch?targets=fixed,migrated``:

* the single batch dispatch is charged to the fixed target's reserved slot
  (one slot per round); the migrated sample rides inside the same response at
  no extra HTTP / quota cost;
* the shared pool ``cap - 1`` is therefore entirely available to the new
  shard's one migrated-target fetch, so cap=2 already yields
  ``old batch (1) + new migrated (1)`` instead of ``old fixed + old migrated``;
* at cap=1 the shared pool is zero: only the reserved batch goes out (still
  carrying both items), the new shard sends nothing.  The reserved slot stays
  designated for the fixed target -- the merge never turns it into a second
  slot or a new-shard dispatch;
* one HTTP request always counts as exactly one actual dispatch, even when the
  whole batch fails/times out.  The batch's two items are adjudicated
  independently: a failed/invalid/missing migrated item does not prevent the
  fixed item from being admitted (and vice versa).

Rules preserved from the runbook
---------------------------------
* Failed / timed-out requests consume their slot; nothing is refunded.  The
  reserved slot is not handed to anyone else when the old shard may no longer
  send, so after ``old_last_round`` the fixed target goes missing.
* A target's first valid (HTTP 200 + parseable sample) response in a round is
  the only one admitted; later valid items are dropped.
* The first admitted new-shard sample for the migrating target performs the
  cutover: planning stops putting ``migrated`` into old batches and any old
  batch/item still in flight is discarded for the migrating target when it
  arrives -- but the same late old batch can still admit its fixed item.
* A round may be opened while earlier rounds still have requests in flight.

Settlement may happen item-by-item as a streaming batch arrives; this
implementation settles all items of a batch when its single HTTP response
completes (the spec explicitly allows waiting for the whole reply).
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Optional

import requests

FIXED_TARGET = "fixed"
MIGRATED_TARGET = "migrated"
OLD = "old"
NEW = "new"

VALID_MODES = {"fast", "slow", "fail"}
VALID_BATCH_ITEM_MODES = {"fast", "slow", "fail"}


class ConfigError(ValueError):
    pass


def _validate_config(old_last_round: int, cap: int, timeout_s: float,
                     old_mode: str, old_slow_ms: float,
                     new_mode: str, new_slow_ms: float,
                     batch_migrated_mode: str = "fast",
                     batch_migrated_slow_ms: float = 0.0) -> dict:
    if isinstance(old_last_round, bool) or not isinstance(old_last_round, int) or old_last_round < 0:
        raise ConfigError("旧分片最后可发请求的轮次必须是 >= 0 的整数")
    if isinstance(cap, bool) or not isinstance(cap, int) or cap < 1:
        raise ConfigError("每轮请求上限必须是 >= 1 的整数")
    if not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
        raise ConfigError("超时必须是 > 0 的秒数")
    for name, mode in (("old", old_mode), ("new", new_mode)):
        if mode not in VALID_MODES:
            raise ConfigError(f"{name} shard 模拟模式必须是 {sorted(VALID_MODES)}")
    for name, ms in (("old", old_slow_ms), ("new", new_slow_ms)):
        if not isinstance(ms, (int, float)) or ms < 0:
            raise ConfigError(f"{name} shard 慢回包毫秒数必须 >= 0")
    if batch_migrated_mode not in VALID_BATCH_ITEM_MODES:
        raise ConfigError(
            f"批内迁移目标模拟模式必须是 {sorted(VALID_BATCH_ITEM_MODES)}")
    if (isinstance(batch_migrated_slow_ms, bool)
            or not isinstance(batch_migrated_slow_ms, (int, float))
            or batch_migrated_slow_ms < 0):
        raise ConfigError("批内迁移目标慢回包毫秒数必须 >= 0")
    return {
        "old_last_round": old_last_round,
        "cap": cap,
        "timeout_s": float(timeout_s),
        "old_mode": old_mode,
        "old_slow_ms": float(old_slow_ms),
        "new_mode": new_mode,
        "new_slow_ms": float(new_slow_ms),
        "batch_migrated_mode": batch_migrated_mode,
        "batch_migrated_slow_ms": float(batch_migrated_slow_ms),
    }


@dataclass
class Attempt:
    """One target-level adjudication record (an *item* of a dispatch).

    A standalone ``/metrics`` request has exactly one attempt; a merged
    ``/batch`` request has one attempt per carried target and all of them share
    the same ``dispatch_id``.
    """
    round_no: int
    target: str
    shard: str
    generation: int
    epoch: int
    started_at: float
    finished_at: Optional[float] = None
    status: str = "in_flight"   # in_flight | admitted | dropped | failed | timeout | invalid
    reason: str = ""
    http_status: Optional[int] = None
    seq: Optional[str] = None
    duration_ms: Optional[float] = None
    dispatch_id: Optional[int] = None
    batched: bool = False
    admitted_elapsed_ms: Optional[float] = None

    def public(self) -> dict:
        return {
            "round": self.round_no,
            "target": self.target,
            "shard": self.shard,
            "generation": self.generation,
            "status": self.status,
            "reason": self.reason,
            "http_status": self.http_status,
            "seq": self.seq,
            "duration_ms": self.duration_ms,
            "dispatch_id": self.dispatch_id,
            "batched": self.batched,
            "admitted_elapsed_ms": self.admitted_elapsed_ms,
        }


@dataclass
class Dispatch:
    """One real HTTP request sent by the drill (the unit of 实发计数)."""
    id: int
    round_no: int
    shard: str
    kind: str                  # "batch" | "metrics"
    path: str
    targets: list
    generation: int
    epoch: int
    started_at: float
    finished_at: Optional[float] = None
    status: str = "in_flight"  # in_flight | ok | failed | timeout | invalid
    reason: str = ""
    http_status: Optional[int] = None
    duration_ms: Optional[float] = None

    def public(self, item_summaries: Optional[list] = None) -> dict:
        return {
            "id": self.id,
            "round": self.round_no,
            "shard": self.shard,
            "kind": self.kind,
            "path": self.path,
            "targets": list(self.targets),
            "status": self.status,
            "reason": self.reason,
            "http_status": self.http_status,
            "duration_ms": self.duration_ms,
            "items": item_summaries or [],
        }


@dataclass
class TargetRound:
    sample: Optional[dict] = None
    attempts: list = field(default_factory=list)

    @property
    def missing(self) -> bool:
        return self.sample is None


@dataclass
class Round:
    number: int
    cap: int
    opened_at: float
    shared_cap: int
    targets: dict = field(default_factory=lambda: {
        FIXED_TARGET: TargetRound(),
        MIGRATED_TARGET: TargetRound(),
    })
    dispatches: list = field(default_factory=list)
    finished_at: Optional[float] = None
    in_flight: int = 0          # number of HTTP dispatches still outstanding
    dispatched: int = 0         # number of HTTP requests actually planned/sent
    fixed_dispatched: int = 0   # dispatches charged to the reserved slot
    shared_dispatched: int = 0  # dispatches charged to the shared pool
    unused_slots: int = 0
    takeover: bool = False

    def duration_ms(self) -> float:
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return round((end - self.opened_at) * 1000, 1)


@dataclass
class _Job:
    dispatch: Dispatch
    url: str
    items: list  # list[(target, Attempt)]


class MigrationDrill:
    def __init__(self, old_url: str, new_url: str):
        self.old_url = old_url
        self.new_url = new_url
        self._lock = threading.Lock()
        self.config: dict = _validate_config(0, 2, 3.0, "fast", 0.0,
                                            "fast", 0.0)
        self.routes = {
            (OLD, FIXED_TARGET): old_url,
            (OLD, MIGRATED_TARGET): old_url,
            (NEW, MIGRATED_TARGET): new_url,
        }
        self._dispatch_seq = 0
        self._reset_locked()

    # -- state -----------------------------------------------------------
    def _reset_locked(self) -> None:
        self.rounds: list = []
        self.takeover_round: Optional[int] = None
        self.takeover_events: list = []
        self.generation = 1
        # Invalidate every request dispatched by an earlier configuration; a
        # reply that lands after the reset must not touch the new rounds.
        self.epoch = getattr(self, "epoch", 0) + 1

    def configure(self, **kwargs) -> dict:
        cfg = _validate_config(
            kwargs.get("old_last_round", 0),
            kwargs.get("cap", 2),
            kwargs.get("timeout_s", 3.0),
            kwargs.get("old_mode", "fast"),
            kwargs.get("old_slow_ms", 0.0),
            kwargs.get("new_mode", "fast"),
            kwargs.get("new_slow_ms", 0.0),
            kwargs.get("batch_migrated_mode", "fast"),
            kwargs.get("batch_migrated_slow_ms", 0.0),
        )
        with self._lock:
            self.config = cfg
            self._reset_locked()
            return self._snapshot_locked()

    def state(self) -> dict:
        with self._lock:
            return self._snapshot_locked()

    # -- rounds ----------------------------------------------------------
    def open_round(self) -> dict:
        """Open the next round and dispatch its requests asynchronously."""
        with self._lock:
            number = len(self.rounds) + 1
            cap = self.config["cap"]
            rnd = Round(number=number, cap=cap, opened_at=time.monotonic(),
                        shared_cap=max(0, cap - 1))
            self.rounds.append(rnd)
            jobs = self._plan_locked(rnd)
            rnd.unused_slots = max(0, cap - rnd.dispatched)
            snapshot = self._snapshot_locked()

        # Network I/O happens outside the lock; quota is already reserved for
        # every planned dispatch.  One thread per HTTP dispatch keeps rounds
        # independent, so a later round may open while earlier rounds still
        # have requests in flight.
        for job in jobs:
            threading.Thread(target=self._run_dispatch,
                             args=(job,), daemon=True).start()
        return snapshot

    def _plan_locked(self, rnd: Round) -> list:
        """Reserve quota for this round and return its dispatch jobs."""
        jobs: list[_Job] = []
        cfg = self.config
        old_alive = rnd.number <= cfg["old_last_round"]

        # Reserved slot (exactly one per round, always on the old shard because
        # the fixed target never migrates).  While the old shard still owns the
        # migrating target (no cutover yet), the reserved request is the
        # MERGED BATCH carrying both fixed and migrated: the old shard's two
        # per-target fetches become one HTTP call.  After cutover the old batch
        # carries only fixed.  Either way this single request consumes the
        # fixed reserved slot -- the piggy-backed migrated item costs no slot.
        if old_alive:
            batch_targets = [FIXED_TARGET]
            if self.takeover_round is None:
                batch_targets.append(MIGRATED_TARGET)
            dispatch = self._new_dispatch_locked(
                rnd, OLD, "batch", f"/{OLD}/batch", batch_targets)
            item_pairs = []
            for target in batch_targets:
                attempt = self._new_attempt_locked(rnd, target, OLD, dispatch)
                item_pairs.append((target, attempt))
            rnd.fixed_dispatched += 1
            rnd.dispatched += 1
            rnd.in_flight += 1
            jobs.append(_Job(dispatch=dispatch,
                             url=self._batch_url(OLD, batch_targets, cfg),
                             items=item_pairs))

        # Shared pool (cap - 1).  The old migrated fetch used to claim one of
        # these slots; it is now inside the reserved batch, so the whole shared
        # pool goes to the new shard's migrating-target fetch.  Each shard /
        # target sends at most one request per round (only the first valid
        # sample is kept), so a pool larger than one leaves empty slots.
        if rnd.shared_cap >= 1:
            dispatch = self._new_dispatch_locked(
                rnd, NEW, "metrics", f"/{NEW}/metrics", [MIGRATED_TARGET])
            attempt = self._new_attempt_locked(
                rnd, MIGRATED_TARGET, NEW, dispatch)
            rnd.shared_dispatched += 1
            rnd.dispatched += 1
            rnd.in_flight += 1
            jobs.append(_Job(dispatch=dispatch,
                             url=self._single_url(NEW, MIGRATED_TARGET, cfg),
                             items=[(MIGRATED_TARGET, attempt)]))

        return jobs

    def _new_dispatch_locked(self, rnd: Round, shard: str, kind: str,
                             path: str, targets: list) -> Dispatch:
        self._dispatch_seq += 1
        dispatch = Dispatch(
            id=self._dispatch_seq, round_no=rnd.number, shard=shard,
            kind=kind, path=path, targets=list(targets),
            generation=self.generation, epoch=self.epoch,
            started_at=time.monotonic())
        rnd.dispatches.append(dispatch)
        return dispatch

    def _new_attempt_locked(self, rnd: Round, target: str, shard: str,
                           dispatch: Dispatch) -> Attempt:
        attempt = Attempt(round_no=rnd.number, target=target, shard=shard,
                          generation=self.generation, epoch=self.epoch,
                          started_at=dispatch.started_at,
                          dispatch_id=dispatch.id,
                          batched=dispatch.kind == "batch")
        rnd.targets[target].attempts.append(attempt)
        return attempt

    def route(self, shard: str, target: str) -> str:
        return self.routes[(shard, target)]

    def _metrics_base(self, shard: str) -> str:
        return self.old_url if shard == OLD else self.new_url

    def _batch_endpoint(self, shard: str) -> str:
        metrics = self._metrics_base(shard)
        if metrics.endswith("/metrics"):
            return metrics[: -len("/metrics")] + "/batch"
        return metrics.rstrip("/") + "/batch"

    @staticmethod
    def _sim_params(shard: str, cfg: dict) -> list[str]:
        """Batch-level / single-request simulation params for a shard."""
        mode = cfg[f"{shard}_mode"]
        slow_ms = cfg[f"{shard}_slow_ms"]
        params: list[str] = []
        if mode == "slow" and slow_ms:
            params.append(f"latency_ms={int(slow_ms)}")
        elif mode == "fail":
            params.append("fail=1")
            if slow_ms:
                params.append(f"latency_ms={int(slow_ms)}")
        return params

    def _single_url(self, shard: str, target: str, cfg: dict) -> str:
        base = self.route(shard, target)
        params = [f"target={target}"] + self._sim_params(shard, cfg)
        return base + "?" + "&".join(params)

    def _batch_url(self, shard: str, targets: list, cfg: dict) -> str:
        params = [f"targets={','.join(targets)}"]
        # old_mode / old_slow_ms simulate the WHOLE merged batch request.
        params += self._sim_params(shard, cfg)
        # The in-batch migrated item has its own independent slow/fail switch
        # (the page's "批内迁移目标" controls); fixed is never delayed here.
        if shard == OLD and MIGRATED_TARGET in targets:
            mode = cfg["batch_migrated_mode"]
            slow_ms = cfg["batch_migrated_slow_ms"]
            if mode == "slow" and slow_ms:
                params.append(f"migrated_latency_ms={int(slow_ms)}")
            elif mode == "fail":
                params.append("migrated_fail=1")
                if slow_ms:
                    params.append(f"migrated_latency_ms={int(slow_ms)}")
        return self._batch_endpoint(shard) + "?" + "&".join(params)

    # -- dispatch lifecycle ----------------------------------------------
    def _run_dispatch(self, job: _Job) -> None:
        dispatch = job.dispatch
        timeout = self.config["timeout_s"]
        parsed_items: dict = {}
        request_error: Optional[str] = None
        request_timeout = False
        envelope_broken = False

        try:
            resp = requests.get(job.url, timeout=timeout)
            dispatch.http_status = resp.status_code
            if resp.status_code != 200:
                # Whole-request failure (e.g. batch-level fail=1 -> 503, or a
                # proxy error).  Every carried item is settled as a failure.
                request_error = f"HTTP {resp.status_code}"
            elif dispatch.kind == "batch":
                parsed_items, envelope_ok, envelope_reason = \
                    self._parse_batch_response(resp)
                if not envelope_ok:
                    envelope_broken = True
                    request_error = envelope_reason
            else:
                target = dispatch.targets[0]
                parsed = parse_sample(resp.text, dispatch.shard, target)
                if parsed is None:
                    envelope_broken = True
                    request_error = "响应不是可解析的有效样本"
                else:
                    parsed_items[target] = {
                        "parsed": parsed, "kind": None, "reason": "",
                        "http_status": 200,
                    }
        except requests.Timeout:
            request_timeout = True
            request_error = f"超时 {timeout}s"
        except requests.RequestException as exc:
            request_error = f"请求失败: {exc.__class__.__name__}"

        with self._lock:
            now = time.monotonic()
            dispatch.finished_at = now
            dispatch.duration_ms = round((now - dispatch.started_at) * 1000, 1)

            if request_timeout:
                dispatch.status = "timeout"
                dispatch.reason = request_error or "超时"
            elif request_error is not None and envelope_broken \
                    and dispatch.http_status == 200:
                # HTTP 200 but the body is not a usable sample/envelope.
                dispatch.status = "invalid"
                dispatch.reason = request_error
            elif request_error is not None:
                dispatch.status = "failed"
                dispatch.reason = request_error
            else:
                dispatch.status = "ok"
                dispatch.reason = ""

            # A configuration reset while this request was in flight drops the
            # reply; its round objects no longer exist.
            if dispatch.epoch != self.epoch or dispatch.round_no > len(self.rounds):
                return
            rnd = self.rounds[dispatch.round_no - 1]

            for target, attempt in job.items:
                item = parsed_items.get(target)
                if item is not None:
                    self._settle_item_locked(
                        rnd, attempt, dispatch,
                        parsed=item.get("parsed"),
                        failure_kind=item.get("kind"),
                        reason=item.get("reason", ""),
                        http_status=item.get("http_status"),
                        dispatch_failed_reason=dispatch.reason,
                        dispatch_status=dispatch.status)
                else:
                    # No per-item payload: the whole dispatch failed/timed out
                    # or the envelope could not be read.  Every carried item is
                    # adjudicated as failed/timeout/invalid on its own record.
                    kind = ("timeout" if dispatch.status == "timeout"
                            else "invalid" if dispatch.status == "invalid"
                            else "failed")
                    self._settle_item_locked(
                        rnd, attempt, dispatch, parsed=None,
                        failure_kind=kind,
                        reason=dispatch.reason or "整批请求未返回样本",
                        http_status=dispatch.http_status,
                        dispatch_failed_reason=dispatch.reason,
                        dispatch_status=dispatch.status)

            rnd.in_flight -= 1
            if rnd.in_flight == 0:
                rnd.finished_at = now

    @staticmethod
    def _parse_batch_response(resp) -> tuple[dict, bool, str]:
        """Parse the JSON batch envelope.

        Returns ``(items_by_target, envelope_ok, envelope_reason)`` where each
        item is ``{"parsed": dict|None, "kind": None|"invalid"|"failed",
        "reason": str, "http_status": int|None}``.
        """
        try:
            data = resp.json()
        except ValueError:
            return {}, False, "批次响应不是合法 JSON"
        if not isinstance(data, dict) or not isinstance(data.get("results"), list):
            return {}, False, "批次响应缺少 results 列表"
        shard = data.get("shard") or ""
        items: dict = {}
        for res in data["results"]:
            if not isinstance(res, dict):
                continue
            target = str(res.get("target", ""))
            if not target:
                continue
            if res.get("ok") and isinstance(res.get("text"), str):
                # Re-validate the exposition with the same strict label checks
                # as standalone scrapes, so a bogus batch body is not admitted.
                parsed = parse_sample(res["text"], shard or resp.headers.get(
                    "X-Sample-Shard", ""), target)
                if parsed is None:
                    items[target] = {
                        "parsed": None, "kind": "invalid",
                        "reason": "批内样本不是可解析的有效样本",
                        "http_status": res.get("http_status", 200),
                    }
                else:
                    items[target] = {
                        "parsed": parsed, "kind": None, "reason": "",
                        "http_status": 200,
                    }
            else:
                items[target] = {
                    "parsed": None, "kind": "failed",
                    "reason": str(res.get("reason")
                                  or f"批内目标 {target} 失败 "
                                     f"HTTP {res.get('http_status')}"),
                    "http_status": res.get("http_status"),
                }
        return items, True, ""

    def _settle_item_locked(self, rnd: Round, attempt: Attempt,
                            dispatch: Dispatch, *, parsed: Optional[dict],
                            failure_kind: Optional[str], reason: str,
                            http_status: Optional[int],
                            dispatch_failed_reason: str,
                            dispatch_status: str) -> None:
        attempt.finished_at = dispatch.finished_at
        attempt.duration_ms = dispatch.duration_ms
        attempt.http_status = http_status
        if reason:
            attempt.reason = reason
        elif dispatch_failed_reason:
            attempt.reason = dispatch_failed_reason

        target_round = rnd.targets[attempt.target]

        if parsed is None:
            if failure_kind == "timeout" or dispatch_status == "timeout":
                attempt.status = "timeout"
            elif failure_kind == "invalid":
                attempt.status = "invalid"
            else:
                attempt.status = "failed"
            return

        # Stale response: the cutover already retired the old shard for the
        # migrating target, so this batch item must not be admitted.  This is
        # checked before duplicate handling: a late old batch is still allowed
        # to settle its FIXED item (different target) through the same method.
        if (attempt.target == MIGRATED_TARGET and attempt.shard == OLD
                and self.takeover_round is not None):
            attempt.status = "dropped"
            attempt.reason = ("接管后迟到的旧批次：迁移目标旧样本丢弃；"
                              "同批固定目标仍独立入账")
            attempt.seq = parsed.get("seq")
            return

        if target_round.sample is not None:
            attempt.status = "dropped"
            attempt.reason = "该目标本轮已有首份有效样本，重复样本丢弃"
            attempt.seq = parsed.get("seq")
            return

        # Admission.  The first admitted new-shard sample for the migrating
        # target performs the cutover.
        if (attempt.target == MIGRATED_TARGET and attempt.shard == NEW
                and self.takeover_round is None):
            self.takeover_round = attempt.round_no
            self.generation += 1
            rnd.takeover = True
            self.takeover_events.append({
                "round": attempt.round_no,
                "shard": NEW,
                "seq": parsed.get("seq"),
                "cut_over_at": round(attempt.finished_at or time.monotonic(), 3),
            })

        elapsed = round((dispatch.finished_at - rnd.opened_at) * 1000, 1) \
            if dispatch.finished_at is not None else None
        attempt.status = "admitted"
        attempt.seq = parsed.get("seq")
        attempt.admitted_elapsed_ms = elapsed
        target_round.sample = {
            "target": attempt.target,
            "shard": attempt.shard,
            "seq": parsed.get("seq"),
            "value": parsed.get("value"),
            "served_at": parsed.get("served_at"),
            "source": f"{attempt.shard}#{parsed.get('seq')}",
            "round": rnd.number,
            "dispatch_id": dispatch.id,
            "batched": dispatch.kind == "batch",
            "admitted_elapsed_ms": elapsed,
        }

    # -- snapshot --------------------------------------------------------
    def _snapshot_locked(self) -> dict:
        cfg = self.config
        rounds = []
        totals = {"dispatched": 0, "missing": 0, "admitted": 0,
                  "failed": 0, "dropped": 0, "inflight": 0,
                  "batch_dispatched": 0}
        for rnd in self.rounds:
            targets = {}
            for name, tr in rnd.targets.items():
                attempts = [a.public() for a in tr.attempts]
                admitted = [a for a in attempts if a["status"] == "admitted"]
                failed = [a for a in attempts
                          if a["status"] in ("failed", "timeout", "invalid")]
                dropped = [a for a in attempts if a["status"] == "dropped"]
                inflight = [a for a in attempts if a["status"] == "in_flight"]
                targets[name] = {
                    "sample": tr.sample,
                    "source": tr.sample["source"] if tr.sample else None,
                    "missing": tr.missing,
                    "attempts": attempts,
                    "admitted": len(admitted),
                    "failed": len(failed),
                    "dropped": len(dropped),
                    "inflight": len(inflight),
                }
                totals["failed"] += len(failed)
                totals["dropped"] += len(dropped)
                totals["admitted"] += len(admitted)
                totals["inflight"] += len(inflight)
                if tr.missing:
                    totals["missing"] += 1

            # Actual HTTP dispatch counts by shard (a merged batch is ONE).
            by_shard = {OLD: 0, NEW: 0}
            for d in rnd.dispatches:
                by_shard[d.shard] += 1
                if d.kind == "batch":
                    totals["batch_dispatched"] += 1

            dispatch_public = []
            for d in rnd.dispatches:
                item_summaries = []
                for target in d.targets:
                    for a in rnd.targets[target].attempts:
                        if a.dispatch_id == d.id:
                            item_summaries.append({
                                "target": target,
                                "status": a.status,
                                "reason": a.reason,
                                "http_status": a.http_status,
                                "seq": a.seq,
                                "admitted_elapsed_ms": a.admitted_elapsed_ms,
                                "duration_ms": a.duration_ms,
                            })
                            break
                dispatch_public.append(d.public(item_summaries))

            totals["dispatched"] += rnd.dispatched
            rounds.append({
                "round": rnd.number,
                "cap": rnd.cap,
                "shared_cap": rnd.shared_cap,
                "dispatched": rnd.dispatched,
                "unused_slots": rnd.unused_slots,
                "by_shard": by_shard,
                "batch_count": sum(1 for d in rnd.dispatches
                                   if d.kind == "batch"),
                "shared_dispatched": rnd.shared_dispatched,
                "fixed_dispatched": rnd.fixed_dispatched,
                "fixed_slot_used": rnd.fixed_dispatched > 0,
                "takeover": rnd.takeover,
                "in_flight": rnd.in_flight,
                "duration_ms": rnd.duration_ms(),
                "dispatches": dispatch_public,
                "old_sent_for_migrated": any(
                    a.shard == OLD and a.target == MIGRATED_TARGET
                    for a in rnd.targets[MIGRATED_TARGET].attempts),
                "targets": targets,
            })

        old_send_rounds = [
            r["round"] for r in rounds
            if r["by_shard"][OLD] > 0
        ]
        old_last_sent = max(old_send_rounds) if old_send_rounds else None
        missing_by_target = {FIXED_TARGET: [], MIGRATED_TARGET: []}
        for r in rounds:
            for name in missing_by_target:
                if r["targets"][name]["missing"]:
                    missing_by_target[name].append(r["round"])

        partial_failures = []
        for r in rounds:
            for d in r["dispatches"]:
                if d["kind"] != "batch":
                    continue
                for item in d["items"]:
                    if item["status"] in ("failed", "timeout", "invalid"):
                        partial_failures.append({
                            "round": r["round"],
                            "target": item["target"],
                            "status": item["status"],
                            "reason": item["reason"],
                        })

        warnings = []
        if rounds:
            if cfg["old_last_round"] == 0:
                warnings.append(
                    "旧分片最后可发轮次为 0：所有轮次都不再发旧请求，"
                    f"固定目标从第 1 轮起缺样。")
            else:
                warnings.append(
                    f"旧分片按配置最多在第 {cfg['old_last_round']} 轮发请求；"
                    f"固定目标只挂在旧分片上，自第 {cfg['old_last_round'] + 1} 轮起"
                    "会缺样。旧分片要真正停止，需先处置固定目标。")
            if cfg["cap"] == 1:
                warnings.append(
                    "上限为 1：只有固定目标的 1 个保留名额，旧分片把固定与迁移"
                    "两次抓取合并进同一个批次 HTTP 请求（实发仍计 1 次）；"
                    "共享名额为 0，新分片不发请求，保留名额仍只对应固定目标。")
            else:
                warnings.append(
                    f"上限 {cfg['cap']}：固定保留 1 个名额由旧分片批次请求占用"
                    "（接管前批次内同时携带固定与迁移两份样本，只算 1 次实发）；"
                    f"省出的 {cfg['cap'] - 1} 个共享名额给新分片抓迁移目标，"
                    "每轮每分片每目标最多 1 次，多出的名额空着。")
            if not self.takeover_round and rounds:
                warnings.append("尚未接管：迁移目标仍由旧批次入账，新分片还没有首份有效样本。")
            if self.takeover_round is not None:
                after = [r for r in rounds if r["round"] >= self.takeover_round]
                late = sum(
                    1 for r in after
                    for a in r["targets"][MIGRATED_TARGET]["attempts"]
                    if a["shard"] == OLD and a["status"] == "dropped"
                    and "接管后迟到" in (a.get("reason") or ""))
                if late:
                    warnings.append(
                        f"接管后收到并丢弃了 {late} 份旧批次中的迁移目标迟到样本"
                        "（均未入账）；同一批的固定目标样本仍可正常入账。")
            for pf in partial_failures:
                label = TARGET_LABELS.get(pf["target"], pf["target"])
                warnings.append(
                    f"第 {pf['round']} 轮旧批次内「{label}」{STATUS_LABELS.get(pf['status'], pf['status'])}"
                    f"（{pf['reason']}）；批内另一份样本独立判定，不受牵连。")

        return {
            "config": dict(cfg),
            "next_round": len(self.rounds) + 1,
            "takeover_round": self.takeover_round,
            "generation": self.generation,
            "takeover_events": list(self.takeover_events),
            "rounds": rounds,
            "totals": totals,
            "diagnostics": {
                "old_last_send_round": old_last_sent,
                "missing_rounds": {
                    k: v for k, v in missing_by_target.items() if v
                },
                "batch_partial_failures": partial_failures,
                "warnings": warnings,
            },
        }


TARGET_LABELS = {FIXED_TARGET: "固定目标", MIGRATED_TARGET: "迁移目标"}
STATUS_LABELS = {
    "in_flight": "在途", "admitted": "入账", "dropped": "丢弃",
    "failed": "失败", "timeout": "超时", "invalid": "无效",
}


def parse_sample(text: str, shard: str, target: str) -> Optional[dict]:
    """Parse a Prometheus exposition and verify shard + target labels.

    Returns the sample dict only if the body is a valid exposition containing
    ``demo_seq`` whose ``shard``/``target`` labels match the request, so a
    wrong or fabricated body cannot be admitted.
    """
    seq = None
    value = None
    served_at = None
    seen_seq = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        try:
            metric, rest = line.split(None, 1)
            val = float(rest.split()[0])
        except (ValueError, IndexError):
            return None
        if "{" not in metric or not metric.endswith("}"):
            return None
        name, labels_text = metric.split("{", 1)
        labels = {}
        for pair in labels_text[:-1].split(","):
            if not pair:
                continue
            k, _, v = pair.partition("=")
            labels[k.strip()] = v.strip().strip('"')
        if labels.get("shard") != shard or labels.get("target") != target:
            return None
        if name == "demo_seq":
            seen_seq = True
            seq = labels.get("seq")
            value = val
        elif name == "demo_served_at":
            served_at = val
    if not seen_seq or seq is None:
        return None
    return {"seq": seq, "value": value, "served_at": served_at}

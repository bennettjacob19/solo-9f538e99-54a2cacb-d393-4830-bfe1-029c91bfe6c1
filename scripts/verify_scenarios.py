#!/usr/bin/env python3
"""Live verification of the merged-batch migration drill over real HTTP.

Drives the SAME JSON API the web page uses (``POST /api/config``,
``POST /api/round``, ``GET /api/state``) against a running drill process and
the real sample target, and checks the three trials requested for the page:

  1. cap=2 merge: one /old/batch (fixed+migrated, reserved slot) + one
     /new/metrics (shared slot) -> 2 actual dispatches;
  2. partial in-batch failure: the batch's migrated item fails while the
     fixed item is admitted independently;
  3. takeover while the old batch is still in flight: the late batch still
     credits fixed, its migrated old sample is dropped.

Plus the cap=1 boundary rule.

Start the stack first (see README / docs), e.g. locally without Docker:

  TARGET_PORT=8001 PYTHONPATH=/tmp/pylibs \
    python3 -m gunicorn --bind 127.0.0.1:8001 --workers 1 --threads 8 \
    app.target_app:app &
  TARGET_HOST=127.0.0.1 TARGET_PORT=8001 PYTHONPATH=/tmp/pylibs \
    python3 -m gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 8 \
    app.main:app &

Then:  python3 scripts/verify_scenarios.py
"""
from __future__ import annotations

import argparse
import sys
import time

import requests

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"


class Checker:
    def __init__(self):
        self.results = []

    def check(self, name: str, condition: bool, detail: str = ""):
        self.results.append((name, bool(condition), detail))
        print(f"  [{PASS if condition else FAIL}] {name}"
              + (f" -- {detail}" if detail else ""))
        if not condition:
            raise AssertionError(f"check failed: {name} {detail}")


def wait_idle(drill: str, rounds: int, timeout: float = 12.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = requests.get(f"{drill}/api/state", timeout=5).json()
        if len(st["rounds"]) >= rounds and all(
                r["in_flight"] == 0 for r in st["rounds"][:rounds]):
            return st
        time.sleep(0.05)
    raise RuntimeError("rounds did not settle")


def wait_predicate(drill: str, pred, timeout: float = 3.0) -> dict:
    deadline = time.time() + timeout
    st = {}
    while time.time() < deadline:
        st = requests.get(f"{drill}/api/state", timeout=5).json()
        if pred(st):
            return st
        time.sleep(0.03)
    return st


def configure(drill: str, **cfg) -> dict:
    defaults = dict(old_last_round=5, cap=2, timeout_s=5.0,
                    old_mode="fast", old_slow_ms=0,
                    new_mode="fast", new_slow_ms=0,
                    batch_migrated_mode="fast",
                    batch_migrated_slow_ms=0)
    defaults.update(cfg)
    r = requests.post(f"{drill}/api/config", json=defaults, timeout=10)
    r.raise_for_status()
    if "error" in r.json():
        raise RuntimeError(r.json()["error"])
    return r.json()


def open_round(drill: str) -> dict:
    r = requests.post(f"{drill}/api/round", timeout=10)
    r.raise_for_status()
    return r.json()


def target_hits(target: str) -> dict:
    return requests.get(f"{target}/targets/state", timeout=5).json().get(
        "endpoint_hits", {})


def print_round(st: dict, idx: int = 0):
    r = st["rounds"][idx]
    print(f"  第{r['round']}轮 上限{r['cap']} 实发{r['dispatched']} "
          f"(旧{r['by_shard']['old']}/新{r['by_shard']['new']}, "
          f"批次{r['batch_count']}, 空额{r['unused_slots']}) "
          f"用时{r['duration_ms']}ms 接管={r['takeover']} 在途={r['in_flight']}")
    for d in r["dispatches"]:
        items = " | ".join(
            f"{i['target']}={i['status']}"
            + (f"#{i['seq']}" if i.get("seq") else "")
            + (f" +{i['admitted_elapsed_ms']}ms"
               if i.get("admitted_elapsed_ms") is not None else "")
            for i in d["items"])
        print(f"    请求#{d['id']} {d['shard']} {d['path']} "
              f"targets=[{','.join(d['targets'])}] -> {d['status']} "
              f"HTTP {d['http_status']} {d['duration_ms']}ms :: {items}")
    for name, t in r["targets"].items():
        print(f"    目标 {name}: sample={t['source']} missing={t['missing']} "
              f"admitted={t['admitted']} failed={t['failed']} "
              f"dropped={t['dropped']}")
    if st.get("takeover_events"):
        for e in st["takeover_events"]:
            print(f"  接管事件: 第{e['round']}轮 new#{e['seq']}")
    for w in st["diagnostics"]["warnings"]:
        print(f"  提示: {w}")


def scenario_cap1(c: Checker, drill: str, target: str):
    print(f"\n{INFO} 场景 D：上限=1 边界（保留批次只对应固定名额，无新请求）")
    configure(drill, cap=1, old_last_round=5)
    h0 = target_hits(target)
    open_round(drill)
    st = wait_idle(drill, 1)
    print_round(st)
    r = st["rounds"][0]
    c.check("cap=1 实发=1", r["dispatched"] == 1, f"got {r['dispatched']}")
    c.check("cap=1 旧1/新0", r["by_shard"] == {"old": 1, "new": 0},
            str(r["by_shard"]))
    c.check("cap=1 唯一请求是合并批次且含两目标",
            r["dispatches"][0]["kind"] == "batch"
            and r["dispatches"][0]["targets"] == ["fixed", "migrated"])
    c.check("cap=1 固定入账 old#",
            r["targets"]["fixed"]["source"].startswith("old#"),
            r["targets"]["fixed"]["source"])
    c.check("cap=1 迁移随批次入账 old#",
            r["targets"]["migrated"]["source"].startswith("old#"),
            r["targets"]["migrated"]["source"])
    c.check("cap=1 未接管", st["takeover_round"] is None)
    h1 = target_hits(target)
    c.check("样例端 old/batch 仅 +1 次命中",
            h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1,
            f"{h0.get('old/batch',0)} -> {h1.get('old/batch',0)}")
    c.check("样例端 new/metrics 0 次命中",
            h1.get("new/metrics", 0) - h0.get("new/metrics", 0) == 0)


def scenario_cap2_merge(c: Checker, drill: str, target: str):
    print(f"\n{INFO} 场景 A：上限=2，旧两抓合并为一批，共享名额给新分片")
    # Slight per-item batch delay makes the fast new sample win deterministically
    # while still showing the merged accounting (default page controls are all
    # fast; the all-fast race is covered by pytest).
    configure(drill, cap=2, old_last_round=5,
              batch_migrated_mode="slow", batch_migrated_slow_ms=150)
    h0 = target_hits(target)
    open_round(drill)
    st = wait_idle(drill, 1)
    print_round(st)
    r = st["rounds"][0]
    old_d = [d for d in r["dispatches"] if d["shard"] == "old"][0]
    new_d = [d for d in r["dispatches"] if d["shard"] == "new"][0]
    c.check("cap=2 每轮实发=2", r["dispatched"] == 2, str(r["dispatched"]))
    c.check("cap=2 旧批次1 + 新1", r["by_shard"] == {"old": 1, "new": 1},
            str(r["by_shard"]))
    c.check("旧请求是 /old/batch 且携带 fixed+migrated",
            old_d["path"] == "/old/batch"
            and old_d["targets"] == ["fixed", "migrated"]
            and old_d["status"] == "ok")
    c.check("新请求是 /new/metrics 抓 migrated",
            new_d["path"] == "/new/metrics" and new_d["targets"] == ["migrated"])
    c.check("固定由批次入账 old#",
            r["targets"]["fixed"]["source"].startswith("old#"),
            r["targets"]["fixed"]["source"])
    c.check("迁移由新分片入账 new# 并接管",
            r["targets"]["migrated"]["source"].startswith("new#")
            and st["takeover_round"] == 1,
            f"{r['targets']['migrated']['source']} takeover={st['takeover_round']}")
    batch_mig = [a for a in r["targets"]["migrated"]["attempts"]
                 if a["dispatch_id"] == old_d["id"]][0]
    c.check("批次内迁移旧样本接管后丢弃",
            batch_mig["status"] == "dropped" and "接管后迟到" in batch_mig["reason"])
    h1 = target_hits(target)
    c.check("服务端证明：old/batch +1",
            h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1)
    c.check("服务端证明：old/metrics +0（不再发两次）",
            h1.get("old/metrics", 0) - h0.get("old/metrics", 0) == 0)
    c.check("服务端证明：new/metrics +1",
            h1.get("new/metrics", 0) - h0.get("new/metrics", 0) == 1)


def scenario_partial_failure(c: Checker, drill: str, target: str):
    print(f"\n{INFO} 场景 B：批内迁移目标单独失败，固定目标另一份仍入账")
    configure(drill, cap=2, old_last_round=5,
              batch_migrated_mode="fail", batch_migrated_slow_ms=0)
    h0 = target_hits(target)
    open_round(drill)
    st = wait_idle(drill, 1)
    print_round(st)
    r = st["rounds"][0]
    old_d = [d for d in r["dispatches"] if d["shard"] == "old"][0]
    items = {i["target"]: i for i in old_d["items"]}
    c.check("批次 HTTP 整体仍 200（部分失败信封）",
            old_d["status"] == "ok" and old_d["http_status"] == 200)
    c.check("批内固定项入账", items["fixed"]["status"] == "admitted",
            str(items["fixed"]))
    c.check("批内迁移项失败 HTTP 503",
            items["migrated"]["status"] == "failed"
            and items["migrated"]["http_status"] == 503,
            str(items["migrated"]))
    c.check("固定样本确实入账 old#",
            r["targets"]["fixed"]["sample"] is not None
            and r["targets"]["fixed"]["source"].startswith("old#"))
    c.check("迁移由新分片补位入账并接管",
            r["targets"]["migrated"]["source"].startswith("new#")
            and st["takeover_round"] == 1)
    c.check("整批仍只计一次实发", r["dispatched"] == 2
            and r["batch_count"] == 1)
    h1 = target_hits(target)
    c.check("old/batch 仅 +1",
            h1.get("old/batch", 0) - h0.get("old/batch", 0) == 1)
    c.check("诊断记录部分失败",
            any(p["round"] == 1 and p["target"] == "migrated"
                and p["status"] == "failed"
                for p in st["diagnostics"]["batch_partial_failures"]))


def scenario_late_batch_takeover(c: Checker, drill: str, target: str):
    print(f"\n{INFO} 场景 C：接管时旧批次仍在途（批内迁移慢 900ms）")
    configure(drill, cap=2, old_last_round=5,
              batch_migrated_mode="slow", batch_migrated_slow_ms=900)
    open_round(drill)
    mid = wait_predicate(drill, lambda s: (
        s["takeover_round"] == 1
        and any(d["kind"] == "batch" and d["status"] == "in_flight"
                for d in s["rounds"][0]["dispatches"])))
    rmid = mid["rounds"][0]
    batch_mid = [d for d in rmid["dispatches"] if d["kind"] == "batch"][0]
    print(f"  接管瞬间观测: takeover_round={mid['takeover_round']}, "
          f"旧批次请求#{batch_mid['id']} 状态={batch_mid['status']}, "
          f"固定缺样={rmid['targets']['fixed']['missing']}, "
          f"迁移来源={rmid['targets']['migrated']['source']}")
    c.check("接管发生时旧批次仍在途", batch_mid["status"] == "in_flight")
    c.check("接管瞬间固定目标尚未结算（批次未回包）",
            rmid["targets"]["fixed"]["missing"] is True)
    c.check("接管瞬间迁移已由 new# 入账",
            rmid["targets"]["migrated"]["source"] is not None
            and rmid["targets"]["migrated"]["source"].startswith("new#"))

    st = wait_idle(drill, 1, timeout=12)
    print_round(st)
    r = st["rounds"][0]
    old_d = [d for d in r["dispatches"] if d["kind"] == "batch"][0]
    c.check("旧批次最终成功且用时 >= 850ms",
            old_d["status"] == "ok" and old_d["duration_ms"] >= 850,
            f"{old_d['duration_ms']}ms")
    c.check("迟到旧批次仍给固定目标入账",
            r["targets"]["fixed"]["sample"]["shard"] == "old"
            and r["targets"]["fixed"]["source"].startswith("old#")
            and r["targets"]["fixed"]["sample"]["admitted_elapsed_ms"] >= 850,
            str(r["targets"]["fixed"]["sample"]))
    old_mig = [a for a in r["targets"]["migrated"]["attempts"]
               if a["shard"] == "old"]
    c.check("迟到旧批次的迁移样本丢弃",
            len(old_mig) == 1 and old_mig[0]["status"] == "dropped"
            and "接管后迟到" in old_mig[0]["reason"],
            str(old_mig))
    c.check("迁移目标最终来源仍是 new#",
            r["targets"]["migrated"]["source"].startswith("new#"))
    c.check("本轮实发仍为 2 次", r["dispatched"] == 2)
    late_warn = [w for w in st["diagnostics"]["warnings"] if "迟到" in w]
    c.check("值班提示包含迟到丢弃计数", bool(late_warn),
            late_warn[0] if late_warn else "")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--drill", default="http://127.0.0.1:8000")
    ap.add_argument("--target", default="http://127.0.0.1:8001")
    ap.add_argument("--only", choices=["cap1", "cap2", "partial", "late"],
                    default=None)
    args = ap.parse_args()

    for url in (f"{args.drill}/healthz", f"{args.target}/targets/state"):
        try:
            requests.get(url, timeout=5).raise_for_status()
        except Exception as exc:
            print(f"无法连接 {url}: {exc}\n请先启动 target(8001) 与 drill(8000)。",
                  file=sys.stderr)
            return 2

    c = Checker()
    scenarios = [
        ("cap1", scenario_cap1),
        ("cap2", scenario_cap2_merge),
        ("partial", scenario_partial_failure),
        ("late", scenario_late_batch_takeover),
    ]
    try:
        for key, fn in scenarios:
            if args.only and args.only != key:
                continue
            fn(c, args.drill, args.target)
    except AssertionError as exc:
        print(f"\n{FAIL} 场景中断: {exc}")
        print(f"\n结果: {sum(1 for _, ok, _ in c.results if ok)}/"
              f"{len(c.results)} 项断言通过")
        return 1

    print(f"\n{INFO} 全部场景通过：{len(c.results)} 项断言")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

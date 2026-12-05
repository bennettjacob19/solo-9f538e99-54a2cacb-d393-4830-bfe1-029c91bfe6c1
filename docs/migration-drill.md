# 迁移演练核对记录（旧分片两抓合并批次轮）

复现：`docker compose up --build`，浏览器打开 <http://localhost:8000>。
样例目标为同 Compose 网络里的另一个服务（`target:8001`，本机等价运行在
`127.0.0.1:8001`），页面每轮都由演练进程经 HTTP 实抓，不是前端造假数据。

本轮需求：旧分片一轮要抓 `fixed` 与 `migrated` 两个目标时，原本向同一个
样例端发两次请求（`/old/metrics?target=fixed`、
`/old/metrics?target=migrated`）；现将两次抓取**合成一次 HTTP 请求**
`/old/batch?targets=fixed,migrated`，该请求占用固定目标的保留名额（实发
只计 1 次），省出的共享名额给新分片抓迁移目标。以下逐条核对。

## 规则与实现落点

| 规则 | 实现 |
| --- | --- |
| 两次抓取合成一次 HTTP 请求 | `app/target.py::_batch_scrape` 新增 `/old/batch`（`/new/batch` 同构）：一次请求按 `targets` 顺序产出每个目标的独立结果信封。`app/engine.py::_plan_locked` 在旧分片存活时只建一个 `Dispatch(kind="batch", path="/old/batch")`，接管前 `targets=["fixed","migrated"]`，接管后 `["fixed"]`；URL 由 `_batch_url` 拼装 |
| 合并请求使用固定目标的保留名额 | 批次 dispatch 计入 `Round.fixed_dispatched` 与 `Round.dispatched`（+1），不占共享池；`unused_slots = cap - dispatched`。批内迁移样本是“搭车”项，不产生第二次 HTTP、不占第二个名额 |
| 省出的共享名额给新分片 | `shared_cap = cap - 1`；`_plan_locked` 中只要 `shared_cap >= 1` 就为新分片建一个 `/new/metrics?target=migrated` dispatch。cap=2 → 每轮 `旧批次 1 + 新 1 = 2` 实发；cap≥3 时新分片每目标每轮仍只发 1 次，多余共享名额空着 |
| 上限为 1 时保留名额仍只对应固定目标 | cap=1 → `shared_cap=0`，不建新请求；唯一 dispatch 是固定保留槽的合并批次（HTTP 仍只 1 次，信封含两项）。配额归属上 `fixed_dispatched=1, shared_dispatched=0`。见测试 `test_cap_one_reserved_batch_only_carries_both_items`。**语义解释见文末待补项 3** |
| 整批失败也只计一次实发 | 配额在计划时按 dispatch 预约；实发计数单位是 `Dispatch` 而非目标项。批次级 503 / 超时 / 连接错误只产生 1 个 dispatch 记录、`dispatched +1`；见 `test_whole_batch_failure_counts_once_and_new_takes_over` |
| 批内两份样本各自判定 | 批次信封每项为 `{target, ok, http_status, text|reason}`；`_run_dispatch._parse_batch_response` 对每项的 exposition 复用 `parse_sample` 做严格 shard/target 标签校验，再由 `_settle_item_locked` 分别写入 `rnd.targets[fixed|migrated]`。一项 `failed`/`invalid`/缺失不影响另一项入账；见 `test_partial_batch_failure_...` 与 `test_batch_item_invalid_other_item_still_admitted` |
| 每目标每轮仍只收首份有效样本 | `_settle_item_locked`：`target_round.sample is not None` 后到达的有效项记 `dropped`（“该目标本轮已有首份有效样本，重复样本丢弃”） |
| 新分片首次入账即接管 | 同前：NEW 的 migrated 有效样本且 `takeover_round is None` → 写 `takeover_round`、`generation += 1`、`rnd.takeover=True`、追加 `takeover_events` |
| 接管后迟到的旧批次：固定可入账、迁移旧样本丢弃 | stale 判定只作用于 `target=migrated & shard=old & takeover_round is not None` 的**项**；同一批次里的 fixed 项不受影响，正常入账。见 `test_takeover_while_old_batch_in_flight_late_batch_credits_fixed`（含接管瞬间在途窗口断言） |
| 接管后新轮次旧批次不再带迁移目标 | `_plan_locked`：`self.takeover_round is None` 才把 `migrated` 放进旧批次 |
| 可逐项入账，也可等回包结束再结算 | 本实现采用**回包结束后一次性结算**（需求明确允许）：批次 HTTP 响应完整返回后，在同一把锁内依次结算两项；每项记录 `admitted_elapsed_ms`（开轮到结算的毫秒数）。模型已按 item 拆分，改流式逐项结算只需替换 `_run_dispatch` 的解析/结算时机 |
| 原页可单独调慢批内迁移目标或让它失败 | 新增配置 `batch_migrated_mode`（fast/slow/fail）与 `batch_migrated_slow_ms`，经 `/api/config` 落 `engine.config`，`_batch_url` 生成 `migrated_latency_ms=` / `migrated_fail=1`；`target._batch_scrape` 按 `<target>_latency_ms`、`<target>_fail` 只作用于该目标项。页面表单新增两个控件；原“旧分片模拟”改义为**整批**模拟（`latency_ms`/`fail=1` 作用于整个合并请求） |
| 显示各目标何时入账、每轮实发次数 | 轮次表来源格显示 `来源 + 入账于开轮 +Xms` 与批次号徽章；新增“各轮实发 HTTP 请求”表（每个 Dispatch 一行：端点、覆盖目标、请求状态、HTTP、用时、批内逐项 chip 及入账时刻）；快照新增 `rounds[].dispatches[]`、`batch_count`，attempt/sample 新增 `dispatch_id/batched/admitted_elapsed_ms`，汇总新增 `totals.batch_dispatched`，诊断新增 `batch_partial_failures` |
| 前一轮在途时仍可开轮 | `open_round` 锁内只做计划与快照，每个 dispatch 起独立 daemon 线程做网络 I/O；测试 `test_round_can_open_while_previous_in_flight` 连续开 3 轮断言开轮耗时 <0.5s 且各轮在途独立 |
| 重新配置不污染新轮次 | `configure` 重置 rounds 并 `epoch += 1`；在途 dispatch 回包拿锁后发现 epoch 不符直接丢弃；`test_reconfigure_during_flight_discards_stale_batches` |
| 服务端可证明“两次合一” | `/targets/state` 新增 `endpoint_hits`（`old/batch`、`old/metrics`、`new/metrics` 计数）与按 `(shard,target)` 的 `seq`；测试/脚本用轮次前后差值断言：每轮 `old/batch +1`、`old/metrics +0`、`new/metrics +1`，且一次批次使 `old/fixed` 与 `old/migrated` 的 seq 各 +1 |

## 批次 HTTP 协议（演练自定义，两端都在本仓库）

`GET /old/batch?targets=fixed,migrated[&latency_ms=...][&fail=1]`
`[&migrated_latency_ms=900][&migrated_fail=1]`

* 整批参数 `latency_ms` / `fail=1`：延迟或直接返回 **HTTP 503 纯文本**（整批失败）。
* 逐项参数 `<target>_latency_ms` / `<target>_fail=1`：只影响该目标；逐项延迟按
  `targets` 顺序累加进整请求时长。
* 成功时 **HTTP 200 + JSON**：

```json
{"batch": true, "shard": "old", "targets": ["fixed", "migrated"],
 "results": [
   {"target": "fixed", "ok": true, "http_status": 200, "seq": "4", "text": "<Prometheus exposition>"},
   {"target": "migrated", "ok": false, "http_status": 503,
    "reason": "old shard target=migrated simulated failure"}
 ]}
```

批次 HTTP 200 但某项 `ok:false` 即“批内部分失败”；批次非 200 / 超时 /
连接失败即“整批失败”。两种情况实发都只计 1。

## 从原页手动试三组场景（docker compose 起来后）

1. **上限为 2**：`http://localhost:8000`，把“每轮请求上限”设 `2`、
   “旧分片最后可发请求的轮次”设 `5`，其余正常，点“应用配置（清空轮次）”，
   再点“发起下一轮”。轮次表显示 `2 / 2`、`旧 1`（带“合并批次×1”）、
   `新 1`；明细表有一行 `/old/batch`（覆盖“固定目标 + 迁移目标”）和一行
   `/new/metrics`。全 fast 时两个迁移样本竞速，首份有效者入账（第 1 轮可能
   `old#` 或 `new#`；新先到则当轮接管）。要稳定复现“新分片接管”：把
   “批内迁移目标模拟”选“单独调慢批内迁移目标”、毫秒填 `150` 再开轮 ——
   新分片约 5ms 入账接管，批次约 157ms 才回，迁移旧项判“接管后迟到丢弃”，
   固定项仍在批次回包时入账。
2. **批内部分失败**：“批内迁移目标模拟”选“单独让批内迁移目标失败”，
   毫秒 `0`，应用并开轮。`/old/batch` 请求结果为成功 HTTP 200，批内逐项
   为 `固定目标 入账 old#` 与 `迁移目标 失败 HTTP 503`；同轮新分片
   `/new/metrics` 的迁移样本 `new#` 入账并触发接管；“值班提示”列出该部分失败。
3. **接管时旧批仍在途**：“批内迁移目标模拟=单独调慢”、毫秒 `900`，应用并
   开轮。页面 300ms 轮询，可在约 0.9s 窗口内看到：接管轮次已是 1、迁移来源
   `new#`，而实发表中旧批次仍“在途”、固定仍缺样；约 0.9s 后批次结算：
   固定 `old#` 入账（显示“入账于开轮 +907ms”量级），批内迁移旧样本
   `dropped`，提示“接管后收到并丢弃了 1 份旧批次中的迁移目标迟到样本……
   同一批的固定目标样本仍可正常入账”。

边界 **上限=1**：上限填 `1` 开轮 → 实发 1，唯一请求是含两项目标的
`/old/batch`，固定与迁移（旧）都入账，新分片 0 次、未接管、空额 0。

## 实测结果

### 自动化：`python -m pytest tests -q` → 15 passed

真实 HTTP 样例目标（werkzeug 多线程起在随机端口）+ 真实抓取线程。覆盖：
批次端点逐项结果/命中计数、cap=2 合并记账与服务端命中差值、cap=1 边界、
批内部分失败、批内无效项兄弟入账、接管瞬间旧批在途窗口与迟到结算、
批次/新迁移首份有效竞速、cap=2 旧最后轮次退役弧线、`old_last_round=0`、
整批 503 只计一次、在途开三轮、重置丢弃在途批次、配置校验、样本解析、
Flask API 与页面新控件/JS。连续重复 3 轮均 `15 passed`（约 10s/轮，无 flake）。

### 真实 gunicorn 双进程 + `scripts/verify_scenarios.py` → 35 项断言全过

按 Compose 同款拓扑本机起 `gunicorn --workers 1 --threads 8`
（target:8001 `app.target_app:app`，drill:8000 `app.main:app`，
`TARGET_HOST=127.0.0.1`），脚本走与页面完全相同的 `/api/config`、
`/api/round`、`/api/state`，并直连 8001 `/targets/state` 核对命中。
完整转录见 [`live-batch-run.txt`](live-batch-run.txt)，关键数字（最终一次干净
启动的运行）：

```
场景 D cap=1：第1轮 上限1 实发1 (旧1/新0, 批次1, 空额0) 4.4ms
  请求#1 old /old/batch [fixed,migrated] ok 200 4.4ms
    fixed=admitted#1 +4.4ms | migrated=admitted#1 +4.4ms
  old/batch 命中 0->1；new/metrics 命中 +0；未接管            （8 项断言）

场景 A cap=2（批内迁移慢 150ms，新正常）：第1轮 实发2 (旧1/新1, 空额0) 156.7ms
  请求#2 old /old/batch [fixed,migrated] ok 200 156.7ms
    fixed=admitted old#2 +156.7ms | migrated=dropped old#2（接管后迟到）
  请求#3 new /new/metrics [migrated] ok 200 4.5ms
    migrated=admitted new#1 +4.5ms -> 接管轮 1
  命中差值：old/batch +1、old/metrics +0、new/metrics +1      （10 项断言）

场景 B 批内迁移单独 fail：第1轮 实发2 用时5.2ms
  请求#4 /old/batch 整体 ok HTTP200 5.1ms
    fixed=admitted old#3 +5.2ms | migrated=failed HTTP503
      reason="old shard target=migrated simulated failure"
  请求#5 /new/metrics -> migrated=admitted new#2 +4.6ms 接管
  diagnostics.batch_partial_failures 记录 round1/migrated/failed （7 项断言）

场景 C 接管时旧批在途（批内迁移慢 900ms）：
  接管瞬间轮询观测：takeover_round=1，旧批次#6 status=in_flight，
    固定缺样=True，迁移来源=new#3
  结算：第1轮 实发2 用时907.5ms
    请求#6 /old/batch ok 200 907.5ms
      fixed=admitted old#4 +907.5ms（迟到旧批次仍给固定入账）
      migrated=dropped old#3（接管后迟到，seq 仍记录）
    请求#7 /new/metrics 6.5ms -> migrated=new#3
  值班提示：接管后丢弃 1 份旧批次迁移迟到样本，同批固定仍入账     （10 项断言）

全部场景通过：35 项断言；脚本退出码 0。
```

### 页面默认配置四轮弧线（与表单默认值一致，全 fast）

转录见 [`default-arc-run.txt`](default-arc-run.txt)（`old_last_round=2,
cap=2`）：

```
第1轮 实发2 旧1/新1 批次1 空额0 4.0ms 本轮接管=False
  /old/batch[fixed,migrated] 3.5ms；/new/metrics 4.0ms
  fixed=old#5  migrated=old#4        # 批次旧样本先到，迁移暂由旧入账
第2轮 实发2 旧1/新1 批次1 空额0 3.7ms 本轮接管=True
  /old/batch 3.7ms；/new/metrics 2.9ms
  fixed=old#6  migrated=new#5       # 新分片先入账 -> 第2轮接管；批次迁移项迟到丢弃 1 份
第3轮 实发1 旧0/新1 批次0 空额1 4.0ms
  旧分片已到最后轮次 -> 无旧请求；固定缺样（保留名额不可转让）；migrated=new#6
第4轮 同第3轮：fixed=None migrated=new#7；takeover_round=2
```

这说明合并后 cap=2 不再出现旧版“两轮里新分片一次都发不出去”的情况：共享
名额立即归新；同时旧分片停止后固定目标仍缺样的代价不变。

### 前端渲染核对

无浏览器环境，用 jsdom 加载仓库真实 `app/static/app.js` 与真实
`/api/state` 快照（场景 C 终态）执行渲染，16 项数据驱动断言全部通过：
轮次行 `2 / 2`、“合并批次×1”徽章、`旧 1 / 新 1`、固定格
`old#7 · 入账于开轮 +904ms`、迁移 `new#8`、实发表含 `/old/batch` 与
“固定目标 入账 #7 / 迁移目标 丢弃 #3” chip、明细表“批次#14”与迟到原因、
汇总“累计实发…其中合并批次 1”、两个新表单控件、接管事件 `new#8`。
`node --check app/static/app.js` 通过；curl 核对 gunicorn 实际返回的
`/` 与 `/static/app.js`（HTTP 200）含新控件/新渲染函数；两个 gunicorn
进程日志无 traceback。

### Compose 核对

环境内无 Docker daemon / `/var/run/docker.sock` 且无 root，无法执行
`docker compose up --build`。已用下载的独立 Compose v2.39.1 二进制做
静态校验：`docker-compose -f docker-compose.yml config --quiet` →
**COMPOSE CONFIG VALID**，解析出两个服务的 build context、gunicorn 命令、
端口、`TARGET_HOST=target/TARGET_PORT=8001`、target 健康检查与 drill
新增的 `/healthz` 健康检查、`depends_on: target: service_healthy` 均符合
预期。运行时等价性由上面的同参数 gunicorn 双进程实跑覆盖。

## 页面字段

* 汇总卡：当前配置（含批内迁移模式/毫秒）、接管轮次、累计实发 HTTP 请求
  （含合并批次数）、缺样目标轮次、在途请求、旧分片最后实发轮次。
* 轮次表：轮次、上限/实发（含空额与“合并批次×N”）、旧/新**HTTP 请求**
  计数（批次计 1）、固定/迁移样本来源与**入账于开轮 +Xms**、缺样目标、
  用时（未完成标注）、是否接管轮、在途请求数。
* 实发请求表（新）：每个 HTTP 请求一行——请求号、分片、端点
  （`/old/batch` 或 `/new/metrics`）、覆盖目标、请求结果/原因、HTTP 状态、
  用时、批内逐项状态 chip（含 seq 与入账时刻）。
* 目标判定明细表：每个目标的每条判定记录，新增“请求归属（批次#id /
  单请求）”与“入账时刻(开轮后)”两列。
* 值班提示：旧停止后固定缺样轮次、cap 语义说明、未接管、接管后迟到批次
  丢弃计数、批内部分失败逐条提示。

## 改动文件

* `app/target.py`：新增 `/old/batch`、`/new/batch` 与逐项慢/失败参数、
  `endpoint_hits` 计数。
* `app/engine.py`：`Dispatch` 实发模型 + 批次 item 结算；`_plan_locked`
  批次合并计划与新共享分配；配置新增 `batch_migrated_mode/
  batch_migrated_slow_ms`；快照新增 dispatches/入账时刻/部分失败诊断；
  提示文案更新。`parse_sample` 不变。
* `app/main.py`：`/api/config` 透传两个新字段。
* `app/templates/index.html`、`app/static/app.js`、`app/static/style.css`：
  新控件、实发请求表、入账时刻与批次徽章。
* `docker-compose.yml`：drill 增加 healthcheck；`.dockerignore` 加固
  （嵌套 `__pycache__`、`.pytest_cache`、scripts 等）。
* `tests/test_drill.py`：重写为 15 个用例覆盖新语义（旧 12 个中编码旧
  cap=2 行为的用例已按新规则替换）。
* `scripts/verify_scenarios.py`：可重复的四场景 live 断言脚本。
* `docs/live-batch-run.txt`、`docs/default-arc-run.txt`：本轮真实转录。

## 待补项

1. **Docker Compose 未在本沙箱实跑 `up --build`**：无 daemon/无 root；
   仅完成 `compose config` 静态校验与同参数 gunicorn 双进程等价实跑。
   需在有 Docker 的环境执行 `docker compose up --build` 做最终确认
   （镜像基于 `python:3.11-slim`，`requirements.txt` 锁定版本已在同版本
   Python 3.11 环境实际安装成功；Compose 网络内 `target` 主机名解析由
   Docker DNS 提供，本地等价验证用的是 `127.0.0.1`）。
2. **未做真实浏览器自动化点击**：前端逻辑经 `node --check` + jsdom 执行
   真实 `app.js` 渲染断言 + curl 核对资源；页面操作的 API 序列由
   `scripts/verify_scenarios.py` 按页面同款 JSON 字段驱动。建议人工在
   浏览器按上文三组场景各点一遍并录屏。
3. **cap=1 的批次内容解释**：当前实现让 cap=1 的唯一保留批次仍携带
   fixed+migrated 两项（一次 HTTP 取两份样本，配额只认固定保留槽 1 次），
   把“保留名额仍只给固定目标”落实为**配额归属**（无共享、无新请求、
   `fixed_dispatched=1`）。若业务本意是 cap=1 时批次只请求 fixed、迁移
   完全不取，则需调整 `_plan_locked` 中 `batch_targets` 的追加条件与
   `test_cap_one_reserved_batch_only_carries_both_items`，改动很小。
4. **结算时机为回包结束后一次性**：未实现 chunked/NDJSON 流式逐项提前
   入账；当前慢的批内迁移项会把同批固定项的入账时刻推迟到整包返回
   （场景 C 中固定入账 +907ms 即此语义，且需求允许）。如需固定项先入账，
   可把批次端点改为流式并在 engine 增量 settle。
5. **多 worker 状态不共享**：compose 固定 drill/target 各 1 worker
   （内存态演练状态、target seq 单调都依赖它）；横向扩容需 Redis 与
   seq 协调。
6. **接管与配置均为内存态**：进程重启或“应用配置（清空轮次）”即回到
   旧分片初始态，无持久化。
7. **未接真实 Prometheus/分片**：`/old/batch` 是本演练自定义 JSON 信封，
   不是 Prometheus 原生批量抓取；样例目标仅验证调度与入账语义，未对接
   真实 `prometheus.yml`、服务发现或 remote-write。
8. 超时只覆盖 `requests` 总时长；无重试、退避、限速，未模拟半开连接；
   轮次仍由按钮/API 触发，未实现定时轮次边界。

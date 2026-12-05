# 迁移演练核对记录

复现：`docker compose up --build`，浏览器打开 <http://localhost:8000>。
样例目标为同容器另一进程的 <http://localhost:8001/old/metrics> 与 `/new/metrics`，
页面每轮都由演练进程经 HTTP 实抓，不是前端造假数据。

## 规则与实现落点

| 规则 | 实现 |
| --- | --- |
| 固定目标每轮留 1 个名额 | `engine._plan_locked`：每轮先在 `old_last_round` 内为固定目标预约 1 个名额，其余为共享名额 `cap-1` |
| 余量由新旧分片共享 | 共享名额每次由新旧分片各至多抓 1 次抢占：旧可发时先拿 1 个，剩下的够 1 个才给新；旧停止/接管后共享名额全归新。每分片每目标每轮只发 1 次，多出的名额空着 |
| 失败/超时也占额 | 配额在发请求前预约，`_settle_locked` 只改状态，不返还 |
| 每目标每轮只收首份有效样本 | `TargetRound.sample` 非空后其余有效回包记 `dropped`（“重复样本丢弃”） |
| 新分片首次入账即接管 | `_settle_locked`：首个入账的新分片迁移目标样本写入 `takeover_round` 并 `generation += 1` |
| 接管后旧分片停止抓该目标 | `_plan_locked` 中 `takeover_round is None` 才给旧分片发迁移目标请求 |
| 接管后旧回包迟到不入账 | `_settle_locked` 开头：迁移目标 + 旧分片 + 已接管 → `dropped` |
| 前一轮在途也能开下一轮 | `open_round` 锁内只做计划，每个请求独立线程；测试 `test_round_can_open_while_previous_in_flight` |
| 重新配置不污染新轮次 | `epoch` 在重置时自增，在途旧回包在 `_run_attempt` 里直接丢弃 |

## 实测一：余量只够抓一次（cap=2，旧分片最后轮次=2）

`gunicorn` 双进程实跑，经 `/api/config` + `/api/round` 四轮：

```
第1轮 上限2 实发2 (旧2/新0, 空额0) 固定=old#2 迁移=old#1 用时9.1ms
第2轮 上限2 实发2 (旧2/新0, 空额0) 固定=old#3 迁移=old#2 用时7.2ms
第3轮 上限2 实发1 (旧0/新1, 空额1) 固定=缺样 迁移=new#1 用时6.0ms
第4轮 上限2 实发1 (旧0/新1, 空额1) 固定=缺样 迁移=new#2 用时6.0ms
接管事件：第3轮 new#1
```

核对到的现象：

* 第 1、2 轮各 2 次实发：固定目标 1 次 + 旧分片迁移目标 1 次。余量只剩 1 个共享名额，
  旧分片仍可发时全部被它占用，新分片一次都没发 —— “余额只够抓一次”。
* 第 2 轮后旧分片到达最后可发轮次，第 3 轮起不再发任何请求。
* 第 3 轮新分片首次拿到共享名额并立即入账、接管；第 3、4 轮迁移目标来源均为 `new#`。
* 固定目标只挂在旧分片上，旧停止后第 3 轮起缺样，且它预约的那个名额（`unused_slots=1`）
  不能被转给迁移目标 —— 页面“缺样”列与“名额未用”标注都体现了这点。
  这就是“旧分片何时能停”的真实代价：旧分片不能先停，必须先处置固定目标。

## 实测二：接管后旧回包迟到（cap=3，旧分片慢 900ms，新分片正常）

```
第1轮 上限3 实发3 (旧2/新1, 空额0) 固定=old#4 迁移=new#3 用时905.7ms
  迁移目标 old seq=3 dropped 接管后迟到的旧分片回包，不入账 905.6ms
  迁移目标 new seq=3 admitted 6.5ms
接管事件：第1轮 new#3
提示：接管后收到并丢弃了 1 份旧分片迟到回包，均未入账。
```

* 新分片 6.5ms 回包先入账并接管；旧分片 905.6ms 后抵达，被判为迟到回包，`dropped`，
  迁移目标样本仍为 `new#3`，没有被旧样本覆盖。
* 本轮实发 3 次全部计数：旧 2（固定 + 迁移，迁移那份最终被丢）+ 新 1。
* 用时列取本轮最后一个回包（迟到旧回包），因此能看到 905.7ms，而不是只显示首个样本时间。

对照用例（自动化）：`test_late_old_reply_after_takeover_dropped` 断言迟到旧包
`status=dropped` 且其 `duration_ms >= 800`。另 `test_real_http_scrape_admits_first_sample`
用 120ms 旧慢回包验证“旧包先发、新包先到”也能接管。

## 页面字段

* 汇总卡：当前配置、接管轮次、累计实发、缺样目标轮次、在途、旧分片最后实发轮次。
* 轮次表：轮次、上限/实发（含空额）、旧/新实发次数、固定目标样本来源、迁移目标样本来源、
  缺样、用时（未完成标注）、是否接管轮、在途。
* 明细表：每次请求的目标、分片、结果（入账/丢弃/失败/超时）、HTTP 状态、样本 seq、用时。
* 值班提示：旧分片停止后固定目标从第几轮起缺样、尚未接管、接管后丢弃的迟到回包数。

## 测试

`python -m pytest tests -q` → 12 passed。覆盖：真实 HTTP 首份样本入账、
cap=2 共享名额只够一次、旧最后轮次为 0、失败占额、接管后迟到旧包丢弃、
在途时开下一轮、同轮重复丢弃、配置校验、重置期间在途回包、Flask API。

## 待补项

1. **Docker 未实跑**：本机无 Docker daemon（`docker: command not found`），
   Compose 文件按 gunicorn 双进程结构写好，但 `docker compose up` 未在此环境验证。
   本地已用等价的 gunicorn 命令（同 bind、同 worker/thread 数）跑通上述两场景。
2. **多 worker 下演练状态不共享**：drill 容器固定 1 worker（内存态），横向扩容需改 Redis；
   样例目标也固定 1 worker 才能保证 seq 单调。
3. **未接真实 Prometheus/分片**：样例目标是本地 Flask，仅验证迁移调度与入账语义，
   未对接真实 `prometheus.yml`、服务发现或 remote-write。
4. **超时只覆盖连接+读取总时长**；未做重试、退避、限速，也未模拟分片“半开连接”。
5. **接管是内存态**：重置配置即回到旧分片，没有持久化“已接管”状态，进程重启会重来。
6. 时段边界（每轮开始时刻是否固定）未实现，页面上按钮点一次算一轮。

## 本地实跑命令（无 Docker 时）

```bash
python3 -m pip install -r requirements.txt
TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8001 --workers 1 --threads 8 app.target_app:app &
TARGET_HOST=127.0.0.1 TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 16 app.main:app &
python3 /tmp/drill_live.py A   # 场景一
python3 /tmp/drill_live.py B   # 场景二
```

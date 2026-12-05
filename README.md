# Prometheus 抓取任务迁移演练

用量额受限的本地演练，看清“旧分片何时能停”和“哪些轮次会缺样”。

* 两个真实 HTTP 目标：旧分片 `old` 与新分片 `new`，各暴露
  `<host>:8001/old/metrics`、`/new/metrics`。每次抓取都带 `target`、可选
  `latency_ms` / `fail=1`，回包里的 `seq` 可证明样本来源。
* **批次合并**：旧分片本轮要抓 `fixed` 与 `migrated` 两个目标时，两次抓取
  合并为一次 HTTP 请求 `<host>:8001/old/batch?targets=fixed,migrated`，
  占用固定目标的保留名额（实发只计 1 次）；省出的共享名额给新分片抓迁移
  目标。批次支持按目标单独 `&migrated_latency_ms=` / `&migrated_fail=1`，
  批内两份样本各自判定。
* 两个目标：`fixed`（不迁，只挂在旧分片）与 `migrated`（从旧迁移到新）。
* 左上按钮“发起下一轮”逐轮抓取；上一轮在途不影响开下一轮。
* 页面可配置：旧分片最后可发轮次、每轮请求上限、超时、旧分片**整批**
  慢回包/失败、**批内迁移目标**单独慢回包/失败、新分片慢回包/失败。
* 页面显示每个目标的入账时刻（开轮后 +ms）、每轮实发 HTTP 次数、
  每个请求的批次/单目标归属与批内逐项判定。

```bash
docker compose up --build
# 打开 http://localhost:8000
```

规则、实现落点与实测记录见 [docs/migration-drill.md](docs/migration-drill.md)；
原始实测转录见 [docs/live-batch-run.txt](docs/live-batch-run.txt) 与
[docs/default-arc-run.txt](docs/default-arc-run.txt)。

本地无 Docker 时：

```bash
python3 -m pip install -r requirements.txt pytest
TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8001 --workers 1 --threads 8 app.target_app:app &
TARGET_HOST=127.0.0.1 TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 8 app.main:app &
python3 scripts/verify_scenarios.py   # 跑 cap=1 / cap=2 / 批内部分失败 / 接管时旧批在途 四组场景
```

测试：`python -m pytest tests -q`（启动真实 HTTP 样例目标，跑真实抓取；
当前 15 个用例）。

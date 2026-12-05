# Prometheus 抓取任务迁移演练

用量额受限的本地演练，看清“旧分片何时能停”和“哪些轮次会缺样”。

* 两个真实 HTTP 目标：旧分片 `old` 与新分片 `new`，各暴露 `<host>:8001/old/metrics`、`/new/metrics`。
  每次抓取都带 `target`、可选 `latency_ms` / `fail=1`，回包里的 `seq` 可证明样本来源。
* 两个目标：`fixed`（不迁，只挂在旧分片）与 `migrated`（从旧迁移到新）。
* 左上按钮“发起下一轮”逐轮抓取；上一轮在途不影响开下一轮。
* 旧分片最后可发轮次、每轮请求上限、超时、两分片的慢回包/失败均可在页面配置。

```bash
docker compose up --build
# 打开 http://localhost:8000
```

规则与实现见 [docs/migration-drill.md](docs/migration-drill.md)。

本地无 Docker 时：

```bash
python3 -m pip install -r requirements.txt
TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8001 --workers 1 --threads 8 app.target_app:app &
TARGET_HOST=127.0.0.1 TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 16 app.main:app &
```

测试：`python -m pytest tests -q`（启动真实 HTTP 样例目标，跑真实抓取）。

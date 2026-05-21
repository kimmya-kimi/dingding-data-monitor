# 数据缺数监控看板

这个看板只读取 `data_monitor.py` 最近一次执行后写出的 JSON 状态文件，不直接连接 MySQL，也不影响钉钉告警去重逻辑。

## 1. 生成看板状态

正常执行监控脚本即可写出状态文件：

```bash
python data_monitor.py
```

本地验证可以使用 dry-run：

```bash
python data_monitor.py --dry-run --now "2026-05-20 12:05"
```

默认状态文件：

```text
/tmp/data_monitor_dashboard_status.json
```

如果需要指定状态文件：

```bash
python data_monitor.py --dashboard-state-file /tmp/data_monitor_dashboard_status.json
```

如果临时不写看板状态：

```bash
python data_monitor.py --disable-dashboard-status
```

## 2. 启动看板

在 `data_monitor` 目录下启动：

```bash
uvicorn dashboard_app:app --host 0.0.0.0 --port 8000
```

打开：

```text
http://localhost:8000
```

指定状态文件：

```bash
DASHBOARD_STATE_FILE=/tmp/data_monitor_dashboard_status.json uvicorn dashboard_app:app --host 0.0.0.0 --port 8000
```

指定页面标题：

```bash
DASHBOARD_TITLE=数据缺数监控看板 uvicorn dashboard_app:app --host 0.0.0.0 --port 8000
```

## 3. API

```text
GET /api/status
GET /healthz
GET /
```

`/healthz` 返回：

```json
{"ok": true}
```

## 4. 补数后如何消失

看板展示的是 `data_monitor.py` 最近一次实际检查后的完整异常列表，使用的是去重前的 `alerts`。

补数完成后，只要 `data_monitor.py` 再执行一次并检查通过，状态文件会被重写；如果没有异常，`items` 会变成空列表，`summary.total_active` 会变成 `0`，主页自动在下一次刷新后显示当前无缺数/异常。

## 5. 今日待检查

`data_monitor.py` 会根据三个 YAML 和当前时间计算当天计划检查进度，并写入状态文件：

```json
{
  "pending_today": 50,
  "due_or_checked_today": 70,
  "total_scheduled_today": 120,
  "unscheduled_today": 0
}
```

这个统计只包含数量，不包含待检查任务明细。看板只展示 `pending_today`，不会把未到检查时间的任务放进异常列表。

# 数据缺数监控告警

这是一个基于 YAML 配置的数据缺数监控脚本，支持：

- 按配置检查价格预测、策略系数、工作流类数据是否入库
- 通过钉钉机器人发送告警
- 按天去重，避免重复通知
- 写出 dashboard state JSON
- 使用 FastAPI 提供数据缺数看板

## 文件说明

```text
data_monitor.py                         # 监控检查与钉钉告警
dashboard_app.py                        # FastAPI 看板，只读取 JSON state
monitor_data.yaml                       # 通用数据更新监控配置
price_prediction_bias_config.yaml       # 价格预测缺数监控配置
insert_day_ahead_strategy_profit.yaml   # 策略系数缺数监控配置
README_dashboard.md                     # 看板说明
.env.example                            # 环境变量示例
requirements.txt                        # Python 依赖
```

## 安装

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 配置环境变量

复制示例文件：

```bash
cp .env.example .env
```

按你的环境填写：

```bash
export DB_HOST=your_mysql_host
export DB_PORT=3306
export DB_USER=your_db_user
export DB_PASSWORD=your_db_password
export DB_NAME=your_db_name
export DING_WEBHOOK='https://oapi.dingtalk.com/robot/send?access_token=your_token'
export DING_SECRET=''
```

也可以直接在调度系统中配置这些环境变量。

## 运行监控

只检查并打印，不发送钉钉：

```bash
python data_monitor.py --dry-run
```

正常发送钉钉：

```bash
python data_monitor.py
```

指定状态文件：

```bash
python data_monitor.py --dashboard-state-file /tmp/data_monitor_dashboard_status.json
```

## 启动看板

```bash
uvicorn dashboard_app:app --host 0.0.0.0 --port 8000
```

打开：

```text
http://localhost:8000
```

## 安全说明

这个 GitHub 版本已经移除硬编码数据库密码、钉钉 access token 和真实负责人手机号。

上传公开仓库前，仍建议检查：

```bash
grep -RInE 'password|access_token|secret|token|[0-9]{11}' .
```

配置里的 `manager: 13800000000` 是示例手机号，请按实际环境替换。

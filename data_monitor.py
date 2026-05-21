#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
按 YAML 配置做数据入库监控，并通过钉钉机器人发送告警。

监控范围：
1) price_prediction_bias_config.yaml
   - 解析 `省份_日前|实时_24|96`
   - 按 D-n + 模型名检查 price_forecast_hourly/price_forecast_quarterly 入库完整性
2) insert_day_ahead_strategy_profit.yaml
   - 按 DELTA + 用电侧/发电侧策略名检查 day_ahead_strategy_coef_hourly/quarterly 是否有记录
3) monitor_data.yaml
   - 按 `start_at ~ deadline` 时窗检查各工作流监控表是否在截止前更新
"""

from __future__ import annotations

import argparse
import base64
from collections import defaultdict
import hmac
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote_plus

import pymysql
import requests
import yaml

try:
    from zoneinfo import ZoneInfo
except Exception:  # pragma: no cover
    ZoneInfo = None


ROOT = Path(__file__).resolve().parent
DEFAULT_PRICE_CFG = ROOT / "price_prediction_bias_config.yaml"
DEFAULT_PROFIT_CFG = ROOT / "insert_day_ahead_strategy_profit.yaml"
DEFAULT_WORKFLOW_CFG = ROOT / "monitor_data.yaml"
DEFAULT_STATE_FILE = Path("/tmp/dingding_monitor_state.json")
DEFAULT_DASHBOARD_STATE_FILE = Path("/tmp/data_monitor_dashboard_status.json")
DEFAULT_CHECK_WINDOW_MINUTES = 15
DEFAULT_DING_WEBHOOK = os.getenv("DING_WEBHOOK", "")

# 复用仓库里已有监控脚本的库地址
DEFAULT_DB = {
    "host": os.getenv("DB_HOST", "127.0.0.1"),
    "port": int(os.getenv("DB_PORT", "3306")),
    "user": os.getenv("DB_USER", ""),
    "password": os.getenv("DB_PASSWORD", ""),
    "database": os.getenv("DB_NAME", ""),
    "charset": "utf8mb4",
    "connect_timeout": 10,
}

FORECAST_TYPE_MAP = {"日前": 1, "实时": 2}
PRICE_TABLE_BY_POINTS = {24: "price_forecast_hourly", 96: "price_forecast_quarterly"}
PROFIT_TABLE_CANDIDATES = [
    "day_ahead_strategy_coef_hourly",
    "day_ahead_strategy_coef_quarterly",
]

PROVINCE_ALIAS = {
    "山西": "山西省",
    "福建": "福建省",
    "山东": "山东省",
    "甘肃": "甘肃省",
    "安徽": "安徽省",
    "陕西": "陕西省",
    "湖北": "湖北省",
    "辽宁": "辽宁省",
    "海南": "海南省",
    "云南": "云南省",
    "广东": "广东省",
    "黑龙江": "黑龙江省",
    "江西": "江西省",
    "苏南": "苏南",
    "苏北": "苏北",
    "冀南": "冀南",
}

PRICE_KEY_PATTERN = re.compile(r"^(.+?)_(日前|实时)_(24|96)$")
D_KEY_PATTERN = re.compile(r"^D-(\d+)$")
WEEKDAY_NAME_MAP = {
    "mon": 0,
    "monday": 0,
    "周一": 0,
    "星期一": 0,
    "周1": 0,
    "星期1": 0,
    "tue": 1,
    "tues": 1,
    "tuesday": 1,
    "周二": 1,
    "星期二": 1,
    "周2": 1,
    "星期2": 1,
    "wed": 2,
    "wednesday": 2,
    "周三": 2,
    "星期三": 2,
    "周3": 2,
    "星期3": 2,
    "thu": 3,
    "thur": 3,
    "thurs": 3,
    "thursday": 3,
    "周四": 3,
    "星期四": 3,
    "周4": 3,
    "星期4": 3,
    "fri": 4,
    "friday": 4,
    "周五": 4,
    "星期五": 4,
    "周5": 4,
    "星期5": 4,
    "sat": 5,
    "saturday": 5,
    "周六": 5,
    "星期六": 5,
    "周6": 5,
    "星期6": 5,
    "sun": 6,
    "sunday": 6,
    "周日": 6,
    "星期日": 6,
    "周天": 6,
    "星期天": 6,
    "周7": 6,
    "星期7": 6,
}


@dataclass
class AlertItem:
    key: str
    line: str
    phones: List[str]
    meta: Optional[Dict[str, Any]] = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="YAML 配置驱动的钉钉告警监控")
    parser.add_argument("--price-config", default=str(DEFAULT_PRICE_CFG), help="价格预测监控 YAML")
    parser.add_argument("--profit-config", default=str(DEFAULT_PROFIT_CFG), help="策略系数监控 YAML")
    parser.add_argument("--workflow-config", default=str(DEFAULT_WORKFLOW_CFG), help="工作流时窗监控 YAML")
    parser.add_argument("--db-host", default=DEFAULT_DB["host"])
    parser.add_argument("--db-port", type=int, default=DEFAULT_DB["port"])
    parser.add_argument("--db-user", default=DEFAULT_DB["user"])
    parser.add_argument("--db-password", default=DEFAULT_DB["password"])
    parser.add_argument("--db-name", default=DEFAULT_DB["database"])
    parser.add_argument("--ding-webhook", default=DEFAULT_DING_WEBHOOK, help="钉钉机器人 webhook")
    parser.add_argument("--ding-secret", default=os.getenv("DING_SECRET", ""), help="钉钉机器人加签 secret（可选）")
    parser.add_argument("--state-file", default=str(DEFAULT_STATE_FILE))
    parser.add_argument("--dashboard-state-file", default=str(DEFAULT_DASHBOARD_STATE_FILE), help="看板状态 JSON 文件")
    parser.add_argument("--disable-dashboard-status", action="store_true", help="不写入看板状态文件")
    parser.add_argument("--disable-dedupe", action="store_true", help="禁用按天去重")
    parser.add_argument("--skip-time-window", action="store_true", help="忽略 check_time，立刻检查")
    parser.add_argument(
        "--check-window-minutes",
        type=int,
        default=DEFAULT_CHECK_WINDOW_MINUTES,
        help="check_time 生效窗口分钟数，默认 15（窗口为 [check_time, check_time+N)）",
    )
    parser.add_argument("--disable-workflow-monitor", action="store_true", help="关闭 monitor_data.yaml 监控")
    parser.add_argument(
        "--workflow-respect-window",
        action="store_true",
        help="workflow 也要求命中 check_time 窗口才检查（默认关闭，仍按 deadline 逻辑）",
    )
    parser.add_argument("--dry-run", action="store_true", help="只打印告警内容，不发送钉钉")
    parser.add_argument("--now", default="", help="指定当前时间，格式：YYYY-mm-dd HH:MM[:SS]")
    return parser.parse_args()


def parse_now(now_str: str) -> datetime:
    if now_str:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
            try:
                return datetime.strptime(now_str, fmt)
            except ValueError:
                continue
        raise ValueError("--now 格式错误，示例：2026-02-07 10:15:00")
    if ZoneInfo is None:
        return datetime.now()
    return datetime.now(ZoneInfo("Asia/Shanghai")).replace(tzinfo=None)


def load_yaml_file(path: Path) -> Dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"配置文件不存在: {path}")
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"配置文件格式错误（顶层应为 dict）: {path}")
    return data


def parse_check_time(value: Any) -> Optional[datetime.time]:
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        total_minutes = int(value)
        if 0 <= total_minutes < 24 * 60:
            hour, minute = divmod(total_minutes, 60)
            return datetime.strptime(f"{hour:02d}:{minute:02d}", "%H:%M").time()
    text = str(value).strip()
    if not text:
        return None
    for fmt in ("%H:%M:%S", "%H:%M"):
        try:
            return datetime.strptime(text, fmt).time()
        except ValueError:
            continue
    return None


def parse_hm_to_datetime(today: datetime, value: Any) -> Optional[datetime]:
    t = parse_check_time(value)
    if t is None:
        return None
    return today.replace(hour=t.hour, minute=t.minute, second=t.second, microsecond=0)


def safe_to_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def fmt_ts(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def fmt_date(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    text = str(value).strip()
    if not text:
        return "-"
    dt = safe_to_datetime(text)
    if dt is not None:
        return dt.strftime("%Y-%m-%d")
    if len(text) >= 10:
        return text[:10]
    return text


def stringify_id(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, (list, tuple, set)):
        parts = [str(x).strip() for x in value if str(x).strip()]
        return ",".join(parts) if parts else "-"
    text = str(value).strip()
    return text or "-"


def infer_prediction_type(name: str, table: str) -> str:
    table_text = str(table).strip().lower()
    name_text = str(name).strip()
    if "strategy" in table_text:
        return "策略"
    if "price" in table_text:
        return "价格预测"
    if "power" in table_text:
        if "风" in name_text:
            return "风电功率预测"
        if "光" in name_text:
            return "光电功率预测"
        if "水" in name_text:
            return "水电功率预测"
        if "新能源" in name_text:
            return "新能源功率预测"
        return "功率预测"
    if "load" in table_text:
        return "负荷预测"
    return "数据监控"


def should_check(
    section: Dict[str, Any],
    now: datetime,
    skip_time_window: bool,
    check_window_minutes: int,
) -> bool:
    if skip_time_window:
        return True
    t = parse_check_time(section.get("check_time"))
    if t is None:
        return False
    start_dt = now.replace(hour=t.hour, minute=t.minute, second=t.second, microsecond=0)
    # For price/profit checks we run on a schedule and dedupe alerts by day.
    # Once the configured check_time has passed, keep the task eligible for the
    # rest of the day so slight scheduler drift does not miss the alert window.
    return now >= start_dt


def parse_weekday_values(value: Any) -> Optional[Set[int]]:
    if value is None or value == "":
        return None
    raw_items = value if isinstance(value, (list, tuple, set)) else [value]
    weekdays: Set[int] = set()
    for item in raw_items:
        if isinstance(item, int):
            if 0 <= item <= 6:
                weekdays.add(item)
                continue
            if 1 <= item <= 7:
                weekdays.add((item - 1) % 7)
                continue
        text = str(item).strip().lower()
        if not text:
            continue
        if text in WEEKDAY_NAME_MAP:
            weekdays.add(WEEKDAY_NAME_MAP[text])
    return weekdays or set()


def resolve_price_sections(section: Dict[str, Any], now: datetime) -> List[Dict[str, Any]]:
    schedules = section.get("schedules")
    if not isinstance(schedules, list):
        return [section]
    resolved: List[Dict[str, Any]] = []
    base_manager = section.get("manager")
    base_check_time = section.get("check_time")
    for item in schedules:
        if not isinstance(item, dict):
            continue
        weekdays = parse_weekday_values(item.get("weekdays"))
        if weekdays is not None and now.weekday() not in weekdays:
            continue
        merged = dict(item)
        if "manager" not in merged:
            merged["manager"] = base_manager
        if "check_time" not in merged:
            merged["check_time"] = base_check_time
        resolved.append(merged)
    return resolved


def extract_phones(value: Any) -> List[str]:
    if value is None:
        return []
    text = str(value)
    phones = re.findall(r"\d{11}", text)
    seen: Set[str] = set()
    out: List[str] = []
    for p in phones:
        if p not in seen:
            seen.add(p)
            out.append(p)
    return out


def uniq_keep_order(values: Sequence[str]) -> List[str]:
    seen: Set[str] = set()
    out: List[str] = []
    for v in values:
        if v and v not in seen:
            seen.add(v)
            out.append(v)
    return out


def province_name_candidates(raw_name: str) -> List[str]:
    raw = str(raw_name).strip()
    if not raw:
        return []
    names = [raw]
    if raw in PROVINCE_ALIAS:
        names.append(PROVINCE_ALIAS[raw])
    if raw.endswith("省"):
        names.append(raw[:-1])
    else:
        names.append(raw + "省")
    if raw.endswith("网"):
        names.append("河北南网")
    return uniq_keep_order(names)


class DbClient:
    def __init__(self, conn: pymysql.connections.Connection):
        self.conn = conn
        self._table_columns: Dict[str, Set[str]] = {}
        self._table_exists: Dict[str, bool] = {}
        self._province_cache: Dict[str, Optional[int]] = {}
        self._alg_cache: Dict[str, Optional[int]] = {}
        self._strategy_cache: Dict[Tuple[str, Optional[int]], Optional[int]] = {}

    def table_columns(self, table: str) -> Set[str]:
        if table in self._table_columns:
            return self._table_columns[table]
        try:
            with self.conn.cursor() as cur:
                cur.execute(f"SHOW COLUMNS FROM {table}")
                cols = {row["Field"] for row in cur.fetchall()}
                self._table_columns[table] = cols
                self._table_exists[table] = True
                return cols
        except Exception:
            self._table_columns[table] = set()
            self._table_exists[table] = False
            return set()

    def table_exists(self, table: str) -> bool:
        if table not in self._table_exists:
            self.table_columns(table)
        return self._table_exists.get(table, False)

    def _get_id_by_name(
        self,
        table_candidates: Sequence[str],
        name_col_candidates: Sequence[str],
        id_col_candidates: Sequence[str],
        name_value: str,
        extra_equal: Optional[Dict[str, Any]] = None,
    ) -> Optional[int]:
        for table in table_candidates:
            cols = self.table_columns(table)
            if not cols:
                continue
            name_col = next((c for c in name_col_candidates if c in cols), None)
            id_col = next((c for c in id_col_candidates if c in cols), None)
            if not name_col or not id_col:
                continue
            where = [f"{name_col}=%s"]
            params: List[Any] = [name_value]
            if "deleted" in cols:
                where.append("deleted=0")
            if extra_equal:
                for k, v in extra_equal.items():
                    if k in cols and v is not None:
                        where.append(f"{k}=%s")
                        params.append(v)
            sql = f"SELECT {id_col} AS id FROM {table} WHERE {' AND '.join(where)} ORDER BY {id_col} DESC LIMIT 1"
            with self.conn.cursor() as cur:
                cur.execute(sql, params)
                row = cur.fetchone()
                if row and row.get("id") is not None:
                    return int(row["id"])
        return None

    def get_province_id(self, province_name: str) -> Optional[int]:
        if province_name in self._province_cache:
            return self._province_cache[province_name]
        for cand in province_name_candidates(province_name):
            pid = self._get_id_by_name(
                table_candidates=["province", "t_province"],
                name_col_candidates=["province", "name", "province_name"],
                id_col_candidates=["id", "province_id"],
                name_value=cand,
            )
            if pid is not None:
                self._province_cache[province_name] = pid
                return pid
        self._province_cache[province_name] = None
        return None

    def get_alg_id(self, alg_name: str) -> Optional[int]:
        if alg_name in self._alg_cache:
            return self._alg_cache[alg_name]
        aid = self._get_id_by_name(
            table_candidates=["algorithm", "t_algorithm"],
            name_col_candidates=["name", "alg_name"],
            id_col_candidates=["id", "alg_id"],
            name_value=alg_name,
        )
        self._alg_cache[alg_name] = aid
        return aid

    def get_strategy_id(self, strategy_name: str, province_id: Optional[int]) -> Optional[int]:
        cache_key = (strategy_name, province_id)
        if cache_key in self._strategy_cache:
            return self._strategy_cache[cache_key]
        sid = self._get_id_by_name(
            table_candidates=["day_ahead_strategy", "t_day_ahead_strategy"],
            name_col_candidates=["name", "strategy_name"],
            id_col_candidates=["id", "strategy_id"],
            name_value=strategy_name,
            extra_equal={"province_id": province_id},
        )
        if sid is None:
            sid = self._get_id_by_name(
                table_candidates=["day_ahead_strategy", "t_day_ahead_strategy"],
                name_col_candidates=["name", "strategy_name"],
                id_col_candidates=["id", "strategy_id"],
                name_value=strategy_name,
            )
        self._strategy_cache[cache_key] = sid
        return sid

    def count_rows(
        self,
        table: str,
        eq_filters: Dict[str, Any],
        expected_time_col: Optional[str] = None,
    ) -> Tuple[int, Any]:
        cols = self.table_columns(table)
        if not cols:
            return 0, None
        where: List[str] = []
        params: List[Any] = []
        for k, v in eq_filters.items():
            if k in cols:
                if isinstance(v, (list, tuple, set)):
                    values = [x for x in v if x is not None]
                    if not values:
                        continue
                    placeholders = ",".join(["%s"] * len(values))
                    where.append(f"{k} IN ({placeholders})")
                    params.extend(values)
                else:
                    where.append(f"{k}=%s")
                    params.append(v)
        if "deleted" in cols:
            where.append("deleted=0")
        if not where:
            return 0, None
        time_col = expected_time_col if expected_time_col in cols else None
        if time_col is None and "update_time" in cols:
            time_col = "update_time"
        if time_col is None and "created_at" in cols:
            time_col = "created_at"
        select_time = f", MAX({time_col}) AS latest" if time_col else ""
        sql = f"SELECT COUNT(1) AS cnt{select_time} FROM {table} WHERE {' AND '.join(where)}"
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone() or {}
        cnt = int(row.get("cnt", 0))
        latest = row.get("latest")
        return cnt, latest

    def get_latest_record(
        self,
        table: str,
        eq_filters: Dict[str, Any],
        fields: Sequence[str],
        expected_time_col: Optional[str] = None,
    ) -> Dict[str, Any]:
        cols = self.table_columns(table)
        if not cols:
            return {}
        where: List[str] = []
        params: List[Any] = []
        for k, v in eq_filters.items():
            if k in cols:
                if isinstance(v, (list, tuple, set)):
                    values = [x for x in v if x is not None]
                    if not values:
                        continue
                    placeholders = ",".join(["%s"] * len(values))
                    where.append(f"{k} IN ({placeholders})")
                    params.extend(values)
                else:
                    where.append(f"{k}=%s")
                    params.append(v)
        if "deleted" in cols:
            where.append("deleted=0")
        if not where:
            return {}
        time_col = expected_time_col if expected_time_col in cols else None
        if time_col is None and "update_time" in cols:
            time_col = "update_time"
        if time_col is None and "created_at" in cols:
            time_col = "created_at"
        select_cols = [c for c in fields if c in cols]
        if time_col and time_col not in select_cols:
            select_cols.append(time_col)
        if not select_cols:
            return {}
        order_cols: List[str] = []
        if time_col:
            order_cols.append(f"{time_col} DESC")
        if "id" in cols:
            order_cols.append("id DESC")
        sql = (
            f"SELECT {', '.join(select_cols)} FROM {table} "
            f"WHERE {' AND '.join(where)} "
            f"ORDER BY {', '.join(order_cols) if order_cols else '1'} LIMIT 1"
        )
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone() or {}
        return row


def check_price_config(
    db: DbClient,
    config: Dict[str, Any],
    now: datetime,
    skip_time_window: bool,
    check_window_minutes: int,
) -> List[AlertItem]:
    alerts: List[AlertItem] = []
    today = now.date()
    forecast_date = today.strftime("%Y-%m-%d")

    for group_key, section in config.items():
        if not isinstance(section, dict):
            continue
        m = PRICE_KEY_PATTERN.match(str(group_key).strip())
        if not m:
            manager_phones = extract_phones(section.get("manager"))
            alerts.append(
                AlertItem(
                    key=f"price|parse|{group_key}|{forecast_date}",
                    line=f"[价格配置异常] {group_key} 格式错误（应为 省份_日前/实时_24/96）",
                    phones=manager_phones,
                )
            )
            continue
        province_name, forecast_cn, points_text = m.groups()
        points = int(points_text)
        table = PRICE_TABLE_BY_POINTS[points]
        if not db.table_exists(table):
            manager_phones = extract_phones(section.get("manager"))
            alerts.append(
                AlertItem(
                    key=f"price|table_missing|{table}|{forecast_date}",
                    line=f"[价格监控异常] 表不存在：{table}",
                    phones=manager_phones,
                )
            )
            continue
        province_id = db.get_province_id(province_name)
        if province_id is None:
            manager_phones = extract_phones(section.get("manager"))
            alerts.append(
                AlertItem(
                    key=f"price|province_missing|{province_name}|{forecast_date}",
                    line=f"[价格监控异常] 省份未找到：{province_name}（group={group_key}）",
                    phones=manager_phones,
                )
            )
            continue

        forecast_type = FORECAST_TYPE_MAP[forecast_cn]

        active_sections = resolve_price_sections(section, now)
        for active_section in active_sections:
            if not should_check(active_section, now, skip_time_window, check_window_minutes):
                continue
            manager_phones = extract_phones(active_section.get("manager"))
            d_items: List[Tuple[int, str]] = []
            for k, v in active_section.items():
                if not isinstance(v, str):
                    continue
                dm = D_KEY_PATTERN.match(str(k).strip())
                if dm and v.strip():
                    d_items.append((int(dm.group(1)), v.strip()))
            d_items.sort(key=lambda x: x[0])

            for d_idx, alg_name in d_items:
                info_date = (today + timedelta(days=d_idx)).strftime("%Y-%m-%d")
                alg_id = db.get_alg_id(alg_name)
                if alg_id is None:
                    alerts.append(
                        AlertItem(
                            key=f"price|alg_missing|{group_key}|{alg_name}|{info_date}",
                            line=f"[价格缺失] {group_key} D-{d_idx} 模型不存在：{alg_name}",
                            phones=manager_phones,
                            meta={
                                "title": "【价格缺失】",
                                "province": province_name,
                                "prediction_type": "价格预测",
                                "alg_name": alg_name,
                                "alg_id": None,
                                "forecast_date": forecast_date,
                                "info_date": info_date,
                            },
                        )
                    )
                    continue
                cnt, latest = db.count_rows(
                    table=table,
                    eq_filters={
                        "alg_id": alg_id,
                        "province_id": province_id,
                        "forecast_type": forecast_type,
                        "info_date": info_date,
                        "forecast_date": forecast_date,
                    },
                    expected_time_col="update_time",
                )
                if cnt < points:
                    alerts.append(
                        AlertItem(
                            key=f"price|missing|{group_key}|{alg_name}|{info_date}",
                            line=(
                                f"[价格缺失] {group_key} D-{d_idx} {alg_name} info_date={info_date} "
                                f"forecast_date={forecast_date} rows={cnt}/{points}"
                                + (f" latest={fmt_ts(latest)}" if latest is not None else "")
                            ),
                            phones=manager_phones,
                            meta={
                                "title": "【价格缺失】",
                                "province": province_name,
                                "prediction_type": "价格预测",
                                "alg_name": alg_name,
                                "alg_id": alg_id,
                                "forecast_date": forecast_date,
                                "info_date": info_date,
                            },
                        )
                    )
    return alerts


def check_profit_config(
    db: DbClient,
    config: Dict[str, Any],
    now: datetime,
    skip_time_window: bool,
    check_window_minutes: int,
) -> List[AlertItem]:
    alerts: List[AlertItem] = []
    today = now.date()
    available_profit_tables = [t for t in PROFIT_TABLE_CANDIDATES if db.table_exists(t)]

    def parse_delta_values(value: Any, default: int = 1) -> List[int]:
        if value is None or value == "":
            return [default]
        if isinstance(value, (list, tuple, set)):
            out: List[int] = []
            for x in value:
                try:
                    out.append(int(x))
                except Exception:
                    continue
            return out or [default]
        try:
            return [int(value)]
        except Exception:
            return [default]

    for province_name, section in config.items():
        if not isinstance(section, dict):
            continue
        manager_phones = extract_phones(section.get("manager"))
        province_id = db.get_province_id(str(province_name))

        for side_key in ("用电侧", "发电侧"):
            side_check_time = section.get(f"{side_key}_check_time", section.get("check_time"))
            if not should_check(
                {"check_time": side_check_time},
                now,
                skip_time_window,
                check_window_minutes,
            ):
                continue
            strategy_name = str(section.get(side_key, "")).strip()
            if not strategy_name:
                continue
            delta_raw = section.get(f"{side_key}_DELTA", section.get("DELTA", 1))
            deltas = parse_delta_values(delta_raw, default=1)
            strategy_id = db.get_strategy_id(strategy_name, province_id)
            if strategy_id is None:
                alerts.append(
                    AlertItem(
                        key=f"profit|strategy_missing|{province_name}|{strategy_name}|{today}",
                        line=f"[策略缺失] {province_name} {side_key} 策略不存在：{strategy_name}",
                        phones=manager_phones,
                        meta={
                            "title": "【策略缺失】",
                            "province": province_name,
                            "prediction_type": "策略",
                            "alg_name": strategy_name,
                            "alg_id": None,
                            "forecast_date": today.strftime("%Y-%m-%d"),
                            "info_date": "-",
                        },
                    )
                )
                continue
            if not available_profit_tables:
                alerts.append(
                    AlertItem(
                        key=f"profit|table_missing|{province_name}|{strategy_name}|{today}",
                        line=f"[策略监控异常] 未找到可用策略系数表：{','.join(PROFIT_TABLE_CANDIDATES)}",
                        phones=manager_phones,
                    )
                )
                continue

            found = False
            for delta in deltas:
                info_date = (today + timedelta(days=delta)).strftime("%Y-%m-%d")
                total = 0
                for table in available_profit_tables:
                    cnt, _ = db.count_rows(
                        table=table,
                        eq_filters={"strategy_id": strategy_id, "info_date": info_date},
                        expected_time_col="update_time",
                    )
                    total += cnt
                if total > 0:
                    found = True
                    break
            if not found:
                delta_text = ",".join(str(d) for d in deltas)
                alerts.append(
                    AlertItem(
                        key=f"profit|missing|{province_name}|{strategy_name}|{today}|{delta_text}",
                        line=(
                            f"[策略缺失] {province_name} {side_key} {strategy_name} "
                            f"DELTA={delta_text} 未入库（tables={','.join(available_profit_tables)}）"
                        ),
                        phones=manager_phones,
                        meta={
                            "title": "【策略缺失】",
                            "province": province_name,
                            "prediction_type": "策略",
                            "alg_name": strategy_name,
                            "alg_id": strategy_id,
                            "forecast_date": today.strftime("%Y-%m-%d"),
                            "info_date": ",".join(
                                (today + timedelta(days=d)).strftime("%Y-%m-%d") for d in deltas
                            ),
                        },
                    )
                )
    return alerts


def collect_province_phone_map(price_cfg: Dict[str, Any], profit_cfg: Dict[str, Any]) -> Dict[str, List[str]]:
    mapping: Dict[str, List[str]] = {}
    for group_key, section in price_cfg.items():
        if not isinstance(section, dict):
            continue
        m = PRICE_KEY_PATTERN.match(str(group_key).strip())
        if not m:
            continue
        province_name = m.group(1)
        phones = extract_phones(section.get("manager"))
        if not phones:
            continue
        for cand in province_name_candidates(province_name):
            old = mapping.get(cand, [])
            mapping[cand] = uniq_keep_order(old + phones)

    for province_name, section in profit_cfg.items():
        if not isinstance(section, dict):
            continue
        phones = extract_phones(section.get("manager"))
        if not phones:
            continue
        for cand in province_name_candidates(str(province_name)):
            old = mapping.get(cand, [])
            mapping[cand] = uniq_keep_order(old + phones)
    return mapping


def collect_all_phones(
    price_cfg: Dict[str, Any],
    profit_cfg: Dict[str, Any],
    workflow_cfg: Dict[str, Any],
) -> List[str]:
    phones: List[str] = []
    for _, section in price_cfg.items():
        if isinstance(section, dict):
            phones.extend(extract_phones(section.get("manager")))
    for _, section in profit_cfg.items():
        if isinstance(section, dict):
            phones.extend(extract_phones(section.get("manager")))
    for task in resolve_workflow_section(workflow_cfg):
        phones.extend(extract_phones(task.get("manager")))
    return uniq_keep_order(phones)


def run_preflight_checks(
    db: DbClient,
    price_cfg: Dict[str, Any],
    profit_cfg: Dict[str, Any],
    workflow_cfg: Dict[str, Any],
    now: datetime,
) -> List[AlertItem]:
    """配置健康检查。若失败，应短路后续数据检查，避免误报刷屏。"""
    alerts: List[AlertItem] = []
    run_date = now.strftime("%Y-%m-%d")
    all_phones = collect_all_phones(price_cfg, profit_cfg, workflow_cfg)

    # 数据库连通性检查
    try:
        with db.conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok")
            cur.fetchone()
    except Exception as e:
        alerts.append(
            AlertItem(
                key=f"cfg|preflight|db|{run_date}",
                line=f"[系统配置异常] 数据库连通性检查失败: {type(e).__name__}: {e}",
                phones=all_phones,
            )
        )
        return alerts

    required_tables = sorted(set(PRICE_TABLE_BY_POINTS.values()))
    missing_required_tables = [t for t in required_tables if not db.table_exists(t)]
    if missing_required_tables:
        alerts.append(
            AlertItem(
                key=f"cfg|preflight|tables|{run_date}",
                line=(
                    "[系统配置异常] 监控依赖表缺失："
                    + ",".join(missing_required_tables)
                    + "；已跳过业务数据告警检查。"
                ),
                phones=all_phones,
            )
        )

    available_profit_tables = [t for t in PROFIT_TABLE_CANDIDATES if db.table_exists(t)]
    if not available_profit_tables:
        alerts.append(
            AlertItem(
                key=f"cfg|preflight|profit_tables|{run_date}",
                line=(
                    "[系统配置异常] 未找到可用策略系数表："
                    + ",".join(PROFIT_TABLE_CANDIDATES)
                    + "；已跳过业务数据告警检查。"
                ),
                phones=all_phones,
            )
        )

    return alerts


def resolve_workflow_section(data: Dict[str, Any]) -> List[Dict[str, Any]]:
    tasks = data.get("tasks", data)
    if isinstance(tasks, list):
        return [x for x in tasks if isinstance(x, dict)]
    return []


def build_today_check_progress(
    price_cfg: Dict[str, Any],
    profit_cfg: Dict[str, Any],
    workflow_cfg: Dict[str, Any],
    now: datetime,
    skip_time_window: bool = False,
    workflow_respect_window: bool = False,
) -> Dict[str, Any]:
    """Count today's planned checks from YAML only; no database access."""
    progress = {
        "total_scheduled_today": 0,
        "pending_today": 0,
        "due_or_checked_today": 0,
        "unscheduled_today": 0,
    }

    def add_count(count: int, check_at: Optional[datetime]) -> None:
        if count <= 0:
            return
        progress["total_scheduled_today"] += count
        if skip_time_window:
            progress["due_or_checked_today"] += count
        elif check_at is None:
            progress["unscheduled_today"] += count
        elif check_at > now:
            progress["pending_today"] += count
        else:
            progress["due_or_checked_today"] += count

    for _, section in price_cfg.items():
        if not isinstance(section, dict):
            continue
        for active_section in resolve_price_sections(section, now):
            d_count = 0
            for k, v in active_section.items():
                if D_KEY_PATTERN.match(str(k).strip()) and str(v).strip():
                    d_count += 1
            add_count(d_count, parse_hm_to_datetime(now, active_section.get("check_time")))

    for _, section in profit_cfg.items():
        if not isinstance(section, dict):
            continue
        for side in ("用电侧", "发电侧"):
            if not str(section.get(side) or "").strip():
                continue
            check_value = section.get(f"{side}_check_time", section.get("check_time"))
            add_count(1, parse_hm_to_datetime(now, check_value))

    for task in resolve_workflow_section(workflow_cfg):
        deadline = parse_hm_to_datetime(now, task.get("deadline"))
        start_at = parse_hm_to_datetime(now, task.get("start_at"))
        check_at = deadline
        if start_at is not None and now < start_at:
            check_at = start_at
        add_count(1, check_at)

    return progress


def should_check_workflow_task(
    task: Dict[str, Any],
    now: datetime,
    skip_time_window: bool,
    check_window_minutes: int,
) -> bool:
    if skip_time_window:
        return True
    deadline = parse_hm_to_datetime(now, task.get("deadline"))
    if deadline is None:
        return False
    start_at = parse_hm_to_datetime(now, task.get("start_at")) or now.replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    if now < start_at:
        return False
    # 工作流类告警只在 deadline 后的短窗口内检查，避免全天反复触发历史超时项
    window_end = deadline + timedelta(minutes=max(0, check_window_minutes))
    return deadline <= now < window_end


def get_task_phones(task: Dict[str, Any], province_phone_map: Dict[str, List[str]]) -> List[str]:
    phones = extract_phones(task.get("manager"))
    if phones:
        return phones
    province = str(task.get("province", "")).strip()
    if not province:
        return []
    out: List[str] = []
    for cand in province_name_candidates(province):
        out.extend(province_phone_map.get(cand, []))
    return uniq_keep_order(out)


def check_workflow_config(
    db: DbClient,
    config: Dict[str, Any],
    now: datetime,
    skip_time_window: bool,
    province_phone_map: Dict[str, List[str]],
    workflow_respect_window: bool,
    check_window_minutes: int,
) -> List[AlertItem]:
    alerts: List[AlertItem] = []
    tasks = resolve_workflow_section(config)
    if not tasks:
        return alerts

    for task in tasks:
        if workflow_respect_window and not should_check(
            section=task,
            now=now,
            skip_time_window=skip_time_window,
            check_window_minutes=check_window_minutes,
        ):
            continue
        if not should_check_workflow_task(task, now, skip_time_window, check_window_minutes):
            continue
        name = str(task.get("name", "")).strip() or "未命名检查项"
        table = str(task.get("table", "")).strip()
        province_name = str(task.get("province", "")).strip()
        phones = get_task_phones(task, province_phone_map)
        manager_phones = extract_phones(task.get("manager"))
        fallback_phones: List[str] = []
        if not manager_phones and province_name:
            for cand in province_name_candidates(province_name):
                fallback_phones.extend(province_phone_map.get(cand, []))
            fallback_phones = uniq_keep_order(fallback_phones)
        deadline_dt = parse_hm_to_datetime(now, task.get("deadline"))
        start_dt = parse_hm_to_datetime(now, task.get("start_at"))

        if not table:
            alerts.append(
                AlertItem(
                    key=f"wf|cfg|{name}|{name}|{now.date()}",
                    line=f"[数据监控配置异常] {name} 缺少 table",
                    phones=phones,
                )
            )
            continue
        if not db.table_exists(table):
            alerts.append(
                AlertItem(
                    key=f"wf|table_missing|{name}|{name}|{table}|{now.date()}",
                    line=f"[数据监控异常] {name} 表不存在: {table}",
                    phones=phones,
                )
            )
            continue
        if deadline_dt is None:
            alerts.append(
                AlertItem(
                    key=f"wf|deadline_missing|{name}|{name}|{now.date()}",
                    line=f"[数据监控配置异常] {name} 缺少 deadline",
                    phones=phones,
                )
            )
            continue

        filters: Dict[str, Any] = {}
        alert_alg_name: Optional[str] = None
        alert_alg_id: Any = None
        extra_filters = task.get("filters")
        if isinstance(extra_filters, dict):
            filters.update(extra_filters)

        province_id: Optional[int] = None
        if province_name:
            province_id = db.get_province_id(province_name)
            if province_id is not None:
                filters["province_id"] = province_id
            else:
                alerts.append(
                    AlertItem(
                        key=f"wf|province_missing|{name}|{name}|{province_name}|{now.date()}",
                        line=f"[数据监控配置异常] {name} 省份未找到: {province_name}",
                        phones=phones,
                    )
                )
                continue

        if "strategy_id" not in filters:
            if task.get("strategy_id") is not None:
                filters["strategy_id"] = task.get("strategy_id")
                alert_alg_id = task.get("strategy_id")
            elif task.get("strategy_name"):
                strategy_name = str(task.get("strategy_name")).strip()
                alert_alg_name = strategy_name
                sid = db.get_strategy_id(strategy_name, province_id)
                if sid is None:
                    alerts.append(
                        AlertItem(
                            key=f"wf|strategy_missing|{name}|{name}|{task.get('strategy_name')}|{now.date()}",
                            line=f"[数据监控配置异常] {name} 策略未找到: {task.get('strategy_name')}",
                            phones=phones,
                        )
                    )
                    continue
                filters["strategy_id"] = sid
                alert_alg_id = sid

        if "alg_id" not in filters:
            if task.get("alg_id") is not None:
                filters["alg_id"] = task.get("alg_id")
                alert_alg_id = task.get("alg_id")
            elif task.get("alg_ids") is not None:
                filters["alg_id"] = task.get("alg_ids")
                alert_alg_id = task.get("alg_ids")
            elif task.get("alg_name"):
                alg_name = str(task.get("alg_name")).strip()
                alert_alg_name = alg_name
                aid = db.get_alg_id(alg_name)
                if aid is not None:
                    filters["alg_id"] = aid
                    alert_alg_id = aid
                elif "strategy_id" not in filters:
                    sid = db.get_strategy_id(alg_name, province_id)
                    if sid is not None:
                        filters["strategy_id"] = sid
                        alert_alg_id = sid
                    else:
                        alerts.append(
                            AlertItem(
                                key=f"wf|alg_missing|{name}|{name}|{alg_name}|{now.date()}",
                                line=f"[数据监控配置异常] {name} 算法未找到: {alg_name}",
                                phones=phones,
                            )
                        )
                        continue

        if alert_alg_name is None:
            alert_alg_name = name

        if "info_date" not in filters and task.get("info_date_offset") is not None:
            try:
                info_date_offset = int(task.get("info_date_offset"))
                filters["info_date"] = (now.date() + timedelta(days=info_date_offset)).strftime("%Y-%m-%d")
            except Exception:
                pass

        min_rows = int(task.get("min_rows", 1))
        time_col = str(task.get("time_col", "update_time"))
        cnt, latest = db.count_rows(
            table=table,
            eq_filters=filters,
            expected_time_col=time_col,
        )
        latest_dt = safe_to_datetime(latest)
        latest_record = db.get_latest_record(
            table=table,
            eq_filters=filters,
            fields=["forecast_date", "info_date", "alg_id", "strategy_id"],
            expected_time_col=time_col,
        )
        latest_forecast_date = latest_record.get("forecast_date")
        latest_info_date = latest_record.get("info_date")
        if alert_alg_id is None:
            alert_alg_id = latest_record.get("alg_id") or latest_record.get("strategy_id")
        # 语义：截止前完成更新即可，不要求 latest >= deadline
        # 若配置了 start_at，则要求 latest 至少晚于 start_at，防止拿到旧更新误判成功
        expected_since = start_dt or now.replace(hour=0, minute=0, second=0, microsecond=0)
        ok = cnt >= min_rows and latest_dt is not None and latest_dt >= expected_since
        if not ok:
            alerts.append(
                AlertItem(
                    key=f"wf|missing|{name}|{name}|{table}|{now.date()}",
                    line=(
                        f"[数据更新异常] {name} table={table} "
                        f"window={fmt_ts(start_dt) if start_dt else '-'}~{fmt_ts(deadline_dt)} "
                        f"latest={fmt_ts(latest)} rows={cnt} expected_since={fmt_ts(expected_since)}"
                    ),
                    phones=phones,
                    meta={
                        "title": "【数据更新异常】",
                        "prediction_type": infer_prediction_type(name, table),
                        "alg_name": alert_alg_name,
                        "alg_id": alert_alg_id,
                        "forecast_date": latest_forecast_date,
                        "info_date": latest_info_date,
                        "alert_type": "workflow_timeout",
                        "province": province_name or None,
                        "table": table or None,
                        "window_start": fmt_ts(start_dt) if start_dt else "-",
                        "window_end": fmt_ts(deadline_dt) if deadline_dt else "-",
                        "latest": fmt_ts(latest),
                        "name": name,
                        "manager_phones": manager_phones,
                        "fallback_phones": fallback_phones,
                    },
                )
            )
    return alerts


def load_state(path: Path) -> Dict[str, Any]:
    if not path.exists():
        return {}
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f) or {}
    except Exception:
        return {}


def save_state(path: Path, state: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    tmp.replace(path)


def json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items() if not is_sensitive_key(str(k))}
    if isinstance(value, (list, tuple, set)):
        return [json_safe(v) for v in value]
    return value


def is_sensitive_key(key: str) -> bool:
    text = key.lower()
    return any(token in text for token in ("password", "secret", "token", "webhook"))


def normalize_alert_title(alert: AlertItem) -> str:
    meta = alert.meta or {}
    title = str(meta.get("title") or "").strip()
    if title:
        return title.strip("【】[]")
    line = alert.line
    if "价格缺失" in line:
        return "价格缺失"
    if "策略缺失" in line:
        return "策略缺失"
    if "数据更新异常" in line:
        return "数据更新异常"
    if "系统配置异常" in line or "配置异常" in line:
        return "系统配置异常"
    return "监控异常"


def save_dashboard_status(
    path: Path,
    alerts: List[AlertItem],
    now: datetime,
    source: str = "data_monitor.py",
    progress: Optional[Dict[str, Any]] = None,
) -> None:
    """Write the latest active monitor state for the web dashboard.

    This is intentionally separate from the DingTalk dedupe state: the dashboard
    represents the latest checked status, not newly sent notifications.
    """
    items: List[Dict[str, Any]] = []
    by_province: Dict[str, int] = defaultdict(int)
    by_type: Dict[str, int] = defaultdict(int)
    system_count = 0

    for alert in alerts:
        meta = alert.meta or {}
        title = normalize_alert_title(alert)
        is_system = title == "系统配置异常" or "配置异常" in alert.line or alert.key.startswith("cfg|")
        severity = "warning" if is_system else "error"
        province = str(meta.get("province") or "-")
        prediction_type = str(meta.get("prediction_type") or "-")
        item = {
            "key": alert.key,
            "status": "error" if is_system else "missing",
            "severity": severity,
            "title": title,
            "province": province,
            "prediction_type": prediction_type,
            "name": meta.get("name") or meta.get("alg_name") or "-",
            "table": meta.get("table") or "-",
            "alg_name": meta.get("alg_name") or "-",
            "alg_id": stringify_id(meta.get("alg_id")),
            "forecast_date": fmt_date(meta.get("forecast_date")),
            "info_date": fmt_date(meta.get("info_date")),
            "window_start": meta.get("window_start") or "-",
            "window_end": meta.get("window_end") or "-",
            "latest": meta.get("latest") or "-",
            "manager_phones": alert.phones,
            "line": alert.line,
            "raw_meta": json_safe(meta),
        }
        items.append(item)
        if is_system:
            system_count += 1
        by_province[province] += 1
        by_type[title] += 1

    progress = progress or {}
    summary = {
        "total_active": len(items),
        "business_alerts": len(items) - system_count,
        "system_alerts": system_count,
        "pending_today": int(progress.get("pending_today") or 0),
        "due_or_checked_today": int(progress.get("due_or_checked_today") or 0),
        "total_scheduled_today": int(progress.get("total_scheduled_today") or 0),
        "unscheduled_today": int(progress.get("unscheduled_today") or 0),
        "by_province": dict(sorted(by_province.items())),
        "by_type": dict(sorted(by_type.items())),
    }

    state = {
        "generated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "run_date": now.strftime("%Y-%m-%d"),
        "timezone": "Asia/Shanghai",
        "source": source,
        "summary": summary,
        "items": items,
    }

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    tmp.replace(path)


def filter_new_alerts(
    alerts: List[AlertItem],
    state: Dict[str, Any],
    run_date: str,
    disable_dedupe: bool,
) -> List[AlertItem]:
    if disable_dedupe:
        return alerts
    sent = set(state.get(run_date, []))
    return [a for a in alerts if a.key not in sent]


def mark_alerts_sent(state: Dict[str, Any], run_date: str, alerts: List[AlertItem]) -> None:
    sent = set(state.get(run_date, []))
    for a in alerts:
        sent.add(a.key)
    state[run_date] = sorted(sent)
    # 只保留近 7 天
    dates = sorted(state.keys(), reverse=True)
    for d in dates[7:]:
        state.pop(d, None)


def merge_workflow_alerts(alerts: List[AlertItem]) -> List[AlertItem]:
    """按同省份+同表+同时间窗合并 workflow 超时告警。"""
    non_wf: List[AlertItem] = []
    wf_other: List[AlertItem] = []
    wf_timeout: List[AlertItem] = []

    for a in alerts:
        if not a.key.startswith("wf|"):
            non_wf.append(a)
            continue
        if a.key.startswith("wf|missing|"):
            wf_timeout.append(a)
        else:
            wf_other.append(a)

    grouped: Dict[Tuple[str, str, str, str], List[AlertItem]] = defaultdict(list)
    for a in wf_timeout:
        meta = a.meta or {}
        province = str(meta.get("province") or "-")
        table = str(meta.get("table") or "-")
        ws = str(meta.get("window_start") or "-")
        we = str(meta.get("window_end") or "-")
        grouped[(province, table, ws, we)].append(a)

    merged_wf: List[AlertItem] = []
    for (province, table, ws, we), items in grouped.items():
        latest_dt: Optional[datetime] = None
        latest_text = "-"
        names: List[str] = []
        manager_phones: List[str] = []
        fallback_phones: List[str] = []

        for it in items:
            meta = it.meta or {}
            name = str(meta.get("name") or "").strip()
            if name:
                names.append(name)
            manager_phones.extend(meta.get("manager_phones") or [])
            fallback_phones.extend(meta.get("fallback_phones") or [])
            cur_latest = safe_to_datetime(meta.get("latest"))
            if cur_latest is not None and (latest_dt is None or cur_latest > latest_dt):
                latest_dt = cur_latest
                latest_text = fmt_ts(cur_latest)

        names = uniq_keep_order(names)
        manager_phones = uniq_keep_order(manager_phones)
        fallback_phones = uniq_keep_order(fallback_phones)
        mention_phones = manager_phones if manager_phones else fallback_phones
        mention_phones = mention_phones[:2]
        mention_line = " ".join([f"@{p}" for p in mention_phones]).strip()

        lines = [
            "【工作流超时】",
            f"{province} {table}",
            f"{ws}–{we} 未更新（latest={latest_text}）",
            "",
            "涉及：",
        ]
        if names:
            lines.extend([f"- {n}" for n in names])
        else:
            lines.append("- 未知节点")
        if mention_line:
            lines.append("")
            lines.append(mention_line)

        run_date = str(items[0].key).split("|")[-1] if "|" in items[0].key else ""
        merged_key = f"wf|merged|{province}|{table}|{ws}|{we}|{run_date}"
        merged_wf.append(
            AlertItem(
                key=merged_key,
                line="\n".join(lines),
                phones=mention_phones,
                meta={
                    "alert_type": "workflow_timeout_merged",
                    "province": province,
                    "table": table,
                    "window_start": ws,
                    "window_end": we,
                    "latest": latest_text,
                    "nodes": names,
                },
            )
        )

    return non_wf + wf_other + merged_wf


def build_ding_url(webhook: str, secret: str) -> str:
    webhook = webhook.strip()
    if not secret:
        return webhook
    timestamp = str(int(time.time() * 1000))
    sign_str = f"{timestamp}\n{secret}".encode("utf-8")
    sign = base64.b64encode(hmac.new(secret.encode("utf-8"), sign_str, digestmod=sha256).digest()).decode("utf-8")
    sign = quote_plus(sign)
    sep = "&" if "?" in webhook else "?"
    return f"{webhook}{sep}timestamp={timestamp}&sign={sign}"


def split_lines_to_chunks(lines: List[str], max_len: int = 3200) -> List[str]:
    chunks: List[str] = []
    buf: List[str] = []
    cur_len = 0
    for line in lines:
        add = len(line) + 1
        if buf and cur_len + add > max_len:
            chunks.append("\n".join(buf))
            buf = [line]
            cur_len = len(line)
        else:
            buf.append(line)
            cur_len += add
    if buf:
        chunks.append("\n".join(buf))
    return chunks


def format_business_alert_lines(alert: AlertItem) -> List[str]:
    meta = alert.meta or {}
    title = str(meta.get("title") or "").strip()
    if not title:
        return [alert.line]
    forecast_date_label = "最后预测日期" if title == "【数据更新异常】" else "预测日期"
    return [
        title,
        f"省份：{meta.get('province') or '-'}",
        f"预测类型：{meta.get('prediction_type') or '-'}",
        f"算法名称：{meta.get('alg_name') or '-'}",
        f"算法ID：{stringify_id(meta.get('alg_id'))}",
        f"{forecast_date_label}：{fmt_date(meta.get('forecast_date'))}",
        f"标的日期：{fmt_date(meta.get('info_date'))}",
    ]


def split_info_dates(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        raw_items = value
    else:
        raw_items = str(value).split(",")
    dates: List[str] = []
    for item in raw_items:
        date_text = fmt_date(item)
        if date_text and date_text != "-":
            dates.append(date_text)
    return uniq_keep_order(dates)


def format_business_alerts(alerts: List[AlertItem]) -> List[str]:
    lines: List[str] = []
    grouped: Dict[Tuple[str, str, str, str, str, str], Dict[str, Any]] = {}
    ordered_keys: List[Tuple[str, str, str, str, str, str]] = []

    for alert in alerts:
        meta = alert.meta or {}
        title = str(meta.get("title") or "").strip()
        if not title:
            if lines:
                lines.append("")
            lines.append(alert.line)
            continue
        group_key = (
            title,
            str(meta.get("province") or "-"),
            str(meta.get("prediction_type") or "-"),
            str(meta.get("alg_name") or "-"),
            stringify_id(meta.get("alg_id")),
            fmt_date(meta.get("forecast_date")),
        )
        if group_key not in grouped:
            grouped[group_key] = {"alert": alert, "info_dates": []}
            ordered_keys.append(group_key)
        grouped[group_key]["info_dates"].extend(split_info_dates(meta.get("info_date")))

    for idx, group_key in enumerate(ordered_keys):
        title, province, prediction_type, alg_name, alg_id, forecast_date = group_key
        info_dates = uniq_keep_order(grouped[group_key]["info_dates"])
        forecast_date_label = "最后预测日期" if title == "【数据更新异常】" else "预测日期"
        if idx or lines:
            lines.append("")
        lines.extend(
            [
                title,
                f"省份：{province}",
                f"预测类型：{prediction_type}",
                f"算法名称：{alg_name}",
                f"算法ID：{alg_id}",
                f"{forecast_date_label}：{forecast_date}",
                f"标的日期：{'、'.join(info_dates) if info_dates else '-'}",
            ]
        )
    return lines


def send_ding_text(webhook: str, secret: str, text: str, at_mobiles: Sequence[str]) -> Tuple[int, str]:
    url = build_ding_url(webhook, secret)
    payload = {
        "msgtype": "text",
        "text": {"content": text},
        "at": {"atMobiles": list(at_mobiles), "isAtAll": False},
    }
    resp = requests.post(url, json=payload, timeout=8)
    return resp.status_code, resp.text


def main() -> int:
    args = parse_args()
    now = parse_now(args.now)
    run_date = now.strftime("%Y-%m-%d")
    price_cfg_path = Path(args.price_config).resolve()
    profit_cfg_path = Path(args.profit_config).resolve()
    workflow_cfg_path = Path(args.workflow_config).resolve()
    state_path = Path(args.state_file).resolve()
    dashboard_state_path = Path(args.dashboard_state_file).resolve()

    webhook = args.ding_webhook.strip()
    secret = args.ding_secret.strip()
    if not args.dry_run and not webhook:
        print("ERROR: 未提供 --ding-webhook（或改用 --dry-run）")
        return 2

    try:
        price_cfg = load_yaml_file(price_cfg_path)
        profit_cfg = load_yaml_file(profit_cfg_path)
    except Exception as e:
        print(f"ERROR: 读取 YAML 失败: {type(e).__name__}: {e}")
        return 2
    workflow_cfg: Dict[str, Any] = {}
    if not args.disable_workflow_monitor and workflow_cfg_path.exists():
        try:
            workflow_cfg = load_yaml_file(workflow_cfg_path)
        except Exception as e:
            print(f"ERROR: 读取工作流 YAML 失败: {type(e).__name__}: {e}")
            return 2

    try:
        conn = pymysql.connect(
            host=args.db_host,
            port=args.db_port,
            user=args.db_user,
            password=args.db_password,
            database=args.db_name,
            charset="utf8mb4",
            connect_timeout=10,
            cursorclass=pymysql.cursors.DictCursor,
        )
    except Exception as e:
        print(f"ERROR: 数据库连接失败: {type(e).__name__}: {e}")
        return 2
    try:
        db = DbClient(conn)
        alerts = []
        preflight_alerts = run_preflight_checks(
            db=db,
            price_cfg=price_cfg,
            profit_cfg=profit_cfg,
            workflow_cfg=workflow_cfg,
            now=now,
        )
        alerts.extend(preflight_alerts)
        province_phone_map = collect_province_phone_map(price_cfg, profit_cfg)
        alerts.extend(
            check_price_config(
                db=db,
                config=price_cfg,
                now=now,
                skip_time_window=args.skip_time_window,
                check_window_minutes=args.check_window_minutes,
            )
        )
        alerts.extend(
            check_profit_config(
                db=db,
                config=profit_cfg,
                now=now,
                skip_time_window=args.skip_time_window,
                check_window_minutes=args.check_window_minutes,
            )
        )
        if not args.disable_workflow_monitor:
            alerts.extend(
                check_workflow_config(
                    db=db,
                    config=workflow_cfg,
                    now=now,
                    skip_time_window=args.skip_time_window,
                    province_phone_map=province_phone_map,
                    workflow_respect_window=args.workflow_respect_window,
                    check_window_minutes=args.check_window_minutes,
                )
            )
    finally:
        conn.close()

    progress = build_today_check_progress(
        price_cfg=price_cfg,
        profit_cfg=profit_cfg,
        workflow_cfg=workflow_cfg if not args.disable_workflow_monitor else {},
        now=now,
        skip_time_window=args.skip_time_window,
        workflow_respect_window=args.workflow_respect_window,
    )
    if not args.disable_dashboard_status:
        save_dashboard_status(dashboard_state_path, alerts, now, progress=progress)

    print(f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] total alerts found: {len(alerts)}")
    if not alerts:
        return 0

    state = load_state(state_path)
    new_alerts = filter_new_alerts(alerts, state, run_date, args.disable_dedupe)
    print(f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] new alerts(after dedupe): {len(new_alerts)}")
    if not new_alerts:
        return 0

    at_mobiles = uniq_keep_order([p for a in new_alerts for p in a.phones])
    system_alerts = [a for a in new_alerts if a.key.startswith("cfg|")]
    business_alerts = [a for a in new_alerts if not a.key.startswith("cfg|")]
    body_lines = [
        "【数据监控告警】",
        f"时间: {now.strftime('%Y-%m-%d %H:%M:%S')}",
        f"新增异常: {len(new_alerts)}",
        f"系统配置异常: {len(system_alerts)}",
        f"业务数据异常: {len(business_alerts)}",
        "-" * 24,
    ]
    if system_alerts:
        body_lines.append("【系统配置异常】")
        body_lines.extend([a.line for a in system_alerts])
    if business_alerts:
        if system_alerts:
            body_lines.append("-" * 24)
        body_lines.append("【业务数据异常】")
        body_lines.extend(format_business_alerts(business_alerts))
    chunks = split_lines_to_chunks(body_lines, max_len=3200)

    if args.dry_run:
        print("==== DRY RUN (not sending DingTalk) ====")
        for i, chunk in enumerate(chunks, start=1):
            print(f"\n---- chunk {i}/{len(chunks)} ----\n{chunk}")
        mark_alerts_sent(state, run_date, new_alerts)
        save_state(state_path, state)
        return 0

    failed = False
    for i, chunk in enumerate(chunks, start=1):
        msg = chunk
        if len(chunks) > 1:
            msg = f"[{i}/{len(chunks)}]\n{chunk}"
        code, text = send_ding_text(webhook, secret, msg, at_mobiles)
        ok = code == 200 and ("\"errcode\":0" in text or "\"errcode\": 0" in text)
        print(f"send chunk {i}/{len(chunks)} -> http={code}, ok={ok}")
        if not ok:
            failed = True
            print(f"response: {text}")

    if failed:
        return 1

    mark_alerts_sent(state, run_date, new_alerts)
    save_state(state_path, state)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Lightweight dashboard for the latest data monitor status."""

from __future__ import annotations

import json
import os
from datetime import datetime
from html import escape
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse


DEFAULT_STATE_FILE = "/tmp/data_monitor_dashboard_status.json"
DEFAULT_TITLE = "数据缺数监控看板"

app = FastAPI(title=os.getenv("DASHBOARD_TITLE", DEFAULT_TITLE))


def state_file() -> Path:
    return Path(os.getenv("DASHBOARD_STATE_FILE", DEFAULT_STATE_FILE))


def empty_state(message: str = "暂无监控结果，请等待 data_monitor.py 执行") -> Dict[str, Any]:
    return {
        "generated_at": "",
        "run_date": "",
        "timezone": "Asia/Shanghai",
        "source": "dashboard_app.py",
        "message": message,
        "summary": {
            "total_active": 0,
            "business_alerts": 0,
            "system_alerts": 0,
            "pending_today": 0,
            "due_or_checked_today": 0,
            "total_scheduled_today": 0,
            "unscheduled_today": 0,
            "by_province": {},
            "by_type": {},
        },
        "items": [],
    }


def load_status() -> Dict[str, Any]:
    path = state_file()
    if not path.exists():
        return empty_state()
    try:
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception as exc:
        return empty_state(f"状态文件读取失败: {type(exc).__name__}: {exc}")
    if not isinstance(data, dict):
        return empty_state("状态文件格式错误")
    data.setdefault("summary", {})
    data.setdefault("items", [])
    return data


def parse_generated_at(value: Any) -> Optional[datetime]:
    text = str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def map_to_chart_items(value: Any) -> List[Dict[str, Any]]:
    if not isinstance(value, dict):
        return []
    rows = [{"name": str(k), "value": int(v or 0)} for k, v in value.items()]
    return sorted(rows, key=lambda item: item["value"], reverse=True)


def enrich_status(data: Dict[str, Any]) -> Dict[str, Any]:
    summary = data.setdefault("summary", {})
    total_active = int(summary.get("total_active") or 0)
    business_alerts = int(summary.get("business_alerts") or 0)
    system_alerts = int(summary.get("system_alerts") or 0)
    pending_today = int(summary.get("pending_today") or 0)
    due_or_checked_today = int(summary.get("due_or_checked_today") or 0)
    total_scheduled_today = int(summary.get("total_scheduled_today") or 0)
    unscheduled_today = int(summary.get("unscheduled_today") or 0)
    summary["pending_today"] = pending_today
    summary["due_or_checked_today"] = due_or_checked_today
    summary["total_scheduled_today"] = total_scheduled_today
    summary["unscheduled_today"] = unscheduled_today

    generated_at = parse_generated_at(data.get("generated_at"))
    age_seconds = None
    stale = True
    if generated_at is not None:
        age_seconds = max(0, int((datetime.now() - generated_at).total_seconds()))
        stale = age_seconds > 3600

    normal_count = summary.get("normal_count")
    if normal_count is not None:
        health = [
            {"name": "正常", "value": int(normal_count or 0)},
            {"name": "业务异常", "value": business_alerts},
            {"name": "系统配置异常", "value": system_alerts},
        ]
    elif total_active == 0:
        health = [{"name": "正常", "value": 1}]
    else:
        health = [
            {"name": "业务异常", "value": business_alerts},
            {"name": "系统配置异常", "value": system_alerts},
        ]

    data["stale"] = stale
    data["age_seconds"] = age_seconds
    data["progress"] = {
        "pending_today": pending_today,
        "due_or_checked_today": due_or_checked_today,
        "total_scheduled_today": total_scheduled_today,
        "unscheduled_today": unscheduled_today,
    }
    data["chart_data"] = {
        "health": [item for item in health if item["value"] > 0],
        "by_type": map_to_chart_items(summary.get("by_type")),
        "by_province": map_to_chart_items(summary.get("by_province")),
    }
    return data


@app.get("/healthz")
def healthz() -> Dict[str, bool]:
    return {"ok": True}


@app.get("/api/status")
def api_status() -> JSONResponse:
    return JSONResponse(enrich_status(load_status()))


DASHBOARD_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>__TITLE__</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #f3f6fb;
      --panel: #ffffff;
      --text: #111827;
      --muted: #667085;
      --border: #d6deea;
      --accent: #0f766e;
      --ok: #16a34a;
      --warn: #d97706;
      --error: #dc2626;
      --soft-ok: #eaf7ef;
      --soft-warn: #fff7e6;
      --soft-error: #fff1f2;
      --shadow: 0 8px 24px rgba(15, 23, 42, 0.06);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font: 14px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", "Microsoft YaHei", sans-serif;
    }
    header {
      padding: 22px 28px 18px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
    }
    .header-top {
      display: flex;
      justify-content: space-between;
      gap: 16px;
      align-items: flex-start;
      flex-wrap: wrap;
    }
    h1 { margin: 0 0 10px; font-size: 26px; letter-spacing: 0; }
    .meta { color: var(--muted); display: flex; gap: 18px; flex-wrap: wrap; }
    .status-pill {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      border: 1px solid var(--border);
      border-radius: 999px;
      padding: 7px 12px;
      background: #fff;
      font-weight: 600;
      white-space: nowrap;
    }
    .dot { width: 9px; height: 9px; border-radius: 999px; background: var(--muted); }
    .status-ok .dot { background: var(--ok); }
    .status-error .dot { background: var(--error); }
    .status-stale .dot { background: var(--warn); }
    .stale-banner {
      display: none;
      margin-top: 14px;
      border: 1px solid #f6c453;
      background: #fff8df;
      color: #7c4a03;
      border-radius: 12px;
      padding: 10px 12px;
      font-weight: 600;
    }
    main { padding: 18px 28px 28px; }
    .summary-grid {
      display: grid;
      grid-template-columns: repeat(5, minmax(150px, 1fr));
      gap: 14px;
      margin-bottom: 16px;
    }
    .metric-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
      box-shadow: var(--shadow);
      padding: 16px;
      min-height: 112px;
    }
    .metric-card .label { color: var(--muted); font-size: 13px; }
    .metric-card strong { display: block; font-size: 34px; line-height: 1.1; margin: 10px 0 8px; }
    .metric-card .hint { color: var(--muted); font-size: 12px; }
    .status-badge {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      border-radius: 999px;
      padding: 4px 10px;
      font-weight: 700;
      font-size: 13px;
    }
    .badge-ok { color: #166534; background: var(--soft-ok); }
    .badge-error { color: #991b1b; background: var(--soft-error); }
    .badge-warning { color: #92400e; background: var(--soft-warn); }
    .chart-grid {
      display: grid;
      grid-template-columns: 1fr 1fr 1.35fr;
      gap: 14px;
      margin-bottom: 16px;
    }
    .chart-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
      box-shadow: var(--shadow);
      padding: 16px;
      min-height: 290px;
    }
    .chart-card h2 { margin: 0; font-size: 16px; }
    .chart-subtitle { color: var(--muted); font-size: 12px; margin-top: 3px; }
    .donut-wrap {
      display: grid;
      grid-template-columns: minmax(160px, 220px) 1fr;
      align-items: center;
      gap: 14px;
      margin-top: 16px;
    }
    .donut-box { position: relative; width: 200px; height: 200px; margin: 0 auto; }
    .donut-box canvas { width: 200px; height: 200px; }
    .donut-center {
      position: absolute;
      inset: 0;
      display: flex;
      flex-direction: column;
      justify-content: center;
      align-items: center;
      pointer-events: none;
      text-align: center;
    }
    .donut-center strong { font-size: 28px; line-height: 1.1; }
    .donut-center span { color: var(--muted); font-size: 12px; margin-top: 4px; }
    .legend { display: grid; gap: 8px; }
    .legend-row { display: flex; align-items: center; justify-content: space-between; gap: 10px; color: var(--muted); }
    .legend-name { display: inline-flex; align-items: center; gap: 8px; color: var(--text); }
    .swatch { width: 10px; height: 10px; border-radius: 3px; display: inline-block; }
    .province-bars { display: grid; gap: 10px; margin-top: 16px; }
    .bar-row { display: grid; grid-template-columns: 90px 1fr 36px; gap: 10px; align-items: center; }
    .bar-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text); }
    .bar-track { height: 10px; background: #edf2f7; border-radius: 999px; overflow: hidden; }
    .bar-fill { height: 100%; background: #4f8fdf; border-radius: 999px; }
    .bar-value { color: var(--muted); text-align: right; }
    .chart-empty { color: var(--muted); min-height: 190px; display: flex; align-items: center; justify-content: center; text-align: center; }
    .toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      flex-wrap: wrap;
      margin-bottom: 12px;
    }
    .toolbar h2 { margin: 0; font-size: 17px; }
    .filters { display: flex; gap: 10px; flex-wrap: wrap; }
    select, input {
      height: 36px;
      border: 1px solid var(--border);
      border-radius: 8px;
      background: #fff;
      color: var(--text);
      padding: 0 10px;
      min-width: 180px;
    }
    .table-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
      box-shadow: var(--shadow);
      overflow: hidden;
    }
    .empty {
      background: var(--panel);
      border: 1px dashed var(--border);
      border-radius: 14px;
      padding: 38px;
      text-align: center;
      color: var(--muted);
    }
    .empty strong { display: block; color: var(--text); font-size: 18px; margin-bottom: 6px; }
    .table-wrap { overflow: auto; }
    table { border-collapse: collapse; width: 100%; min-width: 1180px; }
    th, td { padding: 12px 14px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }
    th { background: #eef3f8; position: sticky; top: 0; z-index: 1; color: #344054; font-size: 13px; }
    tr:last-child td { border-bottom: 0; }
    .badge {
      display: inline-flex;
      padding: 3px 9px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
      border: 1px solid var(--border);
    }
    .error, .missing { color: var(--error); border-color: #fecaca; background: var(--soft-error); }
    .warning { color: var(--warn); border-color: #fed7aa; background: var(--soft-warn); }
    .phone-tag {
      display: inline-block;
      margin: 0 4px 4px 0;
      padding: 2px 7px;
      border-radius: 999px;
      background: #edf2f7;
      color: #344054;
      font-size: 12px;
    }
    .muted { color: var(--muted); }
    .detail {
      max-width: 380px;
      display: -webkit-box;
      -webkit-line-clamp: 2;
      -webkit-box-orient: vertical;
      overflow: hidden;
      word-break: break-word;
    }
    @media (max-width: 1100px) {
      .summary-grid { grid-template-columns: repeat(2, minmax(160px, 1fr)); }
      .chart-grid { grid-template-columns: 1fr; }
    }
    @media (max-width: 760px) {
      header, main { padding-left: 14px; padding-right: 14px; }
      .summary-grid { grid-template-columns: 1fr; }
      .donut-wrap { grid-template-columns: 1fr; }
      select, input { width: 100%; }
    }
  </style>
</head>
<body>
  <header>
    <div class="header-top">
      <div>
        <h1>__TITLE__</h1>
        <div class="meta">
          <span>最近检查时间：<b id="generated-at">-</b></span>
          <span>运行日期：<b id="run-date">-</b></span>
          <span>状态文件：<b id="state-file">__STATE_FILE__</b></span>
        </div>
      </div>
      <div id="header-status" class="status-pill status-stale"><span class="dot"></span><span>暂无结果</span></div>
    </div>
    <div id="stale-banner" class="stale-banner">监控结果已超过 60 分钟未更新，请检查 data_monitor.py 或 DolphinScheduler 调度。</div>
  </header>
  <main>
    <section class="summary-grid">
      <div class="metric-card"><div class="label">当前缺数/异常</div><strong id="total-active">0</strong><div class="hint">当前仍活跃的问题</div></div>
      <div class="metric-card"><div class="label">今日待检查</div><strong id="pending-today">0</strong><div class="hint" id="pending-hint">今日暂无待检查项</div></div>
      <div class="metric-card"><div class="label">业务异常</div><strong id="business-alerts">0</strong><div class="hint">缺数或数据更新异常</div></div>
      <div class="metric-card"><div class="label">系统配置异常</div><strong id="system-alerts">0</strong><div class="hint">配置、表或算法问题</div></div>
      <div class="metric-card"><div class="label">监控状态</div><strong id="monitor-status-text">-</strong><div id="monitor-status-badge" class="status-badge badge-warning"><span class="dot"></span><span>暂无结果</span></div></div>
    </section>
    <section class="chart-grid">
      <div class="chart-card">
        <h2>当前健康度</h2>
        <div class="chart-subtitle" id="health-subtitle">加载中...</div>
        <div class="donut-wrap">
          <div class="donut-box">
            <canvas id="health-chart"></canvas>
            <div class="donut-center"><strong id="health-center">-</strong><span id="health-center-sub">-</span></div>
          </div>
          <div class="legend" id="health-legend"></div>
        </div>
      </div>
      <div class="chart-card">
        <h2>异常类型分布</h2>
        <div class="chart-subtitle">按异常类型统计当前活跃项</div>
        <div id="type-chart-area" class="donut-wrap">
          <div class="donut-box">
            <canvas id="type-chart"></canvas>
            <div class="donut-center"><strong id="type-center">-</strong><span>类型</span></div>
          </div>
          <div class="legend" id="type-legend"></div>
        </div>
        <div id="type-empty" class="chart-empty" hidden>暂无异常类型数据</div>
      </div>
      <div class="chart-card">
        <h2>省份异常分布</h2>
        <div class="chart-subtitle">按数量排序，最多展示前 8 个省份</div>
        <div id="province-bars" class="province-bars"></div>
        <div id="province-empty" class="chart-empty" hidden>暂无省份异常数据</div>
      </div>
    </section>
    <section class="toolbar">
      <h2>异常列表</h2>
      <div class="filters">
        <select id="province-filter"><option value="">全部省份</option></select>
        <select id="type-filter"><option value="">全部类型</option></select>
        <input id="search-box" placeholder="搜索任务、算法、表名、详情" />
      </div>
    </section>
    <section class="table-card">
      <div id="empty" class="empty">加载中...</div>
      <div id="table-wrap" class="table-wrap" hidden>
        <table>
          <thead>
            <tr>
              <th>状态</th><th>类型</th><th>省份</th><th>任务/算法/策略</th>
              <th>表名</th><th>预测日期</th><th>标的日期</th><th>窗口</th>
              <th>latest</th><th>负责人</th><th>详情</th>
            </tr>
          </thead>
          <tbody id="rows"></tbody>
        </table>
      </div>
    </section>
  </main>
  <script>
    let currentItems = [];
    let currentSummary = {};
    const $ = (id) => document.getElementById(id);
    const COLORS = {
      "正常": "#16a34a",
      "业务异常": "#dc2626",
      "系统配置异常": "#d97706",
      "数据更新异常": "#dc2626",
      "价格缺失": "#ef4444",
      "策略缺失": "#f97316",
      "监控异常": "#64748b"
    };
    const PALETTE = ["#dc2626", "#f97316", "#d97706", "#4f8fdf", "#14b8a6", "#8b5cf6", "#64748b", "#0891b2"];
    const ESCAPE_MAP = {"&":"&amp;","<":"&lt;",">":"&gt;"};
    const esc = (v) => String(v ?? "-").replace(/[&<>"']/g, (c) => c === '"' ? "&quot;" : c === "'" ? "&#39;" : ESCAPE_MAP[c]);
    function colorFor(name, index = 0) {
      return COLORS[name] || PALETTE[index % PALETTE.length];
    }
    function updateOptions(id, values, label) {
      const select = $(id);
      const old = select.value;
      select.innerHTML = `<option value="">${label}</option>` + values.map(v => `<option value="${esc(v)}">${esc(v)}</option>`).join("");
      select.value = values.includes(old) ? old : "";
    }
    function setStatusVisual(data) {
      const summary = data.summary || {};
      const total = Number(summary.total_active || 0);
      const pending = Number(summary.pending_today || 0);
      const stale = Boolean(data.stale);
      let text = pending > 0 ? `当前正常，还有 ${pending} 项待检查` : "当前正常，今日检查完成";
      let compactText = "正常";
      let cls = "status-ok";
      let badgeCls = "badge-ok";
      if (stale) {
        text = "已过期";
        compactText = "已过期";
        cls = "status-stale";
        badgeCls = "badge-warning";
      } else if (total > 0) {
        text = pending > 0 ? `当前有异常，还有 ${pending} 项待检查` : "当前有异常，今日无待检查项";
        compactText = "有异常";
        cls = "status-error";
        badgeCls = "badge-error";
      }
      $("header-status").className = `status-pill ${cls}`;
      $("header-status").innerHTML = `<span class="dot"></span><span>${esc(text)}</span>`;
      $("monitor-status-text").textContent = compactText;
      $("monitor-status-badge").className = `status-badge ${badgeCls}`;
      $("monitor-status-badge").innerHTML = `<span class="dot"></span><span>${esc(text)}</span>`;
      $("stale-banner").style.display = stale ? "block" : "none";
    }
    function renderSummary(data) {
      const summary = data.summary || {};
      $("generated-at").textContent = data.generated_at || "-";
      $("run-date").textContent = data.run_date || "-";
      $("total-active").textContent = summary.total_active ?? currentItems.length;
      $("pending-today").textContent = summary.pending_today ?? 0;
      $("business-alerts").textContent = summary.business_alerts ?? 0;
      $("system-alerts").textContent = summary.system_alerts ?? 0;
      const pending = Number(summary.pending_today || 0);
      const total = Number(summary.total_active || 0);
      if (pending > 0) {
        $("pending-hint").textContent = "还有数据未到检查时间";
      } else if (total === 0) {
        $("pending-hint").textContent = "今日暂无待检查项";
      } else {
        $("pending-hint").textContent = "今日待检查项已到点";
      }
      setStatusVisual(data);
    }
    function drawDonutChart(canvas, segments, options = {}) {
      const dpr = window.devicePixelRatio || 1;
      const size = options.size || 200;
      canvas.width = size * dpr;
      canvas.height = size * dpr;
      canvas.style.width = `${size}px`;
      canvas.style.height = `${size}px`;
      const ctx = canvas.getContext("2d");
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, size, size);
      const cx = size / 2;
      const cy = size / 2;
      const radius = options.radius || 78;
      const width = options.width || 22;
      const total = segments.reduce((sum, item) => sum + Number(item.value || 0), 0);
      ctx.lineWidth = width;
      ctx.lineCap = "round";
      ctx.beginPath();
      ctx.strokeStyle = "#e5eaf2";
      ctx.arc(cx, cy, radius, 0, Math.PI * 2);
      ctx.stroke();
      if (!total) return;
      let start = -Math.PI / 2;
      segments.forEach((item, index) => {
        const value = Number(item.value || 0);
        if (!value) return;
        const angle = (value / total) * Math.PI * 2;
        ctx.beginPath();
        ctx.strokeStyle = item.color || colorFor(item.name, index);
        ctx.arc(cx, cy, radius, start, start + angle);
        ctx.stroke();
        start += angle;
      });
    }
    function renderLegend(container, segments) {
      container.innerHTML = segments.map((item, index) => `
        <div class="legend-row">
          <span class="legend-name"><span class="swatch" style="background:${esc(item.color || colorFor(item.name, index))}"></span>${esc(item.name)}</span>
          <b>${esc(item.value)}</b>
        </div>
      `).join("");
    }
    function drawProvinceBars(container, byProvince) {
      const source = Array.isArray(byProvince) ? byProvince : [];
      const sorted = [...source].sort((a, b) => Number(b.value || 0) - Number(a.value || 0));
      let rows = sorted.slice(0, 8);
      if (sorted.length > 8) {
        const other = sorted.slice(8).reduce((sum, item) => sum + Number(item.value || 0), 0);
        rows = rows.concat([{name: "其他", value: other}]);
      }
      if (!rows.length) {
        container.innerHTML = "";
        $("province-empty").hidden = false;
        return;
      }
      $("province-empty").hidden = true;
      const max = Math.max(...rows.map(item => Number(item.value || 0)), 1);
      container.innerHTML = rows.map((item, index) => {
        const width = Math.max(5, Math.round((Number(item.value || 0) / max) * 100));
        return `<div class="bar-row">
          <div class="bar-name" title="${esc(item.name)}">${esc(item.name)}</div>
          <div class="bar-track"><div class="bar-fill" style="width:${width}%;background:${esc(PALETTE[index % PALETTE.length])}"></div></div>
          <div class="bar-value">${esc(item.value)}</div>
        </div>`;
      }).join("");
    }
    function renderCharts(data) {
      const summary = data.summary || {};
      const chartData = data.chart_data || {};
      const total = Number(summary.total_active || 0);
      const pending = Number(summary.pending_today || 0);
      const health = (chartData.health || []).map((item, index) => ({...item, color: colorFor(item.name, index)}));
      drawDonutChart($("health-chart"), health.length ? health : [{name: "无数据", value: 1, color: "#cbd5e1"}]);
      renderLegend($("health-legend"), health);
      if (total === 0 && pending > 0) {
        $("health-center").textContent = "正常";
        $("health-center-sub").textContent = `待检查 ${pending} 项`;
        $("health-subtitle").textContent = `当前无缺数/异常，待检查 ${pending} 项`;
      } else if (total === 0) {
        $("health-center").textContent = "完成";
        $("health-center-sub").textContent = "今日检查完成";
        $("health-subtitle").textContent = "当前无缺数/异常";
      } else {
        $("health-center").textContent = String(total);
        $("health-center-sub").textContent = "当前异常数";
        $("health-subtitle").textContent = "按业务和系统配置异常统计";
      }

      const byType = (chartData.by_type || []).map((item, index) => ({...item, color: colorFor(item.name, index)}));
      $("type-chart-area").hidden = byType.length === 0;
      $("type-empty").hidden = byType.length !== 0;
      if (byType.length) {
        drawDonutChart($("type-chart"), byType);
        renderLegend($("type-legend"), byType);
        $("type-center").textContent = String(byType.reduce((sum, item) => sum + Number(item.value || 0), 0));
      }
      drawProvinceBars($("province-bars"), chartData.by_province || []);
    }
    function filteredRows() {
      const province = $("province-filter").value;
      const type = $("type-filter").value;
      const q = $("search-box").value.trim().toLowerCase();
      return currentItems.filter(item => {
        if (province && item.province !== province) return false;
        if (type && item.title !== type) return false;
        if (!q) return true;
        return [item.name, item.alg_name, item.table, item.line, item.province, item.prediction_type].join(" ").toLowerCase().includes(q);
      });
    }
    function renderTable() {
      const rows = filteredRows();
      if (!currentItems.length) {
        const pending = Number(currentSummary.pending_today || 0);
        const message = pending > 0 ? `还有 ${pending} 项数据未到检查时间。` : "今日所有计划内检查项已完成。";
        $("empty").hidden = false;
        $("empty").innerHTML = `<strong>当前无缺数/异常</strong><span>${esc(message)}</span>`;
        $("table-wrap").hidden = true;
        return;
      }
      if (!rows.length) {
        $("empty").hidden = false;
        $("empty").innerHTML = "<strong>没有符合筛选条件的异常</strong><span>调整筛选条件后再查看。</span>";
        $("table-wrap").hidden = true;
        return;
      }
      $("empty").hidden = true;
      $("table-wrap").hidden = false;
      $("rows").innerHTML = rows.map(item => {
        const windowText = [item.window_start, item.window_end].filter(v => v && v !== "-").join(" ~ ") || "-";
        const who = Array.isArray(item.manager_phones) && item.manager_phones.length
          ? item.manager_phones.map(phone => `<span class="phone-tag">${esc(phone)}</span>`).join("")
          : "-";
        const status = item.status || item.severity || "missing";
        return `<tr>
          <td><span class="badge ${esc(status)}">${esc(status)}</span></td>
          <td>${esc(item.title)}</td>
          <td>${esc(item.province)}</td>
          <td>${esc(item.name || item.alg_name)}</td>
          <td>${esc(item.table)}</td>
          <td>${esc(item.forecast_date)}</td>
          <td>${esc(item.info_date)}</td>
          <td>${esc(windowText)}</td>
          <td>${esc(item.latest)}</td>
          <td>${who}</td>
          <td><div class="detail" title="${esc(item.line)}">${esc(item.line)}</div></td>
        </tr>`;
      }).join("");
    }
    async function fetchStatus() {
      const resp = await fetch("/api/status", {cache: "no-store"});
      return await resp.json();
    }
    async function refresh() {
      const data = await fetchStatus();
      currentItems = Array.isArray(data.items) ? data.items : [];
      currentSummary = data.summary || {};
      renderSummary(data);
      renderCharts(data);
      updateOptions("province-filter", [...new Set(currentItems.map(i => i.province || "-"))].sort(), "全部省份");
      updateOptions("type-filter", [...new Set(currentItems.map(i => i.title || "-"))].sort(), "全部类型");
      renderTable();
    }
    $("province-filter").addEventListener("change", renderTable);
    $("type-filter").addEventListener("change", renderTable);
    $("search-box").addEventListener("input", renderTable);
    refresh().catch(err => {
      $("empty").hidden = false;
      $("empty").innerHTML = `<strong>状态读取失败</strong><span>${esc(err)}</span>`;
    });
    setInterval(refresh, 30000);
  </script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    title = os.getenv("DASHBOARD_TITLE", DEFAULT_TITLE)
    html = DASHBOARD_HTML.replace("__TITLE__", escape(title)).replace("__STATE_FILE__", escape(str(state_file())))
    return HTMLResponse(html)

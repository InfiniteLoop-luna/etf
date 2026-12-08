from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from datetime import datetime, time
from pathlib import Path

import pandas as pd

from src.fund_alert_config import FundAlertConfig, FundAlertRoute
from src.fund_intraday_estimator import (
    SHANGHAI_TZ,
    collect_fund_holding_symbols,
    enrich_fund_items_with_intraday_estimates,
    fetch_tencent_realtime_quotes,
)
from src.fund_watchlist_dashboard import build_fund_watchlist_item
from src.openclaw_notifier import send_openclaw_message


DEFAULT_STATE_PATH = Path(__file__).resolve().parents[1] / "data/fund_alerts/deliveries.sqlite3"


def _shanghai_time(value: datetime | None = None) -> datetime:
    current = value or datetime.now(SHANGHAI_TZ)
    if current.tzinfo is None:
        return current.replace(tzinfo=SHANGHAI_TZ)
    return current.astimezone(SHANGHAI_TZ)


def _within_market_hours(current: datetime) -> bool:
    clock = current.time()
    return current.weekday() < 5 and (
        time(9, 30) <= clock < time(11, 31)
        or time(13) <= clock < time(15, 1)
    )


def _finite(value) -> bool:
    try:
        return value is not None and math.isfinite(float(value))
    except (TypeError, ValueError, OverflowError):
        return False


def _fresh_quotes(quotes: dict, current: datetime, max_age: float) -> dict:
    fresh = {}
    for symbol, quote in quotes.items():
        if quote.get("status") != "ok" or not _finite(quote.get("pct_change")):
            continue
        timestamp = pd.to_datetime(quote.get("quote_time"), errors="coerce")
        if pd.isna(timestamp):
            continue
        timestamp = _shanghai_time(timestamp.to_pydatetime())
        age = (current - timestamp).total_seconds()
        if (
            timestamp.date() == current.date()
            and _within_market_hours(timestamp)
            and 0 <= age <= max_age
        ):
            fresh[symbol] = dict(quote, quote_time=timestamp)
    return fresh


def _message(item: dict, name: str, threshold: float) -> str:
    return "\n".join([
        "自选基金估值下跌提醒",
        f"基金：{name}（{item['fund_code']}）",
        f"盘中估算涨跌幅：{item['intraday_estimate_pct']:+.4f}%（跌幅超过 {threshold:g}%）",
        f"行情时间：{item['intraday_updated_at']:%Y-%m-%d %H:%M:%S}（北京时间）",
        f"持仓披露日期：{item.get('latest_end_date')}",
        f"实时覆盖：{item['intraday_quote_count']}/{item['intraday_holding_count']} 只持仓，"
        f"覆盖权重 {item['intraday_covered_weight_pct']:.2f}%",
        "口径：披露的前十大股票持仓权重 × 实时涨跌幅，与自选基金页面一致，非基金公司公布净值。",
    ])


def _send_once(
    state_path: Path, config: FundAlertConfig, route: FundAlertRoute,
    item: dict, name: str, current: datetime, sender,
) -> bool:
    # Keep the lock through sending: overlapping local jobs cannot both send.
    identity = [config.openclaw.base_url.rstrip("/"), route.username, route.channel,
                route.target, route.account_id, item["fund_code"], current.date().isoformat()]
    key = hashlib.sha256(json.dumps(identity, ensure_ascii=False).encode("utf-8")).hexdigest()
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(state_path, timeout=max(30, config.openclaw.timeout_seconds + 5),
                         isolation_level=None) as connection:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS deliveries (delivery_key TEXT PRIMARY KEY, sent_at TEXT NOT NULL)"
        )
        connection.execute("BEGIN IMMEDIATE")
        try:
            if connection.execute(
                "SELECT 1 FROM deliveries WHERE delivery_key = ?", (key,)
            ).fetchone():
                connection.execute("ROLLBACK")
                return False
            sender(config.openclaw, channel=route.channel, target=route.target,
                   message=_message(item, name, config.drop_threshold_pct), account_id=route.account_id)
            connection.execute("INSERT INTO deliveries VALUES (?, ?)", (key, current.isoformat()))
            connection.execute("COMMIT")
            return True
        except Exception:
            connection.execute("ROLLBACK")
            raise


def check_fund_estimate_alerts(
    engine, config: FundAlertConfig, *, now: datetime | None = None,
    state_path: Path | str | None = None, watchlist_loader=None, holding_loader=None,
    quote_fetcher=fetch_tencent_realtime_quotes, sender=send_openclaw_message,
    dry_run: bool = False,
) -> dict:
    """Check configured users' live estimates, independently of the web page."""
    summary = dict(status="ok", fund_count=0, symbol_count=0, triggered_count=0,
                   sent_count=0, duplicate_count=0, failed_count=0,
                   invalid_estimate_count=0, errors=[], triggered_funds=[])
    if not config.enabled:
        summary["status"] = "disabled"
        return summary
    current = _shanghai_time(now)
    if not _within_market_hours(current):
        summary["status"] = "outside_market_hours"
        return summary

    if watchlist_loader is None:
        from src.user_watchlist_store import list_watchlist_items
        watchlist_loader = list_watchlist_items
    if holding_loader is None:
        from src.fund_hot_stocks import query_fund_preference_snapshot
        holding_loader = query_fund_preference_snapshot

    watchlists = {}
    fund_codes = set()
    for username in dict.fromkeys(route.username for route in config.routes):
        try:
            rows = watchlist_loader(username, engine=engine, security_type="fund")
            funds = {}
            for _, row in rows.iterrows():
                code = str(row.get("ts_code") or "").strip().upper()
                if code:
                    name = row.get("security_name")
                    funds[code] = str(name).strip() if pd.notna(name) and name else ""
            watchlists[username] = funds
            fund_codes.update(funds)
        except Exception:
            summary["errors"].append("用户自选基金读取失败")
            summary["failed_count"] += 1
    summary["fund_count"] = len(fund_codes)
    if not fund_codes:
        summary["status"] = "failed" if summary["errors"] else "no_watchlist_funds"
        return summary

    items = []
    for code in sorted(fund_codes):
        try:
            holdings = holding_loader(fund_code=code, top_n=10, engine=engine)
            item = build_fund_watchlist_item(pd.Series({"ts_code": code}), pd.DataFrame(), holdings)
            for holding in item["holdings"]:
                weight = holding.get("weight")
                if not _finite(weight) or not 0 < float(weight) <= 100:
                    holding["weight"] = None
            items.append(item)
        except Exception:
            summary["errors"].append(f"{code}: 持仓读取失败")
            summary["failed_count"] += 1
    symbols = collect_fund_holding_symbols(items)
    summary["symbol_count"] = len(symbols)
    try:
        raw_quotes = quote_fetcher(symbols) if symbols else {}
        # Loading holdings and requesting quotes takes time. A quote produced
        # during those requests is current, rather than a future timestamp.
        if now is None:
            current = _shanghai_time()
            if not _within_market_hours(current):
                summary["status"] = "outside_market_hours"
                return summary
        quotes = _fresh_quotes(raw_quotes, current, config.max_quote_age_seconds)
    except Exception:
        summary["status"] = "quote_fetch_failed"
        summary["failed_count"] += 1
        summary["errors"].append("实时行情读取失败")
        return summary

    triggered = {}
    for item in enrich_fund_items_with_intraday_estimates(items, quotes, market_date=current.date()):
        estimate = item.get("intraday_estimate_pct")
        if not _finite(estimate):
            summary["invalid_estimate_count"] += 1
        elif estimate < -config.drop_threshold_pct:
            triggered[item["fund_code"]] = item
            summary["triggered_funds"].append({
                "fund_code": item["fund_code"], "estimate_pct": estimate,
                "quote_time": item["intraday_updated_at"].isoformat(),
            })

    for route in config.routes:
        for code, saved_name in watchlists.get(route.username, {}).items():
            if code not in triggered:
                continue
            summary["triggered_count"] += 1
            if dry_run:
                continue
            item = triggered[code]
            try:
                sent = _send_once(Path(state_path) if state_path is not None else DEFAULT_STATE_PATH,
                                  config, route, item, saved_name or item["fund_name"], current, sender)
                summary["sent_count" if sent else "duplicate_count"] += 1
            except Exception:
                summary["failed_count"] += 1
                summary["errors"].append(f"{code}: 通知发送或发送状态保存失败")
    if summary["errors"]:
        summary["status"] = "partial_failure" if summary["sent_count"] else "failed"
    elif dry_run:
        summary["status"] = "dry_run"
    return summary

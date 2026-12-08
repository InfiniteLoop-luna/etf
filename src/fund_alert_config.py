from __future__ import annotations

import math
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from src.openclaw_notifier import OpenClawConfig


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config.openclaw.yaml"


@dataclass(frozen=True)
class FundAlertRoute:
    username: str
    channel: str
    target: str
    account_id: str = ""


@dataclass(frozen=True)
class FundAlertConfig:
    enabled: bool = False
    drop_threshold_pct: float = 3.0
    max_quote_age_seconds: float = 300.0
    routes: tuple[FundAlertRoute, ...] = ()
    openclaw: OpenClawConfig = field(default_factory=OpenClawConfig)


def _mapping(value, name: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{name} 必须是配置对象")
    return value


def _text(value, name: str, *, required: bool = False) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{name} 必须是字符串")
    normalized = value.strip()
    if required and not normalized:
        raise ValueError(f"{name} 不能为空")
    return normalized


def _number(value, name: str, *, minimum: float, maximum: float, inclusive: bool = True) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} 必须是有限数值")
    try:
        number = float(value)
    except (OverflowError, ValueError):
        raise ValueError(f"{name} 必须是有限数值") from None
    if not math.isfinite(number):
        raise ValueError(f"{name} 必须是有限数值")
    if number > maximum or (number < minimum if inclusive else number <= minimum):
        left = "[" if inclusive else "("
        raise ValueError(f"{name} 必须在 {left}{minimum:g}, {maximum:g}] 范围内")
    return number


def _base_url(value, *, required: bool) -> str:
    normalized = _text(value, "openclaw.base_url", required=required)
    if not normalized:
        return ""
    try:
        parsed = urlsplit(normalized)
        valid = (
            parsed.scheme.lower() in {"http", "https"}
            and bool(parsed.hostname)
            and parsed.username is None
            and parsed.password is None
            and "?" not in normalized
            and "#" not in normalized
            and not any(character.isspace() for character in normalized)
        )
        # Accessing port also validates malformed or out-of-range ports.
        parsed.port
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("openclaw.base_url 必须是无用户信息、查询参数或片段的 HTTP(S) 地址")
    return normalized.rstrip("/")


def load_fund_alert_config(path: Path | str | None = None) -> FundAlertConfig:
    """Load the ignored local configuration without echoing its secrets in errors."""
    config_path = Path(path) if path is not None else DEFAULT_CONFIG_PATH
    try:
        content = config_path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return FundAlertConfig()
    except (OSError, UnicodeError):
        raise ValueError("无法读取 OpenClaw 基金提醒配置文件") from None
    try:
        loaded = yaml.safe_load(content)
    except yaml.YAMLError:
        raise ValueError("OpenClaw 基金提醒配置不是有效的 YAML") from None
    values = _mapping({} if loaded is None else loaded, "配置文件")
    alerts = _mapping(values.get("fund_alerts", {}), "fund_alerts")
    gateway = _mapping(values.get("openclaw", {}), "openclaw")
    enabled = alerts.get("enabled", False)
    if not isinstance(enabled, bool):
        raise ValueError("fund_alerts.enabled 必须是布尔值 true 或 false")
    threshold = _number(
        alerts.get("drop_threshold_pct", 3.0),
        "fund_alerts.drop_threshold_pct",
        minimum=0.0,
        maximum=100.0,
        inclusive=False,
    )
    quote_age = _number(
        alerts.get("max_quote_age_seconds", 300.0),
        "fund_alerts.max_quote_age_seconds",
        minimum=1.0,
        maximum=3600.0,
    )
    timeout = _number(
        gateway.get("timeout_seconds", 15.0),
        "openclaw.timeout_seconds",
        minimum=1.0,
        maximum=120.0,
    )
    base_url = _base_url(gateway.get("base_url", ""), required=enabled)
    token = _text(gateway.get("token", ""), "openclaw.token", required=enabled)
    raw_routes = alerts.get("routes", [])
    if not isinstance(raw_routes, list):
        raise ValueError("fund_alerts.routes 必须是列表")
    routes = []
    seen = set()
    for raw_route in raw_routes:
        route_values = _mapping(raw_route, "fund_alerts.routes 项")
        route = FundAlertRoute(
            username=_text(route_values.get("username", ""), "route.username", required=True),
            channel=_text(route_values.get("channel", ""), "route.channel", required=True),
            target=_text(route_values.get("target", ""), "route.target", required=True),
            account_id=_text(route_values.get("account_id", ""), "route.account_id"),
        )
        if route in seen:
            raise ValueError("fund_alerts.routes 存在重复的通知路由")
        seen.add(route)
        routes.append(route)
    if enabled and not routes:
        raise ValueError("启用基金提醒时 fund_alerts.routes 至少需要一个通知路由")
    return FundAlertConfig(
        enabled=enabled,
        drop_threshold_pct=threshold,
        max_quote_age_seconds=quote_age,
        routes=tuple(routes),
        openclaw=OpenClawConfig(base_url=base_url, token=token, timeout_seconds=timeout),
    )

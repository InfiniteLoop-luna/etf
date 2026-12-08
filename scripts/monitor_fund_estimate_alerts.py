#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.fund_alert_config import load_fund_alert_config
from src.fund_estimate_alerts import check_fund_estimate_alerts


def main() -> int:
    parser = argparse.ArgumentParser(description="检查自选基金盘中估值下跌并通过 OpenClaw 通知")
    parser.add_argument("--config", type=Path, help="本地 YAML 配置路径，默认项目根目录 config.openclaw.yaml")
    parser.add_argument("--state-path", type=Path, help="本地去重数据库路径；同一部署的所有任务须共用此文件")
    parser.add_argument("--dry-run", action="store_true", help="检查真实行情并列出触发基金，不发送通知、不记录去重状态")
    args = parser.parse_args()
    try:
        config = load_fund_alert_config(args.config)
    except ValueError as exc:
        print(json.dumps({"status": "config_error", "errors": [str(exc)]}, ensure_ascii=False))
        return 2
    engine = None
    try:
        # Disabled installations do not connect to PostgreSQL or OpenClaw.
        if config.enabled:
            from src.fund_hot_stocks import get_engine
            engine = get_engine()
        summary = check_fund_estimate_alerts(engine, config, state_path=args.state_path, dry_run=args.dry_run)
    except Exception:
        # Connection errors can include credentials; never print their repr.
        summary = {"status": "failed", "errors": ["基金估值提醒检查失败，请检查本地配置及服务状态"]}
    finally:
        if engine is not None:
            engine.dispose()
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 2 if summary["status"] in {"config_error", "failed", "partial_failure", "quote_fetch_failed"} else 0


if __name__ == "__main__":
    raise SystemExit(main())

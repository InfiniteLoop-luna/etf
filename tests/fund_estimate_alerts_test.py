from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from threading import Barrier
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from sqlalchemy import create_engine

import src.fund_estimate_alerts as fund_estimate_alerts
from src.fund_alert_config import FundAlertConfig, FundAlertRoute
from src.fund_estimate_alerts import check_fund_estimate_alerts


SHANGHAI = ZoneInfo("Asia/Shanghai")
NOW = datetime(2026, 10, 22, 10, 30, tzinfo=SHANGHAI)
FUND_A = "001938.OF"
FUND_B = "000001.OF"
STOCK_A = "600036.SH"
STOCK_B = "000001.SZ"


def _config(*routes):
    return FundAlertConfig(
        enabled=True,
        routes=routes or (FundAlertRoute("alice", "telegram", "alice-chat"),),
    )


def _watchlist(*codes):
    return pd.DataFrame(
        [{"ts_code": code, "security_name": f"基金 {code}"} for code in codes]
    )


def _holding(symbol=STOCK_A, weight=50.0):
    return pd.DataFrame(
        [
            {
                "end_date": "2026-06-30",
                "symbol": symbol,
                "stock_name": f"股票 {symbol}",
                "stk_mkv_ratio": weight,
                "mkv": 100_000,
            }
        ]
    )


def _quote(pct=-6.2, quote_time=NOW):
    return {
        "status": "ok",
        "source": "腾讯证券行情",
        "price": 9.0,
        "pct_change": pct,
        "quote_time": quote_time,
    }


@pytest.fixture
def engine():
    value = create_engine("sqlite:///:memory:")
    try:
        yield value
    finally:
        value.dispose()


def _check(engine, tmp_path, *, config=None, **overrides):
    kwargs = {
        "now": NOW,
        "state_path": tmp_path / "alert-state.sqlite3",
        "watchlist_loader": Mock(return_value=_watchlist(FUND_A)),
        "holding_loader": Mock(return_value=_holding()),
        "quote_fetcher": Mock(return_value={STOCK_A: _quote()}),
        "sender": Mock(return_value=None),
    }
    kwargs.update(overrides)
    result = check_fund_estimate_alerts(engine, config or _config(), **kwargs)
    return result, kwargs


@pytest.mark.parametrize(
    ("stock_pct", "expected_sent"),
    [(-5.998, 0), (-6.0, 0), (-6.002, 1), (6.2, 0)],
)
def test_threshold_uses_disclosed_weight_and_strictly_exceeds_drop(
    engine, tmp_path, stock_pct, expected_sent
):
    result, mocks = _check(
        engine,
        tmp_path,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(stock_pct)}),
    )

    assert result["sent_count"] == expected_sent
    assert result["triggered_count"] == expected_sent
    assert result["failed_count"] == 0
    assert mocks["sender"].call_count == expected_sent


@pytest.mark.parametrize(("threshold", "expected_sent"), [(2.0, 1), (5.0, 0)])
def test_threshold_is_configurable(engine, tmp_path, threshold, expected_sent):
    result, _ = _check(
        engine,
        tmp_path,
        config=replace(_config(), drop_threshold_pct=threshold),
    )

    assert result["sent_count"] == expected_sent


def test_sends_to_configured_channel_target_and_account(engine, tmp_path):
    route = FundAlertRoute("alice", "feishu", "fund-group", account_id="work")
    config = _config(route)

    result, mocks = _check(engine, tmp_path, config=config)

    assert result["status"] == "ok"
    assert result["sent_count"] == 1
    mocks["watchlist_loader"].assert_called_once_with(
        "alice", engine=engine, security_type="fund"
    )
    mocks["holding_loader"].assert_called_once_with(
        fund_code=FUND_A, top_n=10, engine=engine
    )
    args, kwargs = mocks["sender"].call_args
    assert args == (config.openclaw,)
    assert kwargs["channel"] == "feishu"
    assert kwargs["target"] == "fund-group"
    assert kwargs["account_id"] == "work"
    assert FUND_A in kwargs["message"]
    assert "-3.1" in kwargs["message"]


@pytest.mark.parametrize(
    "quote_time",
    [
        NOW - timedelta(seconds=301),
        NOW - timedelta(days=1),
        NOW + timedelta(seconds=1),
        None,
        "not-a-time",
    ],
    ids=["older-than-limit", "previous-day", "future", "missing", "invalid"],
)
def test_invalid_quote_time_cannot_trigger_alert(engine, tmp_path, quote_time):
    result, mocks = _check(
        engine,
        tmp_path,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(-20.0, quote_time)}),
    )

    assert result["sent_count"] == 0
    assert result["triggered_count"] == 0
    assert result["invalid_estimate_count"] == 1
    mocks["sender"].assert_not_called()


@pytest.mark.parametrize("age", [0, 300])
def test_quote_age_boundary_is_valid(engine, tmp_path, age):
    result, _ = _check(
        engine,
        tmp_path,
        quote_fetcher=Mock(
            return_value={STOCK_A: _quote(quote_time=NOW - timedelta(seconds=age))}
        ),
    )

    assert result["sent_count"] == 1


@pytest.mark.parametrize(("max_age", "age", "expected_sent"), [(30, 31, 0), (600, 301, 1)])
def test_quote_age_limit_is_configurable(engine, tmp_path, max_age, age, expected_sent):
    result, _ = _check(
        engine,
        tmp_path,
        config=replace(_config(), max_quote_age_seconds=max_age),
        quote_fetcher=Mock(
            return_value={STOCK_A: _quote(quote_time=NOW - timedelta(seconds=age))}
        ),
    )

    assert result["sent_count"] == expected_sent


@pytest.mark.parametrize("pct", [float("nan"), float("inf"), float("-inf"), None])
def test_nonfinite_or_missing_percentage_cannot_trigger(engine, tmp_path, pct):
    result, mocks = _check(
        engine,
        tmp_path,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(pct)}),
    )

    assert result["sent_count"] == 0
    assert result["invalid_estimate_count"] == 1
    mocks["sender"].assert_not_called()


@pytest.mark.parametrize("weight", [float("nan"), float("inf"), float("-inf"), 0, -50])
def test_nonfinite_or_nonpositive_weight_cannot_trigger(engine, tmp_path, weight):
    result, mocks = _check(
        engine, tmp_path, holding_loader=Mock(return_value=_holding(weight=weight))
    )

    assert result["sent_count"] == 0
    assert result["invalid_estimate_count"] == 1
    mocks["sender"].assert_not_called()


def test_each_quote_is_checked_before_weighted_estimation(engine, tmp_path):
    holdings = pd.concat([_holding(STOCK_A), _holding(STOCK_B)], ignore_index=True)
    result, mocks = _check(
        engine,
        tmp_path,
        holding_loader=Mock(return_value=holdings),
        quote_fetcher=Mock(
            return_value={
                STOCK_A: _quote(-20.0, NOW - timedelta(seconds=301)),
                STOCK_B: _quote(2.0),
            }
        ),
    )

    assert result["sent_count"] == 0
    assert result["invalid_estimate_count"] == 0
    mocks["sender"].assert_not_called()


def test_same_day_restart_deduplicates_and_next_day_can_send(engine, tmp_path):
    first, first_mocks = _check(engine, tmp_path)
    second, second_mocks = _check(engine, tmp_path, now=NOW + timedelta(minutes=1))
    tomorrow = NOW + timedelta(days=1)
    third, third_mocks = _check(
        engine,
        tmp_path,
        now=tomorrow,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(quote_time=tomorrow)}),
    )

    assert first["sent_count"] == 1
    assert first_mocks["sender"].call_count == 1
    assert second["sent_count"] == 0
    assert second["duplicate_count"] == 1
    second_mocks["sender"].assert_not_called()
    assert third["sent_count"] == 1
    assert third_mocks["sender"].call_count == 1


def test_overlapping_checks_send_same_delivery_only_once(engine, tmp_path):
    checks_ready = Barrier(2)
    sender = Mock(return_value=None)

    def quote_fetcher(_symbols):
        checks_ready.wait(timeout=5)
        return {STOCK_A: _quote()}

    def run_check():
        return _check(engine, tmp_path, quote_fetcher=quote_fetcher, sender=sender)[0]

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(run_check) for _ in range(2)]
        results = [future.result(timeout=10) for future in futures]

    assert sum(result["sent_count"] for result in results) == 1
    assert sum(result["duplicate_count"] for result in results) == 1
    assert sum(result["failed_count"] for result in results) == 0
    sender.assert_called_once()


def test_users_only_receive_their_own_watchlist_and_share_quote_fetch(engine, tmp_path):
    config = _config(
        FundAlertRoute("alice", "telegram", "alice-chat"),
        FundAlertRoute("bob", "telegram", "bob-chat"),
    )
    watchlist_loader = Mock(
        side_effect=lambda username, **_: _watchlist(FUND_A if username == "alice" else FUND_B)
    )
    result, mocks = _check(
        engine,
        tmp_path,
        config=config,
        watchlist_loader=watchlist_loader,
    )

    assert result["sent_count"] == 2
    assert mocks["quote_fetcher"].call_count == 1
    assert set(mocks["quote_fetcher"].call_args.args[0]) == {STOCK_A}
    messages = {call.kwargs["target"]: call.kwargs["message"] for call in mocks["sender"].call_args_list}
    assert FUND_A in messages["alice-chat"]
    assert FUND_B not in messages["alice-chat"]
    assert FUND_B in messages["bob-chat"]
    assert FUND_A not in messages["bob-chat"]


def test_same_fund_is_sent_independently_per_user_and_route(engine, tmp_path):
    config = _config(
        FundAlertRoute("alice", "telegram", "shared-chat"),
        FundAlertRoute("bob", "telegram", "shared-chat"),
        FundAlertRoute("alice", "feishu", "other-chat", account_id="work"),
    )
    result, mocks = _check(engine, tmp_path, config=config)
    again, again_mocks = _check(engine, tmp_path, config=config)

    assert result["sent_count"] == 3
    assert mocks["quote_fetcher"].call_count == 1
    assert mocks["holding_loader"].call_count == 1
    assert again["sent_count"] == 0
    assert again["duplicate_count"] == 3
    again_mocks["sender"].assert_not_called()


def test_route_account_is_part_of_deduplication_identity(engine, tmp_path):
    first_config = _config(FundAlertRoute("alice", "telegram", "same-chat", account_id="first"))
    second_config = _config(FundAlertRoute("alice", "telegram", "same-chat", account_id="second"))

    first, _ = _check(engine, tmp_path, config=first_config)
    second, _ = _check(engine, tmp_path, config=second_config)

    assert first["sent_count"] == 1
    assert second["sent_count"] == 1


def test_failed_send_is_retried_and_does_not_expose_exception(engine, tmp_path):
    secret = "private-token-and-destination"
    failed, _ = _check(engine, tmp_path, sender=Mock(side_effect=RuntimeError(secret)))
    retried, mocks = _check(engine, tmp_path)

    assert failed["failed_count"] == 1
    assert failed["sent_count"] == 0
    assert failed["errors"]
    assert secret not in str(failed)
    assert retried["sent_count"] == 1
    mocks["sender"].assert_called_once()


def test_failed_send_continues_other_funds_and_only_success_is_deduplicated(engine, tmp_path):
    sender = Mock(side_effect=[RuntimeError("secret"), None])
    watchlist_loader = Mock(return_value=_watchlist(FUND_A, FUND_B))
    result, _ = _check(engine, tmp_path, watchlist_loader=watchlist_loader, sender=sender)
    again, again_mocks = _check(engine, tmp_path, watchlist_loader=watchlist_loader)

    assert result["status"] == "partial_failure"
    assert result["sent_count"] == 1
    assert result["failed_count"] == 1
    assert sender.call_count == 2
    assert again["sent_count"] == 1
    assert again["duplicate_count"] == 1
    again_mocks["sender"].assert_called_once()


def test_dry_run_does_not_send_or_create_state_and_does_not_suppress_real_run(engine, tmp_path):
    state_path = tmp_path / "not-created" / "alerts.sqlite3"
    dry, mocks = _check(engine, tmp_path, state_path=state_path, dry_run=True)

    assert dry["status"] == "dry_run"
    assert dry["triggered_count"] == 1
    assert dry["sent_count"] == 0
    assert not state_path.exists()
    mocks["sender"].assert_not_called()

    actual, _ = _check(engine, tmp_path, state_path=state_path)
    assert actual["sent_count"] == 1


@pytest.mark.parametrize(
    "now",
    [
        NOW.replace(hour=9, minute=29),
        NOW.replace(hour=11, minute=31),
        NOW.replace(hour=12, minute=59),
        NOW.replace(hour=15, minute=1),
        NOW + timedelta(days=2),
    ],
    ids=["pre-open", "lunch-start", "lunch-end", "after-close", "weekend"],
)
def test_outside_market_hours_performs_no_queries_or_sends(engine, tmp_path, now):
    result, mocks = _check(engine, tmp_path, now=now)

    assert result["status"] == "outside_market_hours"
    mocks["watchlist_loader"].assert_not_called()
    mocks["holding_loader"].assert_not_called()
    mocks["quote_fetcher"].assert_not_called()
    mocks["sender"].assert_not_called()


@pytest.mark.parametrize(
    ("hour", "minute", "second"),
    [(9, 30, 0), (11, 30, 0), (11, 30, 30), (13, 0, 0), (15, 0, 0), (15, 0, 30)],
)
def test_market_session_boundaries_allow_alerts(engine, tmp_path, hour, minute, second):
    current = NOW.replace(hour=hour, minute=minute, second=second)
    result, _ = _check(
        engine,
        tmp_path,
        now=current,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(quote_time=current)}),
    )

    assert result["sent_count"] == 1


def test_live_check_refreshes_current_time_after_quote_fetch(engine, tmp_path, monkeypatch):
    original_shanghai_time = fund_estimate_alerts._shanghai_time
    fetched_at = NOW + timedelta(seconds=3)
    current_time_calls = []

    def shanghai_time(value=None):
        if value is not None:
            return original_shanghai_time(value)
        current_time_calls.append(None)
        return NOW if len(current_time_calls) == 1 else fetched_at

    monkeypatch.setattr(fund_estimate_alerts, "_shanghai_time", shanghai_time)
    result, mocks = _check(
        engine,
        tmp_path,
        now=None,
        quote_fetcher=Mock(
            return_value={STOCK_A: _quote(quote_time=NOW + timedelta(seconds=2))}
        ),
    )

    assert len(current_time_calls) >= 2
    assert result["sent_count"] == 1
    mocks["sender"].assert_called_once()


def test_now_and_quote_time_are_normalized_to_shanghai(engine, tmp_path):
    utc_now = NOW.astimezone(timezone.utc)
    result, _ = _check(
        engine,
        tmp_path,
        now=utc_now,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(quote_time=utc_now)}),
    )

    assert result["sent_count"] == 1


def test_naive_times_are_treated_as_shanghai_local_time(engine, tmp_path):
    local_now = NOW.replace(tzinfo=None)
    result, _ = _check(
        engine,
        tmp_path,
        now=local_now,
        quote_fetcher=Mock(return_value={STOCK_A: _quote(quote_time=local_now)}),
    )

    assert result["sent_count"] == 1


def test_disabled_performs_no_queries_or_sends(engine, tmp_path):
    result, mocks = _check(engine, tmp_path, config=replace(_config(), enabled=False))

    assert result["status"] == "disabled"
    for key in ("watchlist_loader", "holding_loader", "quote_fetcher", "sender"):
        mocks[key].assert_not_called()


def test_empty_watchlist_does_not_fetch_quotes_or_send(engine, tmp_path):
    result, mocks = _check(engine, tmp_path, watchlist_loader=Mock(return_value=_watchlist()))

    assert result["status"] == "no_watchlist_funds"
    assert result["fund_count"] == 0
    mocks["quote_fetcher"].assert_not_called()
    mocks["sender"].assert_not_called()


def test_quote_failure_is_reported_without_exposing_exception(engine, tmp_path):
    secret = "quote-provider-private-details"
    result, mocks = _check(
        engine, tmp_path, quote_fetcher=Mock(side_effect=RuntimeError(secret))
    )

    assert result["status"] == "quote_fetch_failed"
    assert result["errors"]
    assert secret not in str(result)
    mocks["sender"].assert_not_called()


def test_holding_load_failure_does_not_prevent_other_fund_alert(engine, tmp_path):
    def load_holding(*, fund_code, **_):
        if fund_code == FUND_A:
            raise RuntimeError("holding-connection-secret")
        return _holding()

    result, mocks = _check(
        engine,
        tmp_path,
        watchlist_loader=Mock(return_value=_watchlist(FUND_A, FUND_B)),
        holding_loader=Mock(side_effect=load_holding),
    )

    assert result["status"] == "partial_failure"
    assert result["sent_count"] == 1
    assert result["failed_count"] == 1
    assert "holding-connection-secret" not in str(result)
    assert FUND_B in mocks["sender"].call_args.kwargs["message"]


def test_one_users_watchlist_failure_does_not_prevent_other_user_alert(engine, tmp_path):
    def load_watchlist(username, **_):
        if username == "alice":
            raise RuntimeError("private-database-connection")
        return _watchlist(FUND_B)

    config = _config(
        FundAlertRoute("alice", "telegram", "alice-chat"),
        FundAlertRoute("bob", "telegram", "bob-chat"),
    )
    result, mocks = _check(
        engine, tmp_path, config=config, watchlist_loader=Mock(side_effect=load_watchlist)
    )

    assert result["status"] == "partial_failure"
    assert result["failed_count"] == 1
    assert result["sent_count"] == 1
    assert "private-database-connection" not in str(result)
    assert mocks["sender"].call_args.kwargs["target"] == "bob-chat"

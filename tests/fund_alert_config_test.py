from dataclasses import FrozenInstanceError

import pytest
import yaml

from src import fund_alert_config
from src.fund_alert_config import FundAlertConfig, FundAlertRoute, load_fund_alert_config


def _valid_values():
    return {
        "openclaw": {
            "base_url": "http://127.0.0.1:18789/",
            "token": "private-test-token",
            "timeout_seconds": 15,
        },
        "fund_alerts": {
            "enabled": True,
            "drop_threshold_pct": 3,
            "max_quote_age_seconds": 300,
            "routes": [
                {"username": "alice", "channel": "telegram", "target": "private-chat"},
            ],
        },
    }


def _write_config(tmp_path, values):
    path = tmp_path / "config.openclaw.yaml"
    path.write_text(yaml.safe_dump(values, allow_unicode=True), encoding="utf-8")
    return path


def test_missing_config_is_disabled_without_creating_file(tmp_path, monkeypatch):
    path = tmp_path / "not-created.yaml"
    monkeypatch.setattr(fund_alert_config, "DEFAULT_CONFIG_PATH", path)
    config = load_fund_alert_config()
    assert config == FundAlertConfig()
    assert not config.enabled
    assert config.routes == ()
    assert not path.exists()


def test_empty_config_uses_disabled_defaults(tmp_path):
    path = tmp_path / "empty.yaml"
    path.write_text("", encoding="utf-8")
    config = load_fund_alert_config(str(path))
    assert config == FundAlertConfig()


def test_enabled_configuration_is_normalized_and_frozen(tmp_path):
    values = _valid_values()
    values["fund_alerts"]["routes"][0].update(
        username=" alice ", target=" private-chat ", account_id=" primary "
    )
    config = load_fund_alert_config(_write_config(tmp_path, values))
    assert config.enabled
    assert config.drop_threshold_pct == 3.0
    assert config.max_quote_age_seconds == 300.0
    assert config.openclaw.base_url == "http://127.0.0.1:18789"
    assert config.openclaw.timeout_seconds == 15.0
    assert config.openclaw.token == "private-test-token"
    assert "private-test-token" not in repr(config)
    assert config.routes == (FundAlertRoute("alice", "telegram", "private-chat", "primary"),)
    with pytest.raises(FrozenInstanceError):
        config.enabled = False
    with pytest.raises(FrozenInstanceError):
        config.routes[0].target = "another-chat"


@pytest.mark.parametrize("enabled", ["true", "false", 0, 1, None, [], {}])
def test_enabled_must_be_a_boolean(tmp_path, enabled):
    values = _valid_values()
    values["fund_alerts"]["enabled"] = enabled
    with pytest.raises(ValueError, match="enabled"):
        load_fund_alert_config(_write_config(tmp_path, values))


@pytest.mark.parametrize(
    ("section", "name", "invalid"),
    [
        ("fund_alerts", "drop_threshold_pct", 0),
        ("fund_alerts", "drop_threshold_pct", -3),
        ("fund_alerts", "drop_threshold_pct", 100.1),
        ("fund_alerts", "drop_threshold_pct", True),
        ("fund_alerts", "drop_threshold_pct", "3"),
        ("fund_alerts", "drop_threshold_pct", float("inf")),
        ("fund_alerts", "drop_threshold_pct", float("nan")),
        ("fund_alerts", "max_quote_age_seconds", 0),
        ("fund_alerts", "max_quote_age_seconds", 3601),
        ("fund_alerts", "max_quote_age_seconds", float("nan")),
        ("openclaw", "timeout_seconds", 0),
        ("openclaw", "timeout_seconds", 121),
        ("openclaw", "timeout_seconds", True),
        ("openclaw", "timeout_seconds", float("inf")),
    ],
)
def test_invalid_numeric_options_are_rejected(tmp_path, section, name, invalid):
    values = _valid_values()
    values[section][name] = invalid
    with pytest.raises(ValueError, match=name):
        load_fund_alert_config(_write_config(tmp_path, values))


@pytest.mark.parametrize(
    "url",
    [
        "",
        "ftp://host",
        "http:///missing-host",
        "http://user:private-url-secret@host",
        "https://host/?token=private-url-secret",
        "https://host/#private-url-secret",
        "https://host?",
        "https://host#",
        "http://host:70000",
        "http://[invalid",
        "http://host\n.invalid",
    ],
)
def test_invalid_url_is_rejected_without_echoing_credentials(tmp_path, url):
    values = _valid_values()
    values["openclaw"]["base_url"] = url
    with pytest.raises(ValueError) as caught:
        load_fund_alert_config(_write_config(tmp_path, values))
    assert "private-url-secret" not in str(caught.value)
    assert "private-test-token" not in str(caught.value)


@pytest.mark.parametrize("token", ["", "   ", None, True, 123])
def test_enabled_requires_a_nonempty_string_token(tmp_path, token):
    values = _valid_values()
    values["openclaw"]["token"] = token
    with pytest.raises(ValueError, match="token"):
        load_fund_alert_config(_write_config(tmp_path, values))


@pytest.mark.parametrize("field", ["username", "channel", "target"])
def test_route_fields_must_be_nonempty(tmp_path, field):
    values = _valid_values()
    values["fund_alerts"]["routes"][0][field] = "   "
    with pytest.raises(ValueError, match=field):
        load_fund_alert_config(_write_config(tmp_path, values))


def test_duplicate_routes_are_rejected_after_whitespace_normalization(tmp_path):
    values = _valid_values()
    values["fund_alerts"]["routes"].append(
        {"username": " alice ", "channel": "telegram", "target": "private-chat"}
    )
    with pytest.raises(ValueError, match="重复"):
        load_fund_alert_config(_write_config(tmp_path, values))


def test_one_user_can_have_distinct_routes(tmp_path):
    values = _valid_values()
    values["fund_alerts"]["routes"].append(
        {"username": "alice", "channel": "feishu", "target": "private-group"}
    )
    assert len(load_fund_alert_config(_write_config(tmp_path, values)).routes) == 2


@pytest.mark.parametrize("routes", [[], None, {}, "private-target", [None]])
def test_enabled_requires_nonempty_route_objects(tmp_path, routes):
    values = _valid_values()
    values["fund_alerts"]["routes"] = routes
    with pytest.raises(ValueError):
        load_fund_alert_config(_write_config(tmp_path, values))


@pytest.mark.parametrize("values", [[], "private-value", {"openclaw": []}, {"fund_alerts": []}])
def test_invalid_top_level_structure_is_rejected(tmp_path, values):
    with pytest.raises(ValueError):
        load_fund_alert_config(_write_config(tmp_path, values))


def test_yaml_error_does_not_echo_secrets(tmp_path):
    path = tmp_path / "invalid.yaml"
    path.write_text("openclaw: [private-test-token", encoding="utf-8")
    with pytest.raises(ValueError) as caught:
        load_fund_alert_config(path)
    assert "private-test-token" not in str(caught.value)


def test_disabled_configuration_can_omit_gateway_credentials_and_routes(tmp_path):
    config = load_fund_alert_config(_write_config(tmp_path, {"fund_alerts": {"enabled": False}}))
    assert not config.enabled
    assert config.routes == ()

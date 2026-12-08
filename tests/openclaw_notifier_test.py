import json
from unittest.mock import Mock

import pytest
import requests

from src.openclaw_notifier import (
    OpenClawConfig,
    OpenClawNotificationError,
    send_openclaw_message,
)


@pytest.fixture
def config():
    return OpenClawConfig(
        base_url="https://gateway.example/private/", token="unit-test-private-token", timeout_seconds=7.5
    )


def _mock_post(monkeypatch, result=None, *, status_code=200, payload=None):
    response = Mock(status_code=status_code)
    response.json.return_value = payload if payload is not None else {"ok": True, "result": result}
    post = Mock(return_value=response)
    monkeypatch.setattr("src.openclaw_notifier.requests.post", post)
    return post


def _send(config, **kwargs):
    return send_openclaw_message(config, channel="telegram", target="123456", message="基金跌幅 -3.21%", **kwargs)


def test_posts_direct_message_with_explicit_routing(monkeypatch, config):
    post = _mock_post(
        monkeypatch,
        {"details": {"messageDelivery": {"status": "settled", "partialDelivery": False}}},
    )

    assert _send(config, account_id="investment") is None

    post.assert_called_once_with(
        "https://gateway.example/private/tools/invoke",
        headers={"Authorization": "Bearer unit-test-private-token", "Content-Type": "application/json"},
        json={"tool": "message", "args": {
            "action": "send", "channel": "telegram", "target": "123456",
            "message": "基金跌幅 -3.21%", "accountId": "investment",
        }},
        timeout=7.5,
        allow_redirects=False,
    )


def test_omits_empty_optional_account(monkeypatch, config):
    post = _mock_post(monkeypatch, {"details": {"deliveryStatus": "sent", "messageId": "42"}})
    _send(config)
    assert "accountId" not in post.call_args.kwargs["json"]["args"]


@pytest.mark.parametrize("result", [
    {"content": [{"type": "text", "text": json.dumps({"channel": "telegram", "to": "123456", "messageId": "42"})}],
     "details": {"channel": "telegram", "to": "123456", "messageId": "42"}},
    {"content": [{"type": "text", "text": '{"ok":true,"messageId":"42"}'}]},
    {"details": {"messageId": 42}},
    {"details": {"deliveryStatus": "sent"}},
])
def test_accepts_legacy_provider_receipts(monkeypatch, config, result):
    _mock_post(monkeypatch, result)
    assert _send(config) is None


@pytest.mark.parametrize("result", [
    {"isError": True, "details": {"messageId": "42"}},
    {"details": {"isError": True, "messageId": "42"}},
    {"content": [{"type": "text", "text": '{"isError":true,"messageId":"42"}'}]},
    {"details": {"messageDelivery": {"status": "settled", "partialDelivery": True}}},
    {"details": {"deliveryStatus": "suppressed", "messageId": "42"}},
    {"details": {"deliveryStatus": "queued", "messageId": "42"}},
    {"details": {"deliveryStatus": "failed", "messageId": "42"}},
    {"details": {"dryRun": True, "messageId": "42"}},
    {"details": {"messageId": "suppressed"}},
    {"details": {"ok": False, "messageId": "42"}},
    {"details": {"error": "private response", "messageId": "42"}},
    {"details": {"messageId": "42", "payload": {"sentBeforeError": True}}},
    {"details": {"delivered": False, "messageId": "42"}},
    {"details": {"ok": True}},
    {"content": [{"type": "text", "text": "accepted"}]},
    None,
])
def test_rejects_failed_partial_suppressed_or_unconfirmed_delivery(monkeypatch, config, result):
    _mock_post(monkeypatch, result)
    with pytest.raises(OpenClawNotificationError, match="did not confirm"):
        _send(config)


@pytest.mark.parametrize("payload", [
    {"ok": False, "error": {"message": "private response"}},
    {"ok": True, "isError": True, "result": {"messageId": "42"}},
    {"ok": "true", "result": {"messageId": "42"}},
    [],
])
def test_rejects_invalid_gateway_envelope(monkeypatch, config, payload):
    _mock_post(monkeypatch, payload=payload)
    with pytest.raises(OpenClawNotificationError):
        _send(config)


@pytest.mark.parametrize("status_code", [201, 301, 401, 403, 404, 429, 500])
def test_rejects_non_200_without_reading_response_body(monkeypatch, config, status_code):
    post = _mock_post(monkeypatch, {"messageId": "42"}, status_code=status_code)
    with pytest.raises(OpenClawNotificationError, match=f"HTTP {status_code}"):
        _send(config)
    post.return_value.json.assert_not_called()


@pytest.mark.parametrize("exception_type", [requests.Timeout, requests.ConnectionError, ValueError])
def test_transport_errors_are_sanitized_and_never_retried(monkeypatch, config, exception_type):
    private_text = f"{config.token} at {config.base_url} private response body"
    post = Mock(side_effect=exception_type(private_text))
    monkeypatch.setattr("src.openclaw_notifier.requests.post", post)
    with pytest.raises(OpenClawNotificationError) as error:
        _send(config)
    assert config.token not in str(error.value)
    assert config.base_url not in str(error.value)
    assert "private response body" not in str(error.value)
    assert error.value.__suppress_context__ is True
    post.assert_called_once()


def test_invalid_json_is_sanitized(monkeypatch, config):
    post = _mock_post(monkeypatch)
    post.return_value.json.side_effect = ValueError(config.token + config.base_url)
    with pytest.raises(OpenClawNotificationError, match="invalid response") as error:
        _send(config)
    assert config.token not in str(error.value)
    assert config.base_url not in str(error.value)


@pytest.mark.parametrize("overrides", [
    {"base_url": ""}, {"base_url": "file:///tmp/gateway"},
    {"base_url": "https://name:secret@gateway.example"},
    {"base_url": "https://gateway.example?token=secret"},
    {"base_url": "https://gateway.example/#secret"},
    {"base_url": "https://gateway.example:invalid"},
    {"token": ""}, {"token": "secret\nheader"}, {"token": "密钥"},
    {"timeout_seconds": 0}, {"timeout_seconds": -1},
    {"timeout_seconds": float("nan")}, {"timeout_seconds": float("inf")},
    {"timeout_seconds": True},
])
def test_invalid_configuration_fails_before_http(monkeypatch, config, overrides):
    post = _mock_post(monkeypatch)
    values = {"base_url": config.base_url, "token": config.token, "timeout_seconds": config.timeout_seconds}
    values.update(overrides)
    with pytest.raises(OpenClawNotificationError, match="configuration is invalid"):
        _send(OpenClawConfig(**values))
    post.assert_not_called()


def test_token_is_hidden_in_configuration_repr(config):
    assert config.token not in repr(config)


@pytest.mark.parametrize("field", ["channel", "target", "message"])
def test_empty_required_message_parameters_fail_before_http(monkeypatch, config, field):
    post = _mock_post(monkeypatch)
    values = {"channel": "telegram", "target": "123456", "message": "跌幅通知"}
    values[field] = "  "
    with pytest.raises(OpenClawNotificationError, match="parameters are invalid"):
        send_openclaw_message(config, **values)
    post.assert_not_called()

import os

from wakeflow.infrastructure.observability import safe_error


def test_safe_error_redacts_deepseek_key(monkeypatch) -> None:
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-real-secret")
    error = RuntimeError("request failed with sk-real-secret\nand a newline")
    sanitized = safe_error(error)
    assert "sk-real-secret" not in sanitized
    assert "[redacted]" in sanitized
    assert "\n" not in sanitized


def test_safe_error_is_bounded(monkeypatch) -> None:
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    assert len(safe_error(RuntimeError("x" * 5000))) <= 2000
    assert os.environ.get("DEEPSEEK_API_KEY") is None

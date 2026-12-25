import os
import re


def safe_error(error: BaseException) -> str:
    """Return a bounded error summary without the configured API key."""

    text = re.sub(r"\s+", " ", str(error)).strip()
    secret = os.environ.get("DEEPSEEK_API_KEY")
    if secret:
        text = text.replace(secret, "[redacted]")
    text = re.sub(r"sk-[A-Za-z0-9_-]+", "[redacted]", text)
    return f"{type(error).__name__}: {text}"[:2000]

from langchain_deepseek import ChatDeepSeek

from wakeflow.config import Settings


def create_model(settings: Settings) -> ChatDeepSeek:
    """Build the model client; DEEPSEEK_API_KEY is read by the integration."""

    return ChatDeepSeek(
        model=settings.model,
        max_retries=2,
    )

from functools import lru_cache
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Process configuration loaded from WAKEFLOW_* environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="WAKEFLOW_",
        env_file=".env",
        extra="ignore",
    )

    database_url: str = "postgresql+asyncpg://wakeflow:wakeflow@localhost:5432/wakeflow"
    model: str = "deepseek-flash"
    workspace_root: Path = Path("./data/workspace")
    conversation_id: str = "local-main"
    inbox_id: str = "inbox_local"
    langgraph_thread_id: str = "thread_local_main"
    run_poll_interval: float = Field(default=1.0, gt=0)
    run_lease_seconds: float = Field(default=60, gt=0)
    run_heartbeat_seconds: float = Field(default=15, gt=0)
    run_max_attempts: int = Field(default=5, ge=1)
    run_batch_size: int = Field(default=10, ge=1, le=100)
    notice_content_limit: int = Field(default=12_000, ge=1)

    @property
    def absolute_workspace_root(self) -> Path:
        return self.workspace_root.expanduser().resolve()

    @property
    def langgraph_database_url(self) -> str:
        """Return a psycopg DSN whose objects live outside the app schema."""

        parts = urlsplit(self.database_url)
        scheme = parts.scheme.replace("+asyncpg", "")
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        query["options"] = "-csearch_path=langgraph"
        return urlunsplit((scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


@lru_cache
def get_settings() -> Settings:
    return Settings()

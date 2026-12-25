from urllib.parse import parse_qs, urlsplit

from wakeflow.config import Settings
from wakeflow.infrastructure.db.inboxes import retry_delay


def test_langgraph_dsn_uses_postgresql_and_langgraph_schema() -> None:
    settings = Settings(database_url="postgresql+asyncpg://user:pass@localhost:5432/example")
    dsn = settings.langgraph_database_url
    parts = urlsplit(dsn)
    assert parts.scheme == "postgresql"
    assert parse_qs(parts.query)["options"] == ["-csearch_path=langgraph"]


def test_workspace_is_absolute(tmp_path) -> None:
    settings = Settings(workspace_root=tmp_path / "workspace")
    assert settings.absolute_workspace_root.is_absolute()


def test_retry_delay_is_bounded() -> None:
    assert retry_delay(1) == 1
    assert retry_delay(2) == 2
    assert retry_delay(3) == 4
    assert retry_delay(100) == 60

import os
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from testcontainers.community.postgres import PostgresContainer

from wakeflow.config import Settings, get_settings
from wakeflow.infrastructure.db.database import Database

# The fixture explicitly stops its PostgreSQL container. Avoid Ryuk's Docker
# Desktop port-mapping race while retaining deterministic fixture cleanup.
os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

pytestmark = pytest.mark.integration


def as_asyncpg_url(url: str) -> str:
    parts = urlsplit(url)
    return urlunsplit(("postgresql+asyncpg", parts.netloc, parts.path, parts.query, parts.fragment))


@pytest.fixture(scope="session")
def settings() -> Iterator[Settings]:
    previous_url = os.environ.get("WAKEFLOW_DATABASE_URL")
    container = None
    if os.environ.get("WAKEFLOW_TEST_DATABASE_URL"):
        url = os.environ["WAKEFLOW_TEST_DATABASE_URL"]
    else:
        container = PostgresContainer("postgres:17-alpine")
        container.start()
        url = as_asyncpg_url(container.get_connection_url())
    os.environ["WAKEFLOW_DATABASE_URL"] = url
    get_settings.cache_clear()
    configured = get_settings()

    root = Path(__file__).resolve().parents[2]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "migrations"))
    command.upgrade(config, "head")

    yield configured

    get_settings.cache_clear()
    if previous_url is None:
        os.environ.pop("WAKEFLOW_DATABASE_URL", None)
    else:
        os.environ["WAKEFLOW_DATABASE_URL"] = previous_url
    if container is not None:
        container.stop()


@pytest.fixture
async def database(settings: Settings) -> AsyncIterator[Database]:
    db = Database(settings.database_url)
    async with db.engine.begin() as connection:
        await connection.execute(
            text("TRUNCATE app.outbox_messages, app.inbox_events, app.runs, app.inboxes CASCADE")
        )
    try:
        yield db
    finally:
        await db.close()

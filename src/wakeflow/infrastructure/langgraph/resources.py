from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from deepagents.backends.utils import create_file_data
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.store.postgres.aio import AsyncPostgresStore

from wakeflow.agent.backends import DEFAULT_MEMORY, MEMORY_NAMESPACE
from wakeflow.agent.factory import AgentFactory
from wakeflow.config import Settings


@dataclass(slots=True)
class LangGraphResources:
    store: Any
    checkpointer: Any
    agent_factory: AgentFactory


@asynccontextmanager
async def open_langgraph_resources(settings: Settings) -> AsyncIterator[LangGraphResources]:
    """Open persistent checkpointer/store connections for a worker process."""

    async with (
        AsyncPostgresStore.from_conn_string(settings.langgraph_database_url) as store,
        AsyncPostgresSaver.from_conn_string(settings.langgraph_database_url) as checkpointer,
    ):
        await store.setup()
        await checkpointer.setup()
        if await store.aget(MEMORY_NAMESPACE, "/AGENTS.md") is None:
            await store.aput(
                MEMORY_NAMESPACE,
                "/AGENTS.md",
                create_file_data(DEFAULT_MEMORY),
            )
        yield LangGraphResources(
            store=store,
            checkpointer=checkpointer,
            agent_factory=AgentFactory(
                settings,
                store=store,
                checkpointer=checkpointer,
            ),
        )

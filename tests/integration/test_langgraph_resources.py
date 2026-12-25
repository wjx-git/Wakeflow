import pytest

from wakeflow.agent.backends import MEMORY_NAMESPACE
from wakeflow.config import Settings
from wakeflow.infrastructure.langgraph.resources import open_langgraph_resources

pytestmark = pytest.mark.integration


async def test_postgres_checkpointer_store_and_memory_bootstrap(settings: Settings) -> None:
    async with open_langgraph_resources(settings) as resources:
        item = await resources.store.aget(MEMORY_NAMESPACE, "/AGENTS.md")
        assert item is not None
        assert item.value["content"]
        assert resources.checkpointer is not None

    async with open_langgraph_resources(settings) as resources:
        item = await resources.store.aget(MEMORY_NAMESPACE, "/AGENTS.md")
        assert item is not None

from deepagents.backends import CompositeBackend
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.store.memory import InMemoryStore

from wakeflow.agent.backends import create_backend
from wakeflow.agent.factory import AgentFactory
from wakeflow.config import Settings


def test_backend_has_persistent_memory_and_workspace_routes(tmp_path) -> None:
    backend = create_backend(Settings(workspace_root=tmp_path / "workspace"))
    assert isinstance(backend, CompositeBackend)
    assert set(backend.routes) == {"/memories/", "/workspace/"}


def test_deep_agent_can_be_constructed_without_calling_model(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("DEEPSEEK_API_KEY", "test-key-not-used")
    settings = Settings(workspace_root=tmp_path / "workspace")
    factory = AgentFactory(
        settings,
        store=InMemoryStore(),
        checkpointer=InMemorySaver(),
    )
    agent = factory.create([])
    assert agent is not None
    assert settings.absolute_workspace_root.is_dir()

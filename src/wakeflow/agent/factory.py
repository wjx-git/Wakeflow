from collections.abc import Sequence
from typing import Any

from deepagents import create_deep_agent

from wakeflow.agent.backends import create_backend
from wakeflow.agent.model import create_model
from wakeflow.config import Settings

SYSTEM_PROMPT = """You are Wakeflow, a durable local personal assistant.

You run only when an event arrives. State is persisted between runs.
Use the built-in filesystem tools when useful. Persistent user memories live under
/memories/ and durable files belong under /workspace/.

For each batch of input events, produce one useful user-facing response by calling
notify_user exactly once. Do not assume that a final assistant message is visible to
the user without that tool. Keep notices concise, report only completed work as done,
and never expose secrets or internal stack traces.
"""


class AgentFactory:
    def __init__(self, settings: Settings, *, store: Any, checkpointer: Any) -> None:
        self.settings = settings
        self.store = store
        self.checkpointer = checkpointer

    def create(self, tools: Sequence[Any]) -> Any:
        self.settings.absolute_workspace_root.mkdir(parents=True, exist_ok=True)
        return create_deep_agent(
            model=create_model(self.settings),
            tools=tools,
            system_prompt=SYSTEM_PROMPT,
            memory=["/memories/AGENTS.md"],
            backend=create_backend(self.settings),
            checkpointer=self.checkpointer,
            store=self.store,
            subagents=[],
            name="wakeflow",
        )

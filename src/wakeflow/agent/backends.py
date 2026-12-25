from deepagents.backends import (
    CompositeBackend,
    FilesystemBackend,
    StateBackend,
    StoreBackend,
)

from wakeflow.config import Settings

MEMORY_NAMESPACE = ("wakeflow", "local-user")
DEFAULT_MEMORY = """# Wakeflow long-term instructions

- Be concise and honest about what has actually completed.
- Do not store credentials, API keys, tokens, or secrets in memory.
- Do not duplicate queryable task or notification state into memory.
- Save only durable user preferences, corrections, and long-term context here.
"""


def create_backend(settings: Settings) -> CompositeBackend:
    return CompositeBackend(
        default=StateBackend(),
        routes={
            "/memories/": StoreBackend(namespace=lambda _runtime: MEMORY_NAMESPACE),
            "/workspace/": FilesystemBackend(
                root_dir=str(settings.absolute_workspace_root),
                virtual_mode=True,
            ),
        },
    )

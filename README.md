# Wakeflow

Wakeflow is a durable, event-driven personal agent.

The first milestone implements the user-message loop:

```text
CLI → Inbox → leased Run Worker → DeepAgents → Outbox → CLI
                         │
                         └→ PostgreSQL checkpointer + long-term memory
```

## Prerequisites

- Python 3.12 or 3.13
- Docker with Compose
- [uv](https://docs.astral.sh/uv/)
- A DeepSeek API key for real model calls

## Setup

```bash
uv sync
docker compose up -d postgres
export DEEPSEEK_API_KEY='your-key'  # or use your local secret manager
uv run wakeflow init-db
```

Never commit the API key or place it in agent memory, notices, or workspace files.

## Run

Start the worker in one terminal:

```bash
uv run wakeflow run-worker
```

Submit a message from another terminal:

```bash
uv run wakeflow say "你好，介绍一下你自己"
uv run wakeflow notices --follow
```

Or use the interactive client:

```bash
uv run wakeflow chat
```

Useful commands:

```bash
uv run wakeflow say "..." --request-id stable-client-key
uv run wakeflow run-worker --once
uv run wakeflow runs
uv run wakeflow run show <run_id>
uv run wakeflow notices --all
```

## Reliability properties

- `source + source_event_id` makes CLI submission idempotent.
- One expiring database lease serializes runs on the local LangGraph thread.
- Worker heartbeats renew the lease; an expired lease makes abandoned events retryable.
- Stable LangGraph message IDs prevent duplicate conversation entries on retry.
- Outbox deduplication prevents repeated notices when the same input batch is recovered.
- Model/tool failures use bounded exponential retries and eventually dead-letter events.

The system targets **at-least-once processing**, not global exactly-once execution across PostgreSQL, DeepSeek, and the filesystem.

## Tests

Unit tests do not call DeepSeek. Integration tests use a disposable PostgreSQL test container:

```bash
uv run pytest
```

To use an existing disposable development database instead of starting another container, set
`WAKEFLOW_TEST_DATABASE_URL=postgresql+asyncpg://user:password@localhost:5432/database`.
Integration tests truncate Wakeflow's application tables, so never point this at real data.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full M1–M4 design. M1 is the current implementation target; durable background tasks, timers, and tool approvals belong to later milestones.

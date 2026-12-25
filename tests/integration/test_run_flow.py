from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import func, select, update

from wakeflow.config import Settings
from wakeflow.domain.events import new_user_message
from wakeflow.errors import EventConflictError
from wakeflow.infrastructure.db.database import Database
from wakeflow.infrastructure.db.inboxes import InboxRepository
from wakeflow.infrastructure.db.models import Inbox, InboxEvent, OutboxMessage
from wakeflow.infrastructure.db.notices import NoticeRepository
from wakeflow.infrastructure.db.runs import RunRepository
from wakeflow.workers.run_worker import RunWorker


class FakeAgent:
    def __init__(self, tools: list[Any], behavior: str) -> None:
        self.tools = tools
        self.behavior = behavior

    async def ainvoke(self, input_data: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
        assert config["configurable"]["thread_id"] == "thread_local_main"
        assert input_data["messages"][0]["id"].startswith("evt_")
        if self.behavior in {"tool", "notice_then_crash"}:
            notify = next(tool for tool in self.tools if tool.name == "notify_user")
            await notify.ainvoke({"content": "你好，这是 Wakeflow。"})
        if self.behavior in {"fail", "notice_then_crash"}:
            raise RuntimeError("simulated model failure")
        if self.behavior == "empty":
            return {"messages": []}
        return {"messages": [{"role": "assistant", "content": "fallback response"}]}


class FakeAgentFactory:
    def __init__(self, behavior: str = "fallback") -> None:
        self.behavior = behavior

    def create(self, tools: list[Any]) -> FakeAgent:
        return FakeAgent(tools, self.behavior)


class FakeResources:
    def __init__(self, behavior: str = "fallback") -> None:
        self.agent_factory = FakeAgentFactory(behavior)


async def submit(database: Database, settings: Settings, request_id: str = "request-1"):
    return await InboxRepository(database).append_event(
        new_user_message("你好", request_id),
        settings.inbox_id,
        settings.langgraph_thread_id,
    )


async def test_duplicate_submission_creates_one_event(
    database: Database, settings: Settings
) -> None:
    first, created_first = await submit(database, settings)
    second, created_second = await submit(database, settings)
    third, created_third = await submit(database, settings)
    assert created_first is True
    assert created_second is False
    assert created_third is False
    assert first.id == second.id == third.id


async def test_idempotency_key_cannot_be_reused_with_different_content(
    database: Database, settings: Settings
) -> None:
    await submit(database, settings)
    with pytest.raises(EventConflictError):
        await InboxRepository(database).append_event(
            new_user_message("different content", "request-1"),
            settings.inbox_id,
            settings.langgraph_thread_id,
        )


async def test_inbox_lease_is_exclusive(database: Database, settings: Settings) -> None:
    repository = InboxRepository(database)
    await repository.ensure_inbox(
        settings.inbox_id, settings.conversation_id, settings.langgraph_thread_id
    )
    first = await repository.acquire_lease(settings.inbox_id, "worker-a", 60, 5)
    second = await repository.acquire_lease(settings.inbox_id, "worker-b", 60, 5)
    assert first is not None
    assert second is None


async def test_worker_processes_message_and_fallback_notice(
    database: Database, settings: Settings
) -> None:
    event, _ = await submit(database, settings)
    worker = RunWorker(database, settings)
    assert await worker.process_once(FakeResources()) is True

    runs = await RunRepository(database).list_runs(settings.inbox_id)
    notices = await NoticeRepository(database).list_notices(settings.inbox_id)
    async with database.session() as session:
        stored_event = await session.get(InboxEvent, event.id)
    assert runs[0].status == "completed"
    assert runs[0].outcome == "completed"
    assert len(notices) == 1
    assert notices[0].content == "fallback response"
    assert stored_event.status == "done"
    assert stored_event.attempts == 1


async def test_failed_run_is_retryable(database: Database, settings: Settings) -> None:
    event, _ = await submit(database, settings)
    worker = RunWorker(database, settings)
    await worker.process_once(FakeResources("fail"))

    run = (await RunRepository(database).list_runs(settings.inbox_id))[0]
    assert run.status == "retry_scheduled"
    assert "simulated model failure" in (run.error or "")
    async with database.session() as session:
        stored_event = await session.get(InboxEvent, event.id)
        assert stored_event is not None
        assert stored_event.status == "retry_scheduled"
        assert stored_event.attempts == 1


async def test_retry_limit_moves_event_to_dead_letter(
    database: Database, settings: Settings
) -> None:
    settings = settings.model_copy(update={"run_max_attempts": 1})
    event, _ = await submit(database, settings)
    await RunWorker(database, settings).process_once(FakeResources("fail"))

    run = (await RunRepository(database).list_runs(settings.inbox_id))[0]
    assert run.status == "failed"
    async with database.session() as session:
        stored_event = await session.get(InboxEvent, event.id)
        assert stored_event is not None
        assert stored_event.status == "dead_letter"


async def test_expired_worker_lease_is_recovered(database: Database, settings: Settings) -> None:
    event, _ = await submit(database, settings)
    inboxes = InboxRepository(database)
    runs = RunRepository(database)
    inbox = await inboxes.acquire_lease(settings.inbox_id, "crashed-worker", 60, 5)
    assert inbox is not None
    claimed = await runs.start_run(inbox, "crashed-worker", 10)
    assert claimed is not None

    async with database.session() as session:
        await session.execute(
            update(Inbox)
            .where(Inbox.id == settings.inbox_id)
            .values(lease_expires_at=datetime.now(UTC) - timedelta(seconds=1))
        )

    recovered_inbox = await inboxes.acquire_lease(settings.inbox_id, "new-worker", 60, 5)
    assert recovered_inbox is not None
    old_run = await runs.get_run(claimed.run.id)
    assert old_run is not None and old_run.status == "retry_scheduled"
    async with database.session() as session:
        recovered_event = await session.get(InboxEvent, event.id)
        assert recovered_event is not None
        assert recovered_event.status == "retry_scheduled"
        assert recovered_event.attempts == 1


async def test_recovery_does_not_duplicate_committed_notice(
    database: Database, settings: Settings
) -> None:
    event, _ = await submit(database, settings)
    worker = RunWorker(database, settings)
    await worker.process_once(FakeResources("notice_then_crash"))

    async with database.session() as session:
        stored = await session.get(InboxEvent, event.id)
        assert stored is not None
        stored.available_at = datetime.now(UTC)
    await worker.process_once(FakeResources("tool"))

    async with database.session() as session:
        count = await session.scalar(select(func.count()).select_from(OutboxMessage))
        stored = await session.get(InboxEvent, event.id)
    assert count == 1
    assert stored is not None and stored.status == "done"

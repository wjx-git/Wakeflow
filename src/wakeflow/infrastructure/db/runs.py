from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from wakeflow.errors import LeaseLostError
from wakeflow.infrastructure.db.database import Database
from wakeflow.infrastructure.db.inboxes import retry_delay
from wakeflow.infrastructure.db.models import Inbox, InboxEvent, Run, new_id


@dataclass(slots=True)
class ClaimedRun:
    run: Run
    events: list[InboxEvent]


class RunRepository:
    def __init__(self, database: Database) -> None:
        self.database = database

    @staticmethod
    async def _check_lease(session: AsyncSession, inbox_id: str, owner: str) -> None:
        leased = await session.scalar(
            select(Inbox.id).where(
                Inbox.id == inbox_id,
                Inbox.lease_owner == owner,
                Inbox.lease_expires_at > func.now(),
            )
        )
        if leased is None:
            raise LeaseLostError(f"Inbox {inbox_id} lease is not owned by {owner}")

    async def start_run(self, inbox: Inbox, owner: str, batch_size: int) -> ClaimedRun | None:
        async with self.database.session() as session:
            await self._check_lease(session, inbox.id, owner)
            events = list(
                await session.scalars(
                    select(InboxEvent)
                    .where(
                        InboxEvent.inbox_id == inbox.id,
                        InboxEvent.status.in_(["pending", "retry_scheduled"]),
                        InboxEvent.available_at <= func.now(),
                    )
                    .order_by(InboxEvent.created_at, InboxEvent.id)
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            if not events:
                return None
            run = Run(
                id=new_id("run"),
                inbox_id=inbox.id,
                langgraph_thread_id=inbox.langgraph_thread_id,
                status="running",
                started_at=await session.scalar(select(func.now())),
            )
            session.add(run)
            await session.flush()
            for event in events:
                event.status = "processing"
                event.attempts += 1
                event.run_id = run.id
                event.last_error = None
            return ClaimedRun(run=run, events=events)

    async def complete_run(self, claimed: ClaimedRun, owner: str, outcome: str) -> None:
        async with self.database.session() as session:
            await self._check_lease(session, claimed.run.inbox_id, owner)
            run = await session.get(Run, claimed.run.id, with_for_update=True)
            if run is None or run.status != "running":
                raise LeaseLostError("Run is no longer active")
            run.status = "completed"
            run.outcome = outcome
            run.finished_at = await session.scalar(select(func.now()))
            for item in claimed.events:
                event = await session.get(InboxEvent, item.id, with_for_update=True)
                if event is not None and event.status == "processing":
                    event.status = "done"
                    event.processed_at = run.finished_at

    async def fail_run(
        self, claimed: ClaimedRun, owner: str, error: str, max_attempts: int
    ) -> None:
        async with self.database.session() as session:
            await self._check_lease(session, claimed.run.inbox_id, owner)
            run = await session.get(Run, claimed.run.id, with_for_update=True)
            if run is None or run.status != "running":
                raise LeaseLostError("Run is no longer active")
            now = await session.scalar(select(func.now()))
            if now is None:  # pragma: no cover - PostgreSQL always returns now()
                raise RuntimeError("Database did not return a timestamp")
            retry_any = False
            for item in claimed.events:
                event = await session.get(InboxEvent, item.id, with_for_update=True)
                if event is None or event.status != "processing":
                    continue
                if event.attempts < max_attempts:
                    event.status = "retry_scheduled"
                    event.available_at = now + timedelta(seconds=retry_delay(event.attempts))
                    retry_any = True
                else:
                    event.status = "dead_letter"
                event.last_error = error
            run.status = "retry_scheduled" if retry_any else "failed"
            run.error = error
            run.finished_at = now

    async def list_runs(self, inbox_id: str, limit: int = 20) -> list[Run]:
        async with self.database.session() as session:
            return list(
                await session.scalars(
                    select(Run)
                    .where(Run.inbox_id == inbox_id)
                    .order_by(Run.created_at.desc())
                    .limit(limit)
                )
            )

    async def get_run(self, run_id: str) -> Run | None:
        async with self.database.session() as session:
            return await session.get(Run, run_id)

    async def list_run_events(self, run_id: str) -> list[InboxEvent]:
        async with self.database.session() as session:
            return list(
                await session.scalars(
                    select(InboxEvent)
                    .where(InboxEvent.run_id == run_id)
                    .order_by(InboxEvent.created_at)
                )
            )

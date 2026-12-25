from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from wakeflow.domain.events import EventEnvelope
from wakeflow.errors import EventConflictError
from wakeflow.infrastructure.db.database import Database
from wakeflow.infrastructure.db.models import Inbox, InboxEvent


def retry_delay(attempts: int) -> float:
    return float(min(2 ** max(0, attempts - 1), 60))


class InboxRepository:
    def __init__(self, database: Database) -> None:
        self.database = database

    async def _ensure_inbox(
        self,
        session: AsyncSession,
        *,
        inbox_id: str,
        conversation_id: str,
        thread_id: str,
    ) -> Inbox:
        await session.execute(
            insert(Inbox)
            .values(
                id=inbox_id,
                conversation_id=conversation_id,
                langgraph_thread_id=thread_id,
            )
            .on_conflict_do_nothing(constraint="pk_inboxes")
        )
        inbox = await session.scalar(select(Inbox).where(Inbox.id == inbox_id))
        if inbox is None:  # pragma: no cover - defensive database invariant
            raise RuntimeError("Inbox could not be initialized")
        return inbox

    async def ensure_inbox(self, inbox_id: str, conversation_id: str, thread_id: str) -> Inbox:
        async with self.database.session() as session:
            return await self._ensure_inbox(
                session,
                inbox_id=inbox_id,
                conversation_id=conversation_id,
                thread_id=thread_id,
            )

    async def get_inbox(self, inbox_id: str) -> Inbox | None:
        async with self.database.session() as session:
            return await session.get(Inbox, inbox_id)

    async def append_event(
        self, envelope: EventEnvelope, inbox_id: str, thread_id: str
    ) -> tuple[InboxEvent, bool]:
        async with self.database.session() as session:
            await self._ensure_inbox(
                session,
                inbox_id=inbox_id,
                conversation_id=envelope.conversation_id,
                thread_id=thread_id,
            )
            values = {
                "id": envelope.id,
                "inbox_id": inbox_id,
                "event_type": envelope.event_type.value,
                "source": envelope.source,
                "source_event_id": envelope.source_event_id,
                "payload": envelope.payload.model_dump(mode="json"),
                "status": "pending",
                "created_at": envelope.created_at,
                "available_at": envelope.created_at,
            }
            result = await session.execute(
                insert(InboxEvent)
                .values(**values)
                .on_conflict_do_nothing(constraint="uq_inbox_event_source")
                .returning(InboxEvent)
            )
            event = result.scalar_one_or_none()
            created = event is not None
            if event is None:
                event = await session.scalar(
                    select(InboxEvent).where(
                        InboxEvent.source == envelope.source,
                        InboxEvent.source_event_id == envelope.source_event_id,
                    )
                )
            if event is None:  # pragma: no cover - defensive database invariant
                raise RuntimeError("Event insert conflict could not be read")
            if event.inbox_id != inbox_id or event.payload != values["payload"]:
                raise EventConflictError(
                    "source_event_id already exists with different event content"
                )
            return event, created

    async def acquire_lease(
        self, inbox_id: str, owner: str, ttl_seconds: float, max_attempts: int
    ) -> Inbox | None:
        """Acquire an inbox lease and recover work abandoned by an expired owner."""

        async with self.database.session() as session:
            inbox = await session.scalar(
                select(Inbox).where(Inbox.id == inbox_id).with_for_update()
            )
            if inbox is None:
                return None
            now = await session.scalar(select(func.now()))
            if now is None:  # pragma: no cover - PostgreSQL always returns now()
                now = datetime.now(UTC)
            lease_active = inbox.lease_expires_at is not None and inbox.lease_expires_at > now
            if lease_active and inbox.lease_owner != owner:
                return None
            if inbox.lease_expires_at is not None and not lease_active:
                await self._recover_expired_runs(session, inbox.id, max_attempts, now)
            inbox.lease_owner = owner
            inbox.lease_expires_at = now + timedelta(seconds=ttl_seconds)
            await session.flush()
            return inbox

    async def _recover_expired_runs(
        self,
        session: AsyncSession,
        inbox_id: str,
        max_attempts: int,
        now: datetime,
    ) -> None:
        from wakeflow.infrastructure.db.models import Run

        runs = (
            await session.scalars(
                select(Run)
                .where(Run.inbox_id == inbox_id, Run.status == "running")
                .with_for_update()
            )
        ).all()
        for run in runs:
            events = (
                await session.scalars(
                    select(InboxEvent)
                    .where(InboxEvent.run_id == run.id, InboxEvent.status == "processing")
                    .with_for_update()
                )
            ).all()
            retry_any = False
            for event in events:
                if event.attempts < max_attempts:
                    event.status = "retry_scheduled"
                    event.available_at = now + timedelta(seconds=retry_delay(event.attempts))
                    event.last_error = "Worker lease expired; event scheduled for recovery"
                    retry_any = True
                else:
                    event.status = "dead_letter"
                    event.last_error = "Worker lease expired; retry limit reached"
            run.status = "retry_scheduled" if retry_any else "failed"
            run.finished_at = now
            run.error = "Worker lease expired before the run finished"

    async def renew_lease(self, inbox_id: str, owner: str, ttl_seconds: float) -> bool:
        async with self.database.session() as session:
            inbox = await session.scalar(
                select(Inbox).where(Inbox.id == inbox_id).with_for_update()
            )
            now = await session.scalar(select(func.now()))
            if (
                inbox is None
                or inbox.lease_owner != owner
                or inbox.lease_expires_at is None
                or now is None
                or inbox.lease_expires_at <= now
            ):
                return False
            inbox.lease_expires_at = now + timedelta(seconds=ttl_seconds)
            return True

    async def release_lease(self, inbox_id: str, owner: str) -> None:
        async with self.database.session() as session:
            inbox = await session.scalar(
                select(Inbox).where(Inbox.id == inbox_id).with_for_update()
            )
            if inbox is not None and inbox.lease_owner == owner:
                inbox.lease_owner = None
                inbox.lease_expires_at = None

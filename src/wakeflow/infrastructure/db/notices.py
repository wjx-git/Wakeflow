from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from wakeflow.errors import LeaseLostError
from wakeflow.infrastructure.db.database import Database
from wakeflow.infrastructure.db.models import Inbox, OutboxMessage, Run, new_id


class NoticeRepository:
    def __init__(self, database: Database) -> None:
        self.database = database

    async def create(
        self,
        *,
        inbox_id: str,
        run_id: str,
        lease_owner: str,
        content: str,
        dedupe_key: str,
        kind: str = "response",
    ) -> OutboxMessage:
        content = content.strip()
        if not content:
            raise ValueError("Notice content cannot be empty")
        async with self.database.session() as session:
            active_run = await session.scalar(
                select(Run.id)
                .join(Inbox, Inbox.id == Run.inbox_id)
                .where(
                    Run.id == run_id,
                    Run.inbox_id == inbox_id,
                    Run.status == "running",
                    Inbox.lease_owner == lease_owner,
                    Inbox.lease_expires_at > func.now(),
                )
            )
            if active_run is None:
                raise LeaseLostError("Cannot publish a notice without an active run and lease")
            result = await session.execute(
                insert(OutboxMessage)
                .values(
                    id=new_id("notice"),
                    inbox_id=inbox_id,
                    run_id=run_id,
                    kind=kind,
                    content=content,
                    dedupe_key=dedupe_key,
                    status="unread",
                )
                .on_conflict_do_nothing(constraint="uq_outbox_inbox_dedupe")
                .returning(OutboxMessage)
            )
            notice = result.scalar_one_or_none()
            if notice is None:
                notice = await session.scalar(
                    select(OutboxMessage).where(
                        OutboxMessage.inbox_id == inbox_id,
                        OutboxMessage.dedupe_key == dedupe_key,
                    )
                )
            if notice is None:  # pragma: no cover - defensive database invariant
                raise RuntimeError("Notice insert conflict could not be read")
            return notice

    async def list_notices(
        self, inbox_id: str, *, unread_only: bool = False, limit: int = 50
    ) -> list[OutboxMessage]:
        async with self.database.session() as session:
            statement = select(OutboxMessage).where(OutboxMessage.inbox_id == inbox_id)
            if unread_only:
                statement = statement.where(OutboxMessage.status == "unread")
            return list(
                await session.scalars(
                    statement.order_by(OutboxMessage.created_at, OutboxMessage.id).limit(limit)
                )
            )

    async def mark_read(self, notice_ids: list[str], inbox_id: str) -> None:
        if not notice_ids:
            return
        async with self.database.session() as session:
            notices = await session.scalars(
                select(OutboxMessage).where(
                    OutboxMessage.id.in_(notice_ids),
                    OutboxMessage.inbox_id == inbox_id,
                    OutboxMessage.status == "unread",
                )
            )
            for notice in notices:
                notice.status = "read"
                notice.read_at = await session.scalar(select(func.now()))

    async def get(self, notice_id: str) -> OutboxMessage | None:
        async with self.database.session() as session:
            return await session.get(OutboxMessage, notice_id)

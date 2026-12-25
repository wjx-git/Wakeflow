from dataclasses import dataclass, field

from langchain_core.tools import BaseTool, tool

from wakeflow.infrastructure.db.notices import NoticeRepository


@dataclass(slots=True)
class NoticeRecorder:
    notice_ids: list[str] = field(default_factory=list)


def create_notify_user_tool(
    repository: NoticeRepository,
    *,
    inbox_id: str,
    run_id: str,
    lease_owner: str,
    dedupe_key: str,
    content_limit: int,
    recorder: NoticeRecorder,
) -> BaseTool:
    @tool("notify_user")
    async def notify_user(content: str) -> str:
        """Send one user-facing response to the local Wakeflow notification outbox."""

        notice = await repository.create(
            inbox_id=inbox_id,
            run_id=run_id,
            lease_owner=lease_owner,
            content=content[:content_limit],
            dedupe_key=dedupe_key,
        )
        recorder.notice_ids.append(notice.id)
        return f"Notification queued as {notice.id}"

    return notify_user

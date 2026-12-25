from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field


class EventType(StrEnum):
    USER_MESSAGE = "user_message"
    TASK_RESULT = "task_result"
    TIMER_DUE = "timer_due"


class UserMessagePayload(BaseModel):
    kind: Literal["text"] = "text"
    text: str = Field(min_length=1, max_length=100_000)


class EventEnvelope(BaseModel):
    id: str = Field(default_factory=lambda: f"evt_{uuid4().hex}")
    event_type: EventType
    source: str
    source_event_id: str
    conversation_id: str = "local-main"
    payload: UserMessagePayload
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


def new_user_message(text: str, source_event_id: str | None = None) -> EventEnvelope:
    return EventEnvelope(
        event_type=EventType.USER_MESSAGE,
        source="cli",
        source_event_id=source_event_id or uuid4().hex,
        payload=UserMessagePayload(text=text),
    )

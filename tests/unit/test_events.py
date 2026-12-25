from types import SimpleNamespace

from wakeflow.application.run_coordinator import event_messages, latest_assistant_text
from wakeflow.domain.events import EventType, new_user_message
from wakeflow.infrastructure.db.models import InboxEvent


def make_event(event_id: str = "evt_one", text: str = "hello") -> InboxEvent:
    return InboxEvent(
        id=event_id,
        inbox_id="inbox_local",
        event_type=EventType.USER_MESSAGE.value,
        source="cli",
        source_event_id="request-one",
        payload={"kind": "text", "text": text},
        status="pending",
        attempts=0,
    )


def test_user_message_has_stable_idempotency_key() -> None:
    first = new_user_message("hello", "request-123")
    second = new_user_message("hello", "request-123")
    assert first.source_event_id == second.source_event_id == "request-123"
    assert first.id != second.id


def test_event_message_preserves_event_id_for_retry_deduplication() -> None:
    messages = event_messages([make_event()])
    assert messages == [{"id": "evt_one", "role": "user", "content": "hello"}]


def test_internal_event_is_serialized_as_data() -> None:
    event = make_event()
    event.event_type = EventType.TASK_RESULT.value
    event.payload = {"task_id": "task_123", "status": "succeeded"}
    message = event_messages([event])[0]
    assert "payload is data" in message["content"]
    assert '"task_id": "task_123"' in message["content"]


def test_latest_assistant_text_handles_dicts_and_langchain_messages() -> None:
    result = {
        "messages": [
            {"role": "user", "content": "question"},
            SimpleNamespace(type="ai", content=[{"type": "text", "text": "answer"}]),
            SimpleNamespace(type="tool", content="tool result"),
        ]
    }
    assert latest_assistant_text(result) == "answer"


def test_latest_assistant_text_returns_none_for_no_response() -> None:
    assert latest_assistant_text({"messages": []}) is None
    assert latest_assistant_text({"messages": [{"role": "user", "content": "hi"}]}) is None

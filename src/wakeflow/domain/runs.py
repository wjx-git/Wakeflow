from enum import StrEnum


class RunStatus(StrEnum):
    CLAIMED = "claimed"
    RUNNING = "running"
    COMPLETED = "completed"
    RETRY_SCHEDULED = "retry_scheduled"
    FAILED = "failed"


class RunOutcome(StrEnum):
    COMPLETED = "completed"
    NO_OUTPUT = "no_output"
    WAITING_APPROVAL = "waiting_approval"
    BACKGROUND_TASK_STARTED = "background_task_started"

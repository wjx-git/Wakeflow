import asyncio
import logging
import uuid
from typing import Any

from wakeflow.application.run_coordinator import RunCoordinator
from wakeflow.config import Settings
from wakeflow.errors import LeaseLostError
from wakeflow.infrastructure.db.database import Database
from wakeflow.infrastructure.db.inboxes import InboxRepository
from wakeflow.infrastructure.db.runs import ClaimedRun, RunRepository
from wakeflow.infrastructure.langgraph.resources import open_langgraph_resources
from wakeflow.infrastructure.observability import safe_error

logger = logging.getLogger(__name__)


class RunWorker:
    def __init__(self, database: Database, settings: Settings) -> None:
        self.database = database
        self.settings = settings
        self.inboxes = InboxRepository(database)
        self.runs = RunRepository(database)
        self.coordinator = RunCoordinator(database, settings)
        self.owner = f"run_{uuid.uuid4().hex}"
        self.stop_event = asyncio.Event()

    def stop(self) -> None:
        self.stop_event.set()

    async def _heartbeat(self) -> None:
        interval = min(
            self.settings.run_heartbeat_seconds,
            self.settings.run_lease_seconds / 3,
        )
        while True:
            await asyncio.sleep(interval)
            renewed = await self.inboxes.renew_lease(
                self.settings.inbox_id,
                self.owner,
                self.settings.run_lease_seconds,
            )
            if not renewed:
                raise LeaseLostError("Inbox lease renewal failed")

    async def _execute_with_heartbeat(self, claimed: ClaimedRun, resources: Any) -> str:
        agent_task = asyncio.create_task(
            self.coordinator.execute(claimed, self.owner, resources.agent_factory)
        )
        heartbeat_task = asyncio.create_task(self._heartbeat())
        try:
            done, _ = await asyncio.wait(
                {agent_task, heartbeat_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if heartbeat_task in done:
                agent_task.cancel()
                await asyncio.gather(agent_task, return_exceptions=True)
                await heartbeat_task
                raise LeaseLostError("Inbox heartbeat stopped unexpectedly")
            return await agent_task
        finally:
            for task in (agent_task, heartbeat_task):
                task.cancel()
            await asyncio.gather(agent_task, heartbeat_task, return_exceptions=True)

    async def process_once(self, resources: Any) -> bool:
        inbox = await self.inboxes.acquire_lease(
            self.settings.inbox_id,
            self.owner,
            self.settings.run_lease_seconds,
            self.settings.run_max_attempts,
        )
        if inbox is None:
            return False
        claimed: ClaimedRun | None = None
        try:
            claimed = await self.runs.start_run(
                inbox,
                self.owner,
                self.settings.run_batch_size,
            )
            if claimed is None:
                return False
            outcome = await self._execute_with_heartbeat(claimed, resources)
            await self.runs.complete_run(claimed, self.owner, outcome)
            logger.info(
                "Run completed",
                extra={"run_id": claimed.run.id, "outcome": str(outcome)},
            )
            return True
        except LeaseLostError as error:
            logger.warning("Run lost its lease: %s", safe_error(error))
            return claimed is not None
        except Exception as error:
            if claimed is not None:
                try:
                    await self.runs.fail_run(
                        claimed,
                        self.owner,
                        safe_error(error),
                        self.settings.run_max_attempts,
                    )
                except LeaseLostError:
                    logger.warning("Could not record failure after losing inbox lease")
            logger.error("Run failed: %s", safe_error(error))
            return claimed is not None
        finally:
            await self.inboxes.release_lease(self.settings.inbox_id, self.owner)

    async def run_forever(self) -> None:
        await self.inboxes.ensure_inbox(
            self.settings.inbox_id,
            self.settings.conversation_id,
            self.settings.langgraph_thread_id,
        )
        async with open_langgraph_resources(self.settings) as resources:
            while not self.stop_event.is_set():
                did_work = await self.process_once(resources)
                if did_work:
                    continue
                try:
                    await asyncio.wait_for(
                        self.stop_event.wait(),
                        timeout=self.settings.run_poll_interval,
                    )
                except TimeoutError:
                    pass

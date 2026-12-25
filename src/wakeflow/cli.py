import asyncio
import logging
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

import typer
from alembic import command
from alembic.config import Config

from wakeflow.config import Settings, get_settings
from wakeflow.domain.events import new_user_message
from wakeflow.errors import WakeflowError
from wakeflow.infrastructure.db.database import Database
from wakeflow.infrastructure.db.inboxes import InboxRepository
from wakeflow.infrastructure.db.notices import NoticeRepository
from wakeflow.infrastructure.db.runs import RunRepository
from wakeflow.infrastructure.langgraph.resources import open_langgraph_resources
from wakeflow.workers.run_worker import RunWorker

app = typer.Typer(
    name="wakeflow",
    help="Durable, event-driven personal agent.",
    no_args_is_help=True,
)
run_app = typer.Typer(help="Inspect agent runs.", no_args_is_help=True)
app.add_typer(run_app, name="run")


def project_root() -> Path:
    for parent in (Path.cwd(), *Path.cwd().parents):
        if (parent / "alembic.ini").is_file():
            return parent
    source_root = Path(__file__).resolve().parents[2]
    if (source_root / "alembic.ini").is_file():
        return source_root
    raise WakeflowError("Run this command from the Wakeflow project directory")


def run_async(coroutine: Coroutine[Any, Any, None]) -> None:
    try:
        asyncio.run(coroutine)
    except (WakeflowError, ValueError) as error:
        typer.secho(f"Error: {error}", err=True, fg=typer.colors.RED)
        raise typer.Exit(1) from error


async def with_database(
    settings: Settings,
    operation: Callable[[Database], Coroutine[Any, Any, None]],
) -> None:
    database = Database(settings.database_url)
    try:
        await operation(database)
    finally:
        await database.close()


@app.command("init-db")
def init_db() -> None:
    """Apply application migrations and initialize LangGraph persistence."""

    root = project_root()
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "migrations"))
    command.upgrade(config, "head")

    async def initialize() -> None:
        settings = get_settings()
        async with open_langgraph_resources(settings):
            pass
        database = Database(settings.database_url)
        try:
            await InboxRepository(database).ensure_inbox(
                settings.inbox_id,
                settings.conversation_id,
                settings.langgraph_thread_id,
            )
        finally:
            await database.close()

    run_async(initialize())
    typer.echo("Wakeflow database initialized.")


@app.command("say")
def say(
    text: Annotated[str, typer.Argument(help="Message for the agent.")],
    request_id: Annotated[
        str | None,
        typer.Option("--request-id", help="Client idempotency key; reuse it to avoid duplicates."),
    ] = None,
) -> None:
    """Submit a user message and return without running the agent."""

    settings = get_settings()
    envelope = new_user_message(text, request_id or uuid4().hex)

    async def submit() -> None:
        async def operation(database: Database) -> None:
            event, created = await InboxRepository(database).append_event(
                envelope,
                settings.inbox_id,
                settings.langgraph_thread_id,
            )
            typer.echo(f"event_id={event.id}")
            typer.echo(f"created={str(created).lower()}")

        await with_database(settings, operation)

    run_async(submit())


async def print_notices(
    repository: NoticeRepository,
    inbox_id: str,
    *,
    unread_only: bool,
    excluded_ids: set[str] | None = None,
) -> int:
    notices = await repository.list_notices(inbox_id, unread_only=unread_only)
    excluded_ids = excluded_ids or set()
    printed = 0
    unread_ids: list[str] = []
    for notice in notices:
        if notice.id in excluded_ids:
            continue
        typer.echo(f"\n[{notice.created_at.isoformat()}] {notice.id}\n{notice.content}")
        printed += 1
        if notice.status == "unread":
            unread_ids.append(notice.id)
    await repository.mark_read(unread_ids, inbox_id)
    return printed


@app.command("notices")
def notices(
    follow: Annotated[
        bool, typer.Option("--follow", "-f", help="Keep polling for notices.")
    ] = False,
    all_messages: Annotated[
        bool, typer.Option("--all", help="Include notices already read.")
    ] = False,
    poll_interval: Annotated[float, typer.Option(min=0.1)] = 1.0,
) -> None:
    """Read local agent notifications and mark unread notices as read."""

    settings = get_settings()

    async def read() -> None:
        async def operation(database: Database) -> None:
            repository = NoticeRepository(database)
            count = await print_notices(
                repository,
                settings.inbox_id,
                unread_only=not all_messages,
            )
            if count == 0 and not follow:
                typer.echo("No unread notices." if not all_messages else "No notices.")
            while follow:
                await asyncio.sleep(poll_interval)
                await print_notices(repository, settings.inbox_id, unread_only=True)

        await with_database(settings, operation)

    try:
        run_async(read())
    except KeyboardInterrupt:
        pass


@app.command("chat")
def chat(
    poll_interval: Annotated[float, typer.Option(min=0.1)] = 0.5,
) -> None:
    """Interactive CLI chat; Ctrl-C leaves background work running."""

    settings = get_settings()

    async def interact() -> None:
        async def operation(database: Database) -> None:
            inbox = InboxRepository(database)
            notice_repository = NoticeRepository(database)
            existing = await notice_repository.list_notices(settings.inbox_id)
            seen = {notice.id for notice in existing}
            await print_notices(
                notice_repository,
                settings.inbox_id,
                unread_only=True,
            )
            typer.echo("Wakeflow chat. Press Ctrl-C to exit.")
            while True:
                text = await asyncio.to_thread(typer.prompt, "You")
                if not text.strip():
                    continue
                await inbox.append_event(
                    new_user_message(text),
                    settings.inbox_id,
                    settings.langgraph_thread_id,
                )
                while True:
                    new_notices = [
                        notice
                        for notice in await notice_repository.list_notices(
                            settings.inbox_id, unread_only=True
                        )
                        if notice.id not in seen
                    ]
                    if new_notices:
                        for notice in new_notices:
                            typer.echo(f"Wakeflow: {notice.content}")
                        seen.update(notice.id for notice in new_notices)
                        await notice_repository.mark_read(
                            [notice.id for notice in new_notices], settings.inbox_id
                        )
                        break
                    await asyncio.sleep(poll_interval)

        await with_database(settings, operation)

    try:
        run_async(interact())
    except KeyboardInterrupt:
        typer.echo("\nChat closed; background work continues.")


@app.command("runs")
def list_runs(
    limit: Annotated[int, typer.Option(min=1, max=100)] = 20,
) -> None:
    """List recent agent runs."""

    settings = get_settings()

    async def read() -> None:
        async def operation(database: Database) -> None:
            runs = await RunRepository(database).list_runs(settings.inbox_id, limit)
            if not runs:
                typer.echo("No runs.")
            for run in runs:
                typer.echo(
                    f"{run.id}  {run.status:16}  {run.outcome or '-':22}  "
                    f"{run.created_at.isoformat()}"
                )

        await with_database(settings, operation)

    run_async(read())


@run_app.command("show")
def show_run(run_id: str) -> None:
    """Show one run and its input events."""

    settings = get_settings()

    async def read() -> None:
        async def operation(database: Database) -> None:
            repository = RunRepository(database)
            run = await repository.get_run(run_id)
            if run is None:
                raise WakeflowError(f"Run not found: {run_id}")
            typer.echo(f"id={run.id}")
            typer.echo(f"status={run.status}")
            typer.echo(f"outcome={run.outcome or '-'}")
            typer.echo(f"thread_id={run.langgraph_thread_id}")
            typer.echo(f"trace_id={run.trace_id}")
            if run.error:
                typer.echo(f"error={run.error}")
            for event in await repository.list_run_events(run.id):
                typer.echo(
                    f"event={event.id} type={event.event_type} "
                    f"status={event.status} attempts={event.attempts}"
                )

        await with_database(settings, operation)

    run_async(read())


@app.command("run-worker")
def run_worker_command(
    once: Annotated[
        bool, typer.Option("--once", help="Process at most one batch, then exit.")
    ] = False,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
) -> None:
    """Consume inbox events and execute short, checkpointed DeepAgents runs."""

    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = get_settings()

    async def serve() -> None:
        database = Database(settings.database_url)
        worker = RunWorker(database, settings)
        try:
            await worker.inboxes.ensure_inbox(
                settings.inbox_id,
                settings.conversation_id,
                settings.langgraph_thread_id,
            )
            if once:
                async with open_langgraph_resources(settings) as resources:
                    did_work = await worker.process_once(resources)
                typer.echo("Processed one batch." if did_work else "No pending events.")
            else:
                await worker.run_forever()
        finally:
            await database.close()

    try:
        run_async(serve())
    except KeyboardInterrupt:
        typer.echo("Run worker stopped.")


def main() -> None:
    app()


if __name__ == "__main__":
    main()

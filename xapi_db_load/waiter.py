"""Base ``Waiter`` task class with shared progress bookkeeping for all backend tasks."""

import asyncio
from logging import Logger
from threading import Lock
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
)

if TYPE_CHECKING:
    from xapi_db_load.generate_load_async import EventGenerator


class StopRequested(Exception):
    """A producer reached a safe stopping point between batches."""


class Waiter:
    """
    Base class for all tasks, handles bookeeping and boilerplate task management.
    """

    task_name: str = ""
    stop_requested = False

    def __init__(
        self,
        config: Dict,
        logger: Logger,
        event_generator: "EventGenerator",
    ) -> None:
        self.config = config
        self.event_generator = event_generator
        self.logger = logger
        self.load_from_s3_after = config.get("load_from_s3_after", False)
        self.complete_pct = 0.0
        self.complete_pct_lock = Lock()
        self.total_task_count = 0
        self.total_task_count_lock = Lock()
        self.completed_task_count = 0
        self.completed_task_count_lock = Lock()
        self.finished = False

        if not self.task_name:
            self.task_name = f"[Unnamed task] {type(self)}"

    def get_complete(self) -> float:
        """Return the current completion percentage (0.0 - 1.0)."""
        return self.complete_pct

    def reset(self) -> None:
        """Reset progress counters so the task can be re-run."""
        self.stop_requested = False
        self.complete_pct = 0.0
        self.total_task_count = 0
        self.completed_task_count = 0
        self.finished = False

    async def _run_task(self) -> Any:
        raise NotImplementedError("Subclasses must implement this method")

    async def _run_db_load_task(self) -> Any:
        raise NotImplementedError("Subclasses must implement this method")

    def update_complete_pct(self) -> None:
        """
        Threadsafe update of the completion percentage.
        """
        with self.complete_pct_lock:
            try:
                self.complete_pct = self.completed_task_count / self.total_task_count
            # Guard against div-by-zero when ``total_task_count`` has not yet
            # been initialised by a producer task. Any other exception here indicates a
            # real bug and should propagate.
            except ZeroDivisionError:
                self.logger.debug(
                    "update_complete_pct called before total_task_count was set; "
                    "leaving complete_pct unchanged."
                )

    def update_total_task_count(self, increment_by: int) -> None:
        """
        Threadsafe update of the toal task count, necessary when a task has several subtasks.
        """
        with self.total_task_count_lock:
            self.total_task_count += increment_by

        self.update_complete_pct()

    def update_completed_task_count(self, increment_by: int) -> None:
        """
        Threadsafe update of the task counter, necessary when a task has several subtasks.
        """
        with self.completed_task_count_lock:
            self.completed_task_count += increment_by

        self.update_complete_pct()

    def finish(self) -> None:
        """
        Mark this task as done, and force completion to 100% in case of rounding errors.
        """
        self.finished = True
        self.complete_pct = 1.0

    def request_stop(self) -> None:
        """Stop producing new work at the next checkpoint."""
        self.stop_requested = True

    def check_stop(self) -> None:
        """Allow a current write to finish, but do not start another one."""
        if self.stop_requested:
            raise StopRequested

    async def _wait_for_setup(self) -> None:
        """Wait for the generator, which may itself be stopped during setup."""
        while not self.event_generator.setup_complete:
            self.check_stop()
            await asyncio.sleep(1)
        self.check_stop()

    async def run_task(self) -> Any:
        """Generate data once the event generator is ready."""
        await self._wait_for_setup()
        result = await self._run_task()
        if not self.stop_requested:
            self.logger.info(f"{self.task_name} complete.")
            self.finish()
        return result

    async def run_db_load_task(self) -> Any:
        """Load existing data once the event generator is ready."""
        await self._wait_for_setup()
        result = await self._run_db_load_task()
        if not self.stop_requested:
            self.logger.info(f"{self.task_name} database load complete.")
            self.finish()
        return result

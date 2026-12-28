"""
Top-level ``Runner`` that wires together backends, tasks, and the event generator.

The ``Runner`` selects the appropriate backend based on config, registers tasks,
and drives the async task loop that performs the data generation / load.
"""

import asyncio
import datetime
from logging import Logger
from typing import Dict

from xapi_db_load.backends.chdb import AsyncCHDBTasks
from xapi_db_load.backends.clickhouse import AsyncClickHouseTasks
from xapi_db_load.backends.csv import AsyncCSVTasks
from xapi_db_load.backends.ralph import AsyncRalphTasks
from xapi_db_load.backends.vector import AsyncVectorTasks
from xapi_db_load.generate_load_async import EventGenerator
from xapi_db_load.waiter import (
    StopRequested,
    Waiter,
)


class Runner:
    """Wires together backends, tasks, and the event generator to drive the async task loop."""

    start_time = None
    end_time = None
    stop_requested = False

    def __init__(self, config: Dict, logger: Logger):
        self.config = config
        self.logger = logger
        self.event_generator = EventGenerator(config, logger, None)
        self.running = False
        self.finished = False
        self.set_backend(config["backend"])

    def set_backend(self, backend):
        """
        Set up the backend and update the tasks to be run.

        Eventually we should be able to call this from the UI to update on the fly.
        """
        if backend == "clickhouse":
            self.backend = AsyncClickHouseTasks(
                self.config, self.logger, self.event_generator
            )
        elif backend == "csv":
            self.backend = AsyncCSVTasks(self.config, self.logger, self.event_generator)
        elif backend == "chdb":
            self.backend = AsyncCHDBTasks(
                self.config, self.logger, self.event_generator
            )
        elif backend == "ralph":
            self.backend = AsyncRalphTasks(
                self.config, self.logger, self.event_generator
            )
        elif backend == "vector":
            self.backend = AsyncVectorTasks(
                self.config, self.logger, self.event_generator
            )
        else:
            raise ValueError("Invalid backend")

        self.test_data_tasks = self.backend.get_test_data_tasks()

    def request_stop(self):
        """Stop producers, leaving workers to finish already accepted writes."""
        if not self.stop_requested:
            self.stop_requested = True
            for task in self.test_data_tasks:
                task.request_stop()

    async def _run_one(self, task: Waiter, load_db_only: bool):
        """Stop dependent tasks if setup or a producer fails."""
        try:
            if load_db_only:
                return await task.run_db_load_task()
            return await task.run_task()
        except StopRequested:
            return None
        except Exception:
            self.request_stop()
            raise

    async def run(self, load_db_only: bool = False):
        """Run all tasks, including their cleanup, before allowing another load."""
        if self.running or self.stop_requested:
            return
        self.start_time = datetime.datetime.now()
        self.running = True
        log_status_task = asyncio.create_task(self.log_status())
        try:
            results = await asyncio.gather(
                *(self._run_one(task, load_db_only) for task in self.test_data_tasks),
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result

            failed_loads = sum(getattr(task, "error_count", 0) for task in self.test_data_tasks)
            if failed_loads:
                raise RuntimeError(
                    f"{failed_loads} database load job(s) failed, see the errors logged above."
                )
            if self.stop_requested:
                self.logger.info("Load canceled. Previously written data has been kept.")
            else:
                self.finished = True
                self.logger.info(f"ALL TASKS DONE! Run duration was {datetime.datetime.now() - self.start_time}")
        finally:
            log_status_task.cancel()
            await asyncio.gather(log_status_task, return_exceptions=True)
            self.end_time = datetime.datetime.now()
            self.running = False

    def get_overall_time(self) -> str:
        """
        Return the overall time taken for the run.
        """
        if not self.start_time:
            return "Not started"
        if not self.end_time:
            return str(datetime.datetime.now() - self.start_time)
        return str(self.end_time - self.start_time)

    def get_overall_progress(self) -> float:
        """
        Return the overall progress of all tasks as a float.
        """
        tasks = self.test_data_tasks
        total = 0
        for task in tasks:
            total += task.get_complete()

        return total / len(tasks)

    async def log_status(self):
        """
        A long running thread that monitors the status of the tasks and logs their progress.

        Only run() can mark a load complete. A queue may temporarily report 100%.
        """
        assert self.start_time
        tasks = self.test_data_tasks

        while True:
            await asyncio.sleep(10)
            ttl = 0
            for task in tasks:
                completion = task.get_complete()
                ttl += completion

                # Tasks that wait for subtasks from other tasks, like loading to ClickHouse after
                # writing data to S3 can be at 100% complete, but not finished since they are still
                # wating for additional subtasks to be created.
                if task.finished:
                    self.logger.info(f"{task.task_name}: Complete!")
                elif completion == 1.0:
                    self.logger.info(
                        f"{task.task_name}: Caught up, waiting for more subtasks."
                    )
                else:
                    self.logger.info(f"{task.task_name}: {round(completion, 2) * 100}%")

                if completion > 1.0:
                    self.logger.error(
                        f"{task.task_name}: Over 100% complete! "
                        f"{completion} of {task.total_task_count} tasks supposedly complete."
                    )
            overall_progress = self.get_overall_progress()
            self.logger.info(f"Overall progress: {round(overall_progress * 100, 2)}%")
            self.logger.info(f"   Duration: {datetime.datetime.now() - self.start_time}")
            self.logger.info("--------------------------")

    def reset_status(self):
        """Rebuild per-run state, including generated data and worker queues."""
        if self.running:
            raise RuntimeError("Cannot reset an active load")
        if self.start_time is not None or self.stop_requested:
            self.event_generator = EventGenerator(self.config, self.logger, None)
            self.set_backend(self.config["backend"])
        self.stop_requested = False
        self.finished = False
        self.start_time = None
        self.end_time = None

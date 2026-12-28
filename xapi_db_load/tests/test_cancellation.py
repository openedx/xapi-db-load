"""Cancellation tests with real workers and no external storage."""

import asyncio
import logging
from unittest.mock import (
    AsyncMock,
    Mock,
)

import pytest

from xapi_db_load.backends.chdb import WriteCourses
from xapi_db_load.backends.clickhouse import InsertXAPIEvents
from xapi_db_load.backends.csv import WriteCSVXAPIEvents
from xapi_db_load.main import get_config
from xapi_db_load.runner import Runner
from xapi_db_load.ui.load_ui import LoadData

pytestmark = pytest.mark.asyncio


def _runner(backend):
    """Use a single worker to make the order of accepted batches predictable."""
    config = get_config(f"xapi_db_load/tests/fixtures/small_{backend}_config.yaml")
    config["num_workers"] = 1
    return Runner(config, logging.getLogger("test"))


async def test_cancel_drains_only_accepted_batches(monkeypatch):
    """A producer waiting for space must not submit its batch after Cancel."""
    runner = _runner("clickhouse")
    runner.event_generator.setup_complete = True
    events = InsertXAPIEvents(runner.config, runner.logger, runner.event_generator)
    runner.test_data_tasks = [events]
    events.num_xapi_batches = 6
    events.queue = asyncio.Queue(maxsize=2)
    writing = asyncio.Event()
    resume = asyncio.Event()
    written = []

    async def write(_worker, _index, batch):
        writing.set()
        await resume.wait()
        written.append(batch)

    monkeypatch.setattr(events, "_process_queue_item", write)
    widget = LoadData(Mock(runner=runner))
    async with asyncio.timeout(5):
        widget.go_button.keypress((40,), "enter")
        load = widget.load_task
        assert widget.actions.original_widget.original_widget is widget.cancel_button
        await writing.wait()
        while not events.queue.full():
            await asyncio.sleep(0)
        widget.cancel_button.keypress((40,), "enter")
        widget.cancel_pressed(None)
        widget.go_pressed(None)
        assert widget.load_task is load
        assert runner.running
        resume.set()
        await load

    assert written == [0, 1, 2]
    assert events.queue.empty()
    assert not runner.running and not runner.finished
    assert widget.actions.original_widget is widget.start_buttons
    assert "canceled" in widget.status.text
    runner.reset_status()
    assert not runner.stop_requested
    assert not runner.event_generator.setup_complete
    assert events not in runner.test_data_tasks


@pytest.mark.parametrize("fail", [True, False])
async def test_storage_load_during_cancel(fail, monkeypatch):
    """Drain storage jobs, reject new files, and report any failed write."""
    runner = _runner("chdb")
    runner.event_generator.setup_complete = True
    loader = runner.backend.db_loader
    runner.test_data_tasks = [loader]
    loader.set_client = AsyncMock()
    accepted = []
    writing = asyncio.Event()
    resume = asyncio.Event()

    async def write(_schema, _table, path):
        writing.set()
        await resume.wait()
        accepted.append(path)
        if fail and path == "first":
            raise RuntimeError("write failed")

    monkeypatch.setattr(loader, "_load_file_to_clickhouse", write)
    for name in ("first", "second"):
        await loader.add_load_job("schema", "table", name)
    widget = LoadData(Mock(runner=runner))
    async with asyncio.timeout(5):
        widget.load_pressed(None)
        load = widget.load_task
        await writing.wait()
        widget.cancel_pressed(None)
        await loader.add_load_job("schema", "table", "late")
        resume.set()
        await load

    assert accepted == ["first", "second"]
    assert not runner.running
    assert widget.actions.original_widget is widget.start_buttons
    assert ("failed" if fail else "canceled") in widget.status.text


async def test_cancel_before_setup_and_restart():
    """A second run starts with fresh generator and worker state."""
    runner = _runner("clickhouse")
    widget = LoadData(Mock(runner=runner))
    widget.go_pressed(None)
    widget.cancel_pressed(None)
    await widget.load_task
    assert "canceled" in widget.status.text
    assert not runner.running
    runner.reset_status()
    runner.test_data_tasks = [runner.event_generator]
    widget.load_pressed(None)
    await widget.load_task
    assert runner.finished
    assert not runner.stop_requested
    assert not widget.status.text


async def test_do_not_import_incomplete_csv(tmp_path, monkeypatch):
    """Closing a partial CSV on cancellation must never trigger an import."""
    runner = _runner("csv")
    task = next(task for task in runner.test_data_tasks if isinstance(task, WriteCSVXAPIEvents))
    task.output_destination = str(tmp_path)
    task.load_from_s3_after = True
    load = AsyncMock()
    monkeypatch.setattr(task, "_run_db_load_task", load)
    async with task.get_csv_handle("partial") as writer:
        writer.writerow(["one"])
        runner.request_stop()
    load.assert_not_awaited()


async def test_cancel_during_setup():
    """Tasks waiting for a canceled setup never start writes or hang."""
    runner = _runner("clickhouse")
    async with asyncio.timeout(5):
        load = asyncio.create_task(runner.run())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert runner.running and not runner.event_generator.setup_complete
        runner.request_stop()
        await load
    assert not runner.running and not runner.finished
    assert not runner.event_generator.setup_complete


async def test_cancel_during_storage_listing(monkeypatch):
    """Stop listing before the next page can add files to a draining loader."""
    runner = _runner("chdb")
    runner.event_generator.setup_complete = True
    loader = runner.backend.db_loader
    writer = next(task for task in runner.test_data_tasks if isinstance(task, WriteCourses))
    runner.test_data_tasks = [writer, loader]
    loader.set_client = AsyncMock()
    insert = AsyncMock()
    monkeypatch.setattr(loader, "_load_file_to_clickhouse", insert)

    def pages():
        yield {"Contents": [{"Key": "first"}]}
        runner.request_stop()
        yield {"Contents": [{"Key": "second"}]}
        pytest.fail("Listing continued after Cancel")

    session = Mock()
    paginator = session.return_value.client.return_value.get_paginator.return_value
    paginator.paginate.side_effect = [[{"Contents": [{"Key": "count"}]}], pages()]
    monkeypatch.setattr("xapi_db_load.backends.chdb.boto3.Session", session)

    async with asyncio.timeout(5):
        await runner.run(load_db_only=True)

    insert.assert_awaited_once_with(writer.schema, writer.table, writer.s3_source_location + "first")
    assert loader.queue.empty()
    assert runner.stop_requested and not runner.running

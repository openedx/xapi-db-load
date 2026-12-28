"""Urwid widgets for the "Load" tab: triggers data generation and shows progress."""

import asyncio

import urwid

from xapi_db_load.async_app import App

GO_TEXT = "Create Test Data"
LOAD_TEXT = "Load from Object Storage Only"
CANCEL_TEXT = "Cancel"


class LoadDisplay:
    """Lazy container for the load-progress widget; instantiates it on first show."""

    def __init__(self, app):
        self.app = app
        self.widget = LoadData(self.app)

    def show(self):
        """Create the ``LoadData`` widget if it doesn't already exist."""
        if self.widget is None:
            self.widget = LoadData(self.app)


class LoadData(urwid.WidgetWrap):
    """Urwid widget for the Load tab: shows progress bars and action buttons."""

    def __init__(self, app):
        self.app = app
        self.title = urwid.BigText(
            ("banner", "Load Test Data"), urwid.HalfBlock5x4Font()
        )
        s = app.runner.backend.get_backend_summary()

        self.summary = urwid.Text(
            "{backend}- {num_xapi_batches} x {batch_size} events for {total_events:,} events".format(
                **s
            )
        )
        self.go_button = urwid.Button(GO_TEXT, self.go_pressed)
        self.load_button = urwid.Button(LOAD_TEXT, self.load_pressed)
        self.cancel_button = urwid.Button(CANCEL_TEXT, self.cancel_pressed)
        self.start_buttons = urwid.Pile(
            [
                urwid.Padding(self.go_button, width="clip", align="left"),
                urwid.Padding(self.load_button, width="clip", align="left"),
            ]
        )
        self.actions = urwid.WidgetPlaceholder(self.start_buttons)
        self.status = urwid.Text("")
        self.load_task = None
        self.all_widgets = [
            urwid.Padding(self.title, width="clip", align="center"),
            self.summary,
            self.actions,
            self.status,
            urwid.Divider("-"),
        ]
        self.to_do_widgets = []

        for item in self.app.runner.test_data_tasks:
            self.to_do_widgets.append(
                urwid.ProgressBar(
                    "progress_empty",
                    "progress_full",
                    current=item.get_complete(),
                    done=1,
                    satt=None,
                )
            )
            self.all_widgets.append(urwid.Text(item.task_name))
            self.all_widgets.append(self.to_do_widgets[-1])

        self.overall_progress_label = urwid.Text("Overall Progress", align="center")
        self.overall_progress_bar = urwid.ProgressBar(
            "progress_empty",
            "progress_full",
            current=self.app.runner.get_overall_progress(),
            done=1,
            satt=None,
        )
        self.overall_time_label = urwid.Text("Overall Time", align="center")
        self.all_widgets.append(
            urwid.LineBox(
                urwid.Pile(
                    [
                        self.overall_progress_label,
                        self.overall_progress_bar,
                        self.overall_time_label,
                    ]
                )
            )
        )
        self.progress_pile = urwid.Pile(self.all_widgets)
        self.widget = urwid.LineBox(self.progress_pile)

        super().__init__(self.widget)

    def go_pressed(self, _button):
        """Generate test data."""
        self._start(load_db_only=False)

    def load_pressed(self, _button):
        """Load data from storage."""
        self._start(load_db_only=True)

    def _start(self, load_db_only):
        """Claim the controls before scheduling the load."""
        if self.load_task is not None or self.app.runner.running:
            return
        self.app.runner.reset_status()
        self.status.set_text("")
        self.actions.original_widget = urwid.Padding(self.cancel_button, width="clip")
        self.load_task = asyncio.create_task(self._run(load_db_only))

    def cancel_pressed(self, _button):
        """Stop producers without interrupting current or queued writes."""
        if self.load_task is not None and not self.app.runner.stop_requested:
            self.app.runner.request_stop()
            self.actions.original_widget = urwid.Text("Finishing queued writes…")

    async def _run(self, load_db_only):
        """Restore controls only after the load and its progress updater exit."""
        refresh = asyncio.create_task(self.update_status())
        try:
            await self.app.runner.run(load_db_only)
            if self.app.runner.stop_requested:
                self.status.set_text("Load canceled. Partial output may remain.")
        except Exception:  # pylint: disable=broad-exception-caught
            self.app.log("Load failed. See the backend logs for details.")
            self.status.set_text("Load failed. Partial output may remain. Check the logs.")
        finally:
            refresh.cancel()
            await asyncio.gather(refresh, return_exceptions=True)
            self.load_task = None
            self.actions.original_widget = self.start_buttons
            self._refresh_progress()
            self.app.draw_screen()

    def _refresh_progress(self):
        """Display the latest progress, including partial results."""
        runner = self.app.runner
        for item, task in zip(self.to_do_widgets, runner.test_data_tasks):
            item.set_completion(task.get_complete())
        self.overall_progress_bar.set_completion(runner.get_overall_progress())
        self.overall_time_label.set_text(f"Elapsed time: {runner.get_overall_time()}")

    async def update_status(self):
        """Refresh the progress bars while the run is active."""
        while True:
            self._refresh_progress()
            self.app.draw_screen()
            await asyncio.sleep(1)

    def keypress(self, size, key):
        """Move focus to the header on Up arrow; otherwise delegate to the base widget."""
        ui = App.get_shared_instance().ui
        if key == "up" and ui is not None:
            ui.main_display.frame.focus_position = "header"

        return super().keypress(size, key)

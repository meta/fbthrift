# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import gc
import threading
import unittest
import warnings
import weakref
from collections.abc import AsyncIterator, Awaitable
from typing import TypedDict
from unittest import mock

from thrift.python.server_impl.execution.asyncio_worker import AsyncioWorker
from thrift.python.server_impl.execution.test.native_executor_work import (
    NativeExecutorWork,
)


class WorkerInitializationState(TypedDict, total=False):
    thread: int
    loop: asyncio.AbstractEventLoop
    loop_running: bool


class AsyncioWorkerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.__workers: list[AsyncioWorker] = []
        self.addCleanup(self.__close_workers)

    def __register_worker(self, worker: AsyncioWorker) -> None:
        self.__workers.append(worker)

    def __close_workers(self) -> None:
        for worker in reversed(self.__workers):
            if worker.is_alive():
                worker.close()

    def __close_if_alive(self, worker_ref: weakref.ref[AsyncioWorker]) -> None:
        worker = worker_ref()
        if worker is not None and worker.is_alive():
            worker.close()

    def test_worker_creates_and_owns_asyncio_loop_thread(self) -> None:
        # GIVEN
        calling_thread = threading.get_ident()
        initialization: WorkerInitializationState = {}

        def initialize() -> None:
            initialization["thread"] = threading.get_ident()
            loop = asyncio.get_running_loop()
            initialization["loop"] = loop
            initialization["loop_running"] = loop.is_running()

        # WHEN
        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()
        actual_worker_alive_after_start = worker.is_alive()
        worker.close()
        actual_loop_closed_after_close = initialization["loop"].is_closed()
        actual_worker_alive_after_close = worker.is_alive()
        actual_initializer_ran_off_calling_thread = (
            initialization["thread"] != calling_thread
        )
        actual_initializer_saw_running_loop = initialization["loop_running"]

        # THEN
        self.assertTrue(actual_initializer_ran_off_calling_thread)
        self.assertTrue(actual_initializer_saw_running_loop)
        self.assertTrue(actual_worker_alive_after_start)
        self.assertFalse(actual_worker_alive_after_close)
        self.assertTrue(actual_loop_closed_after_close)

    def test_worker_waits_for_async_initializer(self) -> None:
        # GIVEN
        calling_thread = threading.get_ident()
        initialization: WorkerInitializationState = {}
        initialization_finished = threading.Event()

        async def initialize() -> None:
            initialization["thread"] = threading.get_ident()
            loop = asyncio.get_running_loop()
            initialization["loop"] = loop
            initialization["loop_running"] = loop.is_running()
            await asyncio.sleep(0)
            initialization_finished.set()

        # WHEN
        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()
        actual_initializer_finished_before_start_returns = (
            initialization_finished.is_set()
        )
        actual_worker_alive_after_start = worker.is_alive()
        worker.close()
        actual_worker_alive_after_close = worker.is_alive()
        actual_initializer_ran_off_calling_thread = (
            initialization["thread"] != calling_thread
        )
        actual_initializer_saw_running_loop = initialization["loop_running"]

        # THEN
        self.assertTrue(actual_initializer_finished_before_start_returns)
        self.assertTrue(actual_initializer_ran_off_calling_thread)
        self.assertTrue(actual_initializer_saw_running_loop)
        self.assertTrue(actual_worker_alive_after_start)
        self.assertFalse(actual_worker_alive_after_close)

    def test_worker_closes_generic_awaitable_initializer_result(self) -> None:
        # GIVEN
        initialization: WorkerInitializationState = {}
        cleanup: WorkerInitializationState = {}

        class InitializationResult:
            async def aclose(self) -> None:
                cleanup["loop"] = asyncio.get_running_loop()
                cleanup["thread"] = threading.get_ident()

        def initialize() -> Awaitable[InitializationResult]:
            initialization["loop"] = asyncio.get_running_loop()
            initialization["thread"] = threading.get_ident()
            result = initialization["loop"].create_future()
            result.set_result(InitializationResult())
            return result

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)

        # WHEN
        worker.start()
        worker.close()
        actual_cleanup_called = "loop" in cleanup
        actual_cleanup_loop_matches = (
            "loop" in cleanup
            and "loop" in initialization
            and cleanup["loop"] is initialization["loop"]
        )
        actual_cleanup_thread_matches = (
            "thread" in cleanup
            and "thread" in initialization
            and cleanup["thread"] == initialization["thread"]
        )
        actual_loop_closed_after_close = (
            "loop" in initialization and initialization["loop"].is_closed()
        )
        actual_worker_alive_after_close = worker.is_alive()

        # THEN
        self.assertTrue(actual_cleanup_called)
        self.assertTrue(actual_cleanup_loop_matches)
        self.assertTrue(actual_cleanup_thread_matches)
        self.assertTrue(actual_loop_closed_after_close)
        self.assertFalse(actual_worker_alive_after_close)

    def test_initializer_failure_stops_worker_and_propagates(self) -> None:
        # GIVEN
        initialization: WorkerInitializationState = {}
        initialization_failure = ValueError("initializer failed")

        def initialize() -> None:
            initialization["loop"] = asyncio.get_running_loop()
            raise initialization_failure

        # WHEN
        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        raised_exception: BaseException | None = None
        try:
            worker.start()
        except ValueError as exception:
            raised_exception = exception
        actual_worker_alive_after_failure = worker.is_alive()
        actual_no_notes_attached = getattr(raised_exception, "__notes__", ()) == ()
        actual_same_exception_propagated = raised_exception is initialization_failure
        actual_loop_closed_after_failure = initialization["loop"].is_closed()

        # THEN
        self.assertTrue(actual_no_notes_attached)
        self.assertTrue(actual_same_exception_propagated)
        self.assertFalse(actual_worker_alive_after_failure)
        self.assertTrue(actual_loop_closed_after_failure)

    def test_async_initializer_failure_stops_worker_and_propagates(self) -> None:
        # GIVEN
        initialization: WorkerInitializationState = {}
        initialization_failure = ValueError("async initializer failed")

        async def initialize() -> None:
            initialization["loop"] = asyncio.get_running_loop()
            await asyncio.sleep(0)
            raise initialization_failure

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)

        # WHEN
        raised_exception: BaseException | None = None
        try:
            worker.start()
        except ValueError as exception:
            raised_exception = exception
        actual_loop_closed_after_failure = initialization["loop"].is_closed()
        actual_same_exception_propagated = raised_exception is initialization_failure
        actual_worker_alive_after_failure = worker.is_alive()

        # THEN
        self.assertTrue(actual_loop_closed_after_failure)
        self.assertTrue(actual_same_exception_propagated)
        self.assertFalse(actual_worker_alive_after_failure)

    def test_worker_propagates_event_loop_creation_failure(self) -> None:
        # GIVEN
        creation_failure = RuntimeError("event-loop creation failed")
        raised_exception: BaseException | None = None
        # A worker that created its coroutine before its loop existed would
        # leave that coroutine never awaited when loop creation fails. Python
        # warns about such a coroutine when it frees it, and this test expects
        # no such warning.
        expected_unawaited_coroutine_warnings: list[str] = []

        def initialize() -> None:
            pass

        # The worker and the failure's traceback would keep that coroutine
        # alive, so before it checks, the test drops its references to the
        # worker and clears the failure's traceback. The list lets the test
        # drop its own reference to the worker, and the cleanup holds only a
        # weak one.
        workers = [AsyncioWorker(initialize)]
        self.addCleanup(self.__close_if_alive, weakref.ref(workers[0]))

        def start_worker() -> None:
            nonlocal raised_exception
            try:
                workers[0].start()
            except RuntimeError as exception:
                raised_exception = exception

        with (
            # Collect the warnings from this block in a list for the test to read.
            warnings.catch_warnings(record=True) as caught_warnings,
            # asyncio.Runner looks up new_event_loop in asyncio.events.
            mock.patch.object(
                asyncio.events,
                "new_event_loop",
                autospec=True,
                side_effect=creation_failure,
            ),
        ):
            # Record a warning even when Python has already shown it once.
            warnings.simplefilter("always")
            start_thread = threading.Thread(target=start_worker, daemon=True)

            # WHEN
            start_thread.start()
            start_thread.join(timeout=1.0)
            actual_same_exception_propagated = raised_exception is creation_failure
            actual_start_waiter_released = not start_thread.is_alive()
            actual_worker_alive_after_failure = workers[0].is_alive()
            # The failure's traceback keeps the worker thread's frames alive,
            # so a never-awaited coroutine warns only once they go.
            creation_failure.__traceback__ = None
            raised_exception = None
            workers.clear()
            gc.collect()
            actual_unawaited_coroutine_warnings = [
                str(caught.message)
                for caught in caught_warnings
                if "was never awaited" in str(caught.message)
            ]

        # THEN
        self.assertTrue(actual_same_exception_propagated)
        self.assertTrue(actual_start_waiter_released)
        self.assertFalse(actual_worker_alive_after_failure)
        self.assertEqual(
            expected_unawaited_coroutine_warnings, actual_unawaited_coroutine_warnings
        )

    def test_close_cancels_leftover_task_and_waits_for_it(self) -> None:
        # GIVEN
        leftover_tasks: list[asyncio.Task[None]] = []
        leftover_task_saw_cancel = threading.Event()

        async def wait_until_cancelled(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                leftover_task_saw_cancel.set()
                raise

        async def initialize() -> None:
            started = asyncio.Event()
            leftover_tasks.append(
                asyncio.get_running_loop().create_task(wait_until_cancelled(started))
            )
            await started.wait()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        worker.close()
        actual_leftover_task_saw_cancel = leftover_task_saw_cancel.is_set()
        actual_leftover_task_cancelled = leftover_tasks[0].cancelled()

        # THEN
        self.assertTrue(actual_leftover_task_saw_cancel)
        self.assertTrue(actual_leftover_task_cancelled)

    def test_close_waits_for_leftover_task_that_catches_cancel(self) -> None:
        # GIVEN
        leftover_tasks: list[asyncio.Task[None]] = []
        cancel_cleanup_finished = threading.Event()

        async def finish_cleanup_after_cancel(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                await asyncio.sleep(0)
                cancel_cleanup_finished.set()

        async def initialize() -> None:
            started = asyncio.Event()
            leftover_tasks.append(
                asyncio.get_running_loop().create_task(
                    finish_cleanup_after_cancel(started)
                )
            )
            await started.wait()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        worker.close()
        actual_cleanup_finished_before_close_returns = cancel_cleanup_finished.is_set()
        actual_leftover_task_done = leftover_tasks[0].done()

        # THEN
        self.assertTrue(actual_cleanup_finished_before_close_returns)
        self.assertTrue(actual_leftover_task_done)

    def test_worker_cleanup_runs_before_leftover_tasks_are_cancelled(self) -> None:
        # GIVEN
        leftover_tasks: list[asyncio.Task[None]] = []
        worker_cleanup_finished = threading.Event()
        cleanup_finished_when_cancel_arrived: list[bool] = []
        expected_cleanup_finished_when_cancel_arrived = [True]

        async def wait_until_cancelled(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                cleanup_finished_when_cancel_arrived.append(
                    worker_cleanup_finished.is_set()
                )
                raise

        class InitializationResult:
            async def aclose(self) -> None:
                worker_cleanup_finished.set()

        async def initialize() -> InitializationResult:
            started = asyncio.Event()
            leftover_tasks.append(
                asyncio.get_running_loop().create_task(wait_until_cancelled(started))
            )
            await started.wait()
            return InitializationResult()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        worker.close()
        actual_cleanup_finished_when_cancel_arrived = list(
            cleanup_finished_when_cancel_arrived
        )

        # THEN
        self.assertEqual(
            expected_cleanup_finished_when_cancel_arrived,
            actual_cleanup_finished_when_cancel_arrived,
        )

    def test_close_runs_finally_of_open_async_generator(self) -> None:
        # GIVEN
        open_generators: list[AsyncIterator[int]] = []
        generator_finally_ran = threading.Event()

        async def stream() -> AsyncIterator[int]:
            try:
                yield 1
                yield 2
            finally:
                generator_finally_ran.set()

        async def initialize() -> None:
            generator = stream()
            open_generators.append(generator)
            await anext(generator)

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        worker.close()
        actual_finally_ran_before_close_returns = generator_finally_ran.is_set()

        # THEN
        self.assertTrue(actual_finally_ran_before_close_returns)

    def test_close_waits_for_default_executor_job(self) -> None:
        # GIVEN
        leftover_tasks: list[asyncio.Task[None]] = []
        job_released = threading.Event()
        job_finished = threading.Event()
        self.addCleanup(job_released.set)

        def job() -> None:
            job_released.wait()
            job_finished.set()

        # The job can finish only once teardown cancels this task, so the job
        # finishes before close() returns only if teardown joins the default
        # executor.
        async def release_job_on_cancel(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            finally:
                job_released.set()

        async def initialize() -> None:
            loop = asyncio.get_running_loop()
            loop.run_in_executor(None, job)
            started = asyncio.Event()
            leftover_tasks.append(loop.create_task(release_job_on_cancel(started)))
            await started.wait()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        worker.close()
        actual_job_finished_before_close_returns = job_finished.is_set()

        # THEN
        self.assertTrue(actual_job_finished_before_close_returns)

    def test_leftover_task_failure_goes_to_loop_exception_handler(self) -> None:
        # GIVEN
        leftover_failure = ValueError("leftover task failed on cancel")
        leftover_tasks: list[asyncio.Task[None]] = []
        reported_contexts: list[dict[str, object]] = []
        expected_reported_exceptions = [leftover_failure]

        async def fail_on_cancel(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                raise leftover_failure

        def record_exception(
            _loop: asyncio.AbstractEventLoop, context: dict[str, object]
        ) -> None:
            reported_contexts.append(context)

        async def initialize() -> None:
            loop = asyncio.get_running_loop()
            loop.set_exception_handler(record_exception)
            started = asyncio.Event()
            leftover_tasks.append(loop.create_task(fail_on_cancel(started)))
            await started.wait()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        worker.close()
        actual_reported_exceptions = [
            context.get("exception") for context in reported_contexts
        ]
        actual_worker_alive_after_close = worker.is_alive()

        # THEN
        self.assertEqual(expected_reported_exceptions, actual_reported_exceptions)
        self.assertFalse(actual_worker_alive_after_close)

    def test_startup_failure_cancels_leftover_task_and_closes_open_async_generator(
        self,
    ) -> None:
        # GIVEN
        initialization_failure = ValueError("initializer failed after it started work")
        leftover_tasks: list[asyncio.Task[None]] = []
        open_generators: list[AsyncIterator[int]] = []
        leftover_task_saw_cancel = threading.Event()
        generator_finally_ran = threading.Event()

        async def wait_until_cancelled(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                leftover_task_saw_cancel.set()
                raise

        async def stream() -> AsyncIterator[int]:
            try:
                yield 1
            finally:
                generator_finally_ran.set()

        async def initialize() -> None:
            started = asyncio.Event()
            leftover_tasks.append(
                asyncio.get_running_loop().create_task(wait_until_cancelled(started))
            )
            await started.wait()
            generator = stream()
            open_generators.append(generator)
            await anext(generator)
            raise initialization_failure

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)

        # WHEN
        raised_exception: BaseException | None = None
        try:
            worker.start()
        except ValueError as exception:
            raised_exception = exception
        actual_same_exception_propagated = raised_exception is initialization_failure
        actual_leftover_task_saw_cancel = leftover_task_saw_cancel.is_set()
        actual_leftover_task_cancelled = leftover_tasks[0].cancelled()
        actual_generator_finally_ran = generator_finally_ran.is_set()
        actual_worker_alive_after_failure = worker.is_alive()

        # THEN
        self.assertTrue(actual_same_exception_propagated)
        self.assertTrue(actual_leftover_task_saw_cancel)
        self.assertTrue(actual_leftover_task_cancelled)
        self.assertTrue(actual_generator_finally_ran)
        self.assertFalse(actual_worker_alive_after_failure)

    def test_cleanup_failure_still_cancels_leftover_task_and_closes_open_async_generator(
        self,
    ) -> None:
        # GIVEN
        cleanup_failure = ValueError("worker cleanup failed")
        leftover_tasks: list[asyncio.Task[None]] = []
        open_generators: list[AsyncIterator[int]] = []
        leftover_task_saw_cancel = threading.Event()
        generator_finally_ran = threading.Event()

        async def wait_until_cancelled(started: asyncio.Event) -> None:
            try:
                started.set()
                await asyncio.get_running_loop().create_future()
            except asyncio.CancelledError:
                leftover_task_saw_cancel.set()
                raise

        async def stream() -> AsyncIterator[int]:
            try:
                yield 1
            finally:
                generator_finally_ran.set()

        class InitializationResult:
            async def aclose(self) -> None:
                raise cleanup_failure

        async def initialize() -> InitializationResult:
            started = asyncio.Event()
            leftover_tasks.append(
                asyncio.get_running_loop().create_task(wait_until_cancelled(started))
            )
            await started.wait()
            generator = stream()
            open_generators.append(generator)
            await anext(generator)
            return InitializationResult()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        raised_exception: BaseException | None = None
        try:
            worker.close()
        except ValueError as exception:
            raised_exception = exception
        actual_same_exception_propagated = raised_exception is cleanup_failure
        actual_leftover_task_saw_cancel = leftover_task_saw_cancel.is_set()
        actual_leftover_task_cancelled = leftover_tasks[0].cancelled()
        actual_generator_finally_ran = generator_finally_ran.is_set()

        # THEN
        self.assertTrue(actual_same_exception_propagated)
        self.assertTrue(actual_leftover_task_saw_cancel)
        self.assertTrue(actual_leftover_task_cancelled)
        self.assertTrue(actual_generator_finally_ran)

    def test_cleanup_failure_propagates_from_close(self) -> None:
        # GIVEN
        initialization: WorkerInitializationState = {}
        cleanup_failure = ValueError("worker cleanup failed")

        class InitializationResult:
            async def aclose(self) -> None:
                raise cleanup_failure

        def initialize() -> InitializationResult:
            initialization["loop"] = asyncio.get_running_loop()
            return InitializationResult()

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()

        # WHEN
        raised_exception: BaseException | None = None
        try:
            worker.close()
        except ValueError as exception:
            raised_exception = exception
        actual_same_exception_propagated = raised_exception is cleanup_failure
        actual_loop_closed_after_close = initialization["loop"].is_closed()
        actual_worker_alive_after_close = worker.is_alive()

        # THEN
        self.assertTrue(actual_same_exception_propagated)
        self.assertTrue(actual_loop_closed_after_close)
        self.assertFalse(actual_worker_alive_after_close)

    def test_close_stops_worker_whose_loop_ended_on_its_own(self) -> None:
        # GIVEN
        initialization: WorkerInitializationState = {}
        loop_failure = SystemExit("request handler exited")
        # The loop keeps no lasting reference to a finished task, so this list
        # keeps the exiting task until the test reads its exception.
        exiting_tasks: list[asyncio.Task[None]] = []
        exit_task_ran = threading.Event()

        # SystemExit from a task ends the loop on its own, as when a request
        # handler raises it.
        async def exit_loop() -> None:
            exit_task_ran.set()
            raise loop_failure

        def initialize() -> None:
            initialization["loop"] = asyncio.get_running_loop()
            exiting_tasks.append(initialization["loop"].create_task(exit_loop()))

        worker = AsyncioWorker(initialize)
        self.__register_worker(worker)
        worker.start()
        # close() may run before or after the loop ends; both orders must
        # stop the worker.
        exit_task_ran.wait()

        # WHEN
        raised_exception: BaseException | None = None
        try:
            worker.close()
        except SystemExit as exception:
            raised_exception = exception
        actual_same_exception_propagated = raised_exception is loop_failure
        actual_exit_task_failure = exiting_tasks[0].exception()
        actual_loop_closed_after_close = initialization["loop"].is_closed()
        actual_worker_alive_after_close = worker.is_alive()

        # THEN
        self.assertTrue(actual_same_exception_propagated)
        self.assertIs(loop_failure, actual_exit_task_failure)
        self.assertTrue(actual_loop_closed_after_close)
        self.assertFalse(actual_worker_alive_after_close)

    def test_native_work_queued_at_stop_runs_on_the_worker_thread(self) -> None:
        # GIVEN
        initialization: WorkerInitializationState = {}
        native_work: list[NativeExecutorWork] = []
        actual_native_work_threads: list[int] = []

        def initialize() -> None:
            initialization["thread"] = threading.get_ident()
            # With its reader gone, the loop never runs the work queued on its
            # folly executor, so that work still waits in the queue when the
            # loop closes, as work that arrives after the loop's last turn does.
            asyncio.get_running_loop().remove_reader(
                NativeExecutorWork.running_loop_executor_fileno()
            )
            native_work.append(NativeExecutorWork())

        # The list lets the test drop its only reference to the worker, as the
        # pool does on the control thread once its workers have closed.
        workers = [AsyncioWorker(initialize)]
        self.addCleanup(self.__close_if_alive, weakref.ref(workers[0]))

        # A keep-alive that the test still holds would hold up the worker's
        # stop, so the test gives it back before that cleanup runs.
        def release_native_work() -> None:
            for work in native_work:
                work.release()

        self.addCleanup(release_native_work)
        workers[0].start()
        native_work[0].post(
            lambda: actual_native_work_threads.append(threading.get_ident())
        )
        expected_native_work_threads = [initialization["thread"]]

        # WHEN
        workers[0].close()
        workers.clear()
        gc.collect()

        # THEN
        self.assertEqual(expected_native_work_threads, actual_native_work_threads)

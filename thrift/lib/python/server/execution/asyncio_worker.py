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

from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar


_T = TypeVar("_T")


class AsyncioWorkerCleanup(Protocol):
    async def aclose(self) -> None: ...


AsyncioWorkerInitializationResult = AsyncioWorkerCleanup | None
AsyncioWorkerInitializer = Callable[
    [],
    AsyncioWorkerInitializationResult | Awaitable[AsyncioWorkerInitializationResult],
]


def launch_worker_task(
    release_lease: Callable[[], None],
    coroutine_factory: Callable[[], Awaitable[_T]],
) -> asyncio.Task[_T]:
    async def run() -> _T:
        # While the request's first step runs, the scheduler must not assign
        # this worker more work. Release the lease on the loop's next
        # iteration, once the request first suspends or finishes, so the worker
        # can take new work while this request waits.
        asyncio.get_running_loop().call_soon(release_lease)
        return await coroutine_factory()

    coroutine = run()
    task = asyncio.get_running_loop().create_task(coroutine)
    # The done callback covers a task that ends before its first step runs,
    # such as one cancelled early. A second release does nothing, because the
    # releaser only drops its lease reference.
    task.add_done_callback(lambda _completed_task: release_lease())
    return task


class AsyncioWorker:
    def __init__(self, initializer: AsyncioWorkerInitializer) -> None:
        self.__initializer = initializer
        self.__loop: asyncio.AbstractEventLoop | None = None
        self.__stop_requested = asyncio.Event()
        self.__initialization_exception: BaseException | None = None
        self.__cleanup_exception: BaseException | None = None
        self.__startup_has_an_outcome = threading.Event()
        # The control thread holds the loop for as long as
        # call_soon_threadsafe runs, so the worker could finish its teardown
        # and drop its last reference first, and the loop would then go on
        # the control thread. close() sets this event once it has let go of
        # the loop, and the worker waits for it before the runner closes and
        # frees the loop on the worker thread.
        self.__close_released_loop = threading.Event()
        self.__thread = threading.Thread(target=self.__run)

    def start(self) -> None:
        self.__thread.start()
        self.__startup_has_an_outcome.wait()
        initialization_exception = self.__initialization_exception
        self.__initialization_exception = None
        if initialization_exception is not None:
            self.__thread.join()
            raise initialization_exception

    def close(self) -> None:
        # The stop request runs in its own method, so its references to the
        # loop are gone once it returns.
        self.__request_stop()
        self.__close_released_loop.set()
        self.__thread.join()
        cleanup_exception = self.__cleanup_exception
        self.__cleanup_exception = None
        if cleanup_exception is not None:
            raise cleanup_exception

    def is_alive(self) -> bool:
        return self.__thread.is_alive()

    def __request_stop(self) -> None:
        loop = self.__loop
        # A loop that ended on its own, such as when a request handler raised
        # SystemExit, has no stop to request, and its worker waits for the
        # handoff that close() sets next.
        if loop is None:
            return
        loop.call_soon_threadsafe(self.__stop_requested.set)

    def __run(self) -> None:
        # asyncio.Runner is the runner asyncio.run uses, so core Python owns
        # the loop's teardown. Once __serve returns or raises, the runner
        # cancels each task still on the loop and waits for it to end; a task
        # gets the cancel at the await where it waits, or before its first
        # step. Then it closes open native async generators, joins the default
        # executor, and closes the loop. The with statement creates the loop
        # before self.__serve() creates the coroutine; asyncio.run would get
        # the coroutine first, so a failed loop creation would leave it never
        # awaited.
        try:
            with asyncio.Runner() as runner:
                try:
                    runner.run(self.__serve())
                finally:
                    # asyncio.run keeps no reference to its loop, so its
                    # runner frees the loop on its own thread once it closes
                    # it. The worker drops its own references here, and after
                    # a successful start waits for close() to let go of the
                    # loop too, before the runner closes the loop, so this
                    # loop goes the same way, and folly's per-loop bindings go
                    # with it. One of them is the executor that native code,
                    # such as a stream, uses to queue work for the loop. When
                    # it goes, folly runs the work still queued there and
                    # waits for native code to give back its keep-alives, on
                    # this thread rather than on the thread that later frees
                    # the worker. close() never runs after a failed start, so
                    # the worker waits only after a successful one.
                    self.__loop = None
                    # The stop event holds the loop once __serve has waited on
                    # it, so a fresh event takes its place. A close() that read
                    # the loop just before still finds an event to set, and
                    # setting the fresh one binds no loop.
                    self.__stop_requested = asyncio.Event()
                    if self.__startup_has_an_outcome.is_set():
                        self.__close_released_loop.wait()
        except BaseException as exception:  # noqa: B036 - propagate across threads
            # When startup already has an outcome, this failure comes from
            # cleanup, and close() raises it. Otherwise it is the startup's
            # outcome, and start() raises it.
            if self.__startup_has_an_outcome.is_set():
                self.__cleanup_exception = exception
            else:
                self.__initialization_exception = exception
                self.__startup_has_an_outcome.set()

    async def __serve(self) -> None:
        self.__loop = asyncio.get_running_loop()
        initialization_result = self.__initializer()
        if inspect.isawaitable(initialization_result):
            initialization_result = await initialization_result
        self.__startup_has_an_outcome.set()
        await self.__stop_requested.wait()
        # The initializer result's cleanup runs here, while other tasks on
        # this loop, such as a request handler or a stream's cleanup, still
        # run. The runner cancels those tasks only after __serve returns or
        # raises, so this cleanup ends before any of them gets a cancel.
        if initialization_result is not None:
            await initialization_result.aclose()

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
import contextlib
import threading
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from dataclasses import dataclass
from types import TracebackType
from typing import Any, cast

from later.unittest import TestCase
from parameterized import parameterized
from test_thrift.thrift_clients import TestingServiceChild
from test_thrift.thrift_services import TestingServiceChildInterface
from testing.base_service_only.thrift_clients import BaseService
from testing.base_service_only.thrift_services import BaseServiceInterface
from thrift.python.client import ClientType, get_client
from thrift.python.common import RpcOptions
from thrift.python.exceptions import ApplicationError, ApplicationErrorType
from thrift.python.server import RpcKind, ThriftServer
from thrift.python.test.thrift_clients import TestService
from thrift.python.test.thrift_services import TestServiceInterface
from thrift.python.test.thrift_types import ArithmeticException, SimpleResponse
from thrift.python.types import FunctionEntry


class ThreadRecordingAnswer(BaseServiceInterface):
    def __init__(self, request_threads: list[threading.Thread]) -> None:
        self._request_threads = request_threads

    async def theAnswer(self) -> int:
        self._request_threads.append(threading.current_thread())
        return 42


# A fixed timeout cannot prevent flakes. This bound only keeps a hung server
# startup from stalling the test; it does not check correctness. If the test
# still times out here, raise the bound.
SERVER_STARTUP_TIMEOUT = 30.0


async def serve_and_ask_once(server: ThriftServer) -> int:
    serve_task = asyncio.create_task(server.serve())
    try:
        address = await asyncio.wait_for(
            server.get_address(), timeout=SERVER_STARTUP_TIMEOUT
        )
        assert address.port is not None
        async with get_client(BaseService, host="::1", port=address.port) as client:
            return await asyncio.wait_for(client.theAnswer(), timeout=5.0)
    finally:
        server.stop()
        await asyncio.wait_for(serve_task, timeout=5.0)


# One step of a stream's cleanup: its phase, thread, and event loop.
CleanupRecord = tuple[str, threading.Thread, asyncio.AbstractEventLoop]


class ThreadRecordingStream(TestingServiceChildInterface):
    """Records the thread that starts the stream and the thread of each value.
    After the last value it waits on `hold`, if given, to keep the stream open.
    Its cleanup awaits loop work and records in `cleanup` when it starts and
    when it ends, whether it finishes or gets cancelled."""

    def __init__(
        self,
        threads: list[threading.Thread],
        count: int,
        hold: asyncio.Event | None = None,
        cleanup: list[CleanupRecord] | None = None,
    ) -> None:
        self._threads = threads
        self._count = count
        self._hold = hold
        self._cleanup = cleanup

    async def stream_func(self) -> AsyncIterator[int]:
        self._threads.append(threading.current_thread())
        return self._values()

    async def _values(self) -> AsyncIterator[int]:
        try:
            for i in range(self._count):
                self._threads.append(threading.current_thread())
                yield i
            if self._hold is not None:
                await self._hold.wait()
        finally:
            if self._cleanup is not None:
                self._record_cleanup("started")
                try:
                    await asyncio.sleep(0.1)
                finally:
                    self._record_cleanup("ended")

    def _record_cleanup(self, phase: str) -> None:
        cleanup = self._cleanup
        assert cleanup is not None
        cleanup.append((phase, threading.current_thread(), asyncio.get_running_loop()))


async def serve_and_read_stream(server: ThriftServer) -> list[int]:
    serve_task = asyncio.create_task(server.serve())
    try:
        address = await asyncio.wait_for(
            server.get_address(), timeout=SERVER_STARTUP_TIMEOUT
        )
        assert address.port is not None
        async with get_client(
            TestingServiceChild,
            host="::1",
            port=address.port,
            client_type=ClientType.THRIFT_ROCKET_CLIENT_TYPE,
        ) as client:
            stream = await asyncio.wait_for(client.stream_func(), timeout=5.0)
            return [value async for value in stream]
    finally:
        server.stop()
        await asyncio.wait_for(serve_task, timeout=5.0)


class WorkerExecutionTest(TestCase):
    async def asyncSetUp(self) -> None:
        self.maxDiff = None

    async def test_enable_cpu_worker_threads_runs_factory_requests_on_workers(
        self,
    ) -> None:
        # GIVEN
        expected_excluded_thread = threading.current_thread()
        request_threads: list[threading.Thread] = []
        server = ThriftServer(lambda: ThreadRecordingAnswer(request_threads), ip="::1")
        server.enable_cpu_worker_threads(2)
        expected_response = 42
        expected_request_count = 1

        # WHEN
        actual_response = await serve_and_ask_once(server)

        # THEN
        self.assertEqual(expected_response, actual_response)
        self.assertEqual(expected_request_count, len(request_threads))
        self.assertNotIn(expected_excluded_thread, request_threads)

    async def test_enable_cpu_worker_threads_runs_shared_handler_requests_on_workers(
        self,
    ) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        request_threads: list[threading.Thread] = []
        server = ThriftServer(ThreadRecordingAnswer(request_threads), ip="::1")
        server.enable_cpu_worker_threads(2)
        expected_response = 42
        expected_request_count = 1

        # WHEN
        actual_response = await serve_and_ask_once(server)

        # THEN
        self.assertEqual(expected_response, actual_response)
        self.assertEqual(expected_request_count, len(request_threads))
        self.assertIsNot(control_thread, request_threads[0])

    async def test_enable_cpu_worker_threads_back_to_one_stays_single_threaded(
        self,
    ) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        request_threads: list[threading.Thread] = []
        server = ThriftServer(lambda: ThreadRecordingAnswer(request_threads), ip="::1")
        server.enable_cpu_worker_threads(2)
        server.enable_cpu_worker_threads(1)
        expected_response = 42
        expected_request_threads = [control_thread]

        # WHEN
        actual_response = await serve_and_ask_once(server)

        # THEN
        self.assertEqual(expected_response, actual_response)
        self.assertEqual(expected_request_threads, request_threads)

    async def test_enable_cpu_worker_threads_runs_stream_methods_on_workers(
        self,
    ) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        stream_threads: list[threading.Thread] = []
        server = ThriftServer(
            lambda: ThreadRecordingStream(stream_threads, count=3), ip="::1"
        )
        server.enable_cpu_worker_threads(2)
        expected_values = [0, 1, 2]
        expected_thread_count = 4

        # WHEN
        actual_values = await serve_and_read_stream(server)

        # THEN
        self.assertEqual(expected_values, actual_values)
        self.assertEqual(expected_thread_count, len(stream_threads))
        self.assertNotIn(control_thread, stream_threads)
        self.assertEqual({stream_threads[0]}, set(stream_threads))

    async def test_stop_finishes_while_a_worker_stream_is_open(self) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        stream_threads: list[threading.Thread] = []
        cleanup: list[CleanupRecord] = []
        hold = asyncio.Event()
        server = ThriftServer(
            lambda: ThreadRecordingStream(
                stream_threads, count=1, hold=hold, cleanup=cleanup
            ),
            ip="::1",
        )
        server.enable_cpu_worker_threads(2)
        serve_task = asyncio.create_task(server.serve())
        address = await asyncio.wait_for(
            server.get_address(), timeout=SERVER_STARTUP_TIMEOUT
        )
        assert address.port is not None
        expected_first_value = 0
        expected_cleanup_phases = ["started", "ended"]

        async with get_client(
            TestingServiceChild,
            host="::1",
            port=address.port,
            client_type=ClientType.THRIFT_ROCKET_CLIENT_TYPE,
        ) as client:
            stream = await asyncio.wait_for(client.stream_func(), timeout=5.0)
            actual_first_value = await asyncio.wait_for(stream.__anext__(), timeout=5.0)

            # WHEN
            server.stop()
            await asyncio.wait_for(serve_task, timeout=30.0)

        # THEN
        self.assertEqual(expected_first_value, actual_first_value)
        self.assertIsNone(serve_task.exception())
        self.assertEqual(expected_cleanup_phases, [phase for phase, _, _ in cleanup])
        self.assertNotEqual(control_thread, stream_threads[0])
        self.assertEqual({stream_threads[0]}, {thread for _, thread, _ in cleanup})
        cleanup_loops = {loop for _, _, loop in cleanup}
        self.assertEqual(1, len(cleanup_loops))
        self.assertTrue(cleanup_loops.pop().is_closed())

    async def test_handler_factory_without_threads_serves_on_control(self) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        request_threads: list[threading.Thread] = []
        factory_calls: list[int] = []

        def create_handler() -> ThreadRecordingAnswer:
            factory_calls.append(1)
            return ThreadRecordingAnswer(request_threads)

        server = ThriftServer(create_handler, ip="::1")
        expected_response = 42
        expected_request_threads = [control_thread]
        expected_factory_calls = [1]

        # WHEN
        actual_response = await serve_and_ask_once(server)

        # THEN
        self.assertEqual(expected_response, actual_response)
        self.assertEqual(expected_request_threads, request_threads)
        self.assertEqual(expected_factory_calls, factory_calls)

    def test_handler_factory_that_returns_no_service_interface_raises(self) -> None:
        # GIVEN
        handler_factory = cast(Any, lambda: 42)
        expected_message = (
            "Handler factory returned int; expected a thrift-python ServiceInterface."
        )

        # WHEN
        with self.assertRaises(TypeError) as raised:
            ThriftServer(handler_factory, ip="::1")

        # THEN
        self.assertEqual(expected_message, str(raised.exception))

    def test_handler_that_is_neither_interface_nor_factory_raises(self) -> None:
        # GIVEN
        handler = cast(Any, 42)
        expected_message = (
            "handler must be a ServiceInterface, a callable that returns a "
            "ServiceInterface, or an AsyncProcessorFactory"
        )

        # WHEN
        with self.assertRaises(TypeError) as raised:
            ThriftServer(handler, ip="::1")

        # THEN
        self.assertEqual(expected_message, str(raised.exception))

    def test_enable_cpu_worker_threads_without_python_handler_raises(self) -> None:
        # GIVEN
        server = ThriftServer(None, ip="::1")
        expected_message = (
            "Threads need a thrift-python handler. Pass a thrift-python "
            "ServiceInterface instance or handler factory to the server."
        )

        # WHEN
        with self.assertRaises(TypeError) as raised:
            server.enable_cpu_worker_threads(2)

        # THEN
        self.assertEqual(expected_message, str(raised.exception))

    def test_enable_cpu_worker_threads_rejects_count_below_one(self) -> None:
        # GIVEN
        server = ThriftServer(ThreadRecordingAnswer([]), ip="::1")
        expected_message = "Thread count must be one or more; got 0."

        # WHEN
        with self.assertRaises(ValueError) as raised:
            server.enable_cpu_worker_threads(0)

        # THEN
        self.assertEqual(expected_message, str(raised.exception))

    def test_get_cpu_worker_threads_reports_the_enabled_count(self) -> None:
        # GIVEN
        server = ThriftServer(ThreadRecordingAnswer([]), ip="::1")
        server.enable_cpu_worker_threads(3)
        expected_count = 3

        # WHEN
        actual_count = server.get_cpu_worker_threads()

        # THEN
        self.assertEqual(expected_count, actual_count)

    def test_get_cpu_worker_threads_reports_one_without_a_call(self) -> None:
        # GIVEN
        server = ThriftServer(ThreadRecordingAnswer([]), ip="::1")
        expected_count = 1

        # WHEN
        actual_count = server.get_cpu_worker_threads()

        # THEN
        self.assertEqual(expected_count, actual_count)


class StreamTrace:
    def __init__(self) -> None:
        self.records: list[tuple[str, int, int, int]] = []
        self.blocked = threading.Event()
        self.blocked_streams = threading.Semaphore(0)
        self.cleaned = threading.Event()

    def record(self, handler: object, phase: str) -> None:
        self.records.append(
            (phase, id(handler), threading.get_ident(), id(asyncio.get_running_loop()))
        )


class WorkerStreamHandler(TestServiceInterface):
    def __init__(self, trace: StreamTrace, shared: bool) -> None:
        self.trace = trace
        self.shared = shared
        self.trace.record(self, "factory")
        self.ready: asyncio.Event | None = None

    async def __aenter__(self) -> WorkerStreamHandler:
        self.trace.record(self, "enter")
        if not self.shared:
            self.ready = asyncio.Event()
            self.ready.set()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.trace.record(self, "exit")

    async def add(self, num1: int, num2: int) -> int:
        self.trace.record(self, "unary")
        return num1 + num2

    async def nums(self, f: int, t: int) -> AsyncIterator[SimpleResponse]:
        self.trace.record(self, "initial")
        if f > t:
            raise ArithmeticException(msg="initial error")
        return self.generate(f, t)

    async def sumAndNums(
        self, f: int, t: int
    ) -> tuple[int, AsyncGenerator[SimpleResponse, None]]:
        self.trace.record(self, "initial")
        return sum(range(f, t)), self.generate(f, t)

    async def generate(self, f: int, t: int) -> AsyncGenerator[SimpleResponse, None]:
        ready = self.ready
        if ready is None:
            ready = asyncio.Event()
            ready.set()
        try:
            for value in range(f, t):
                await ready.wait()
                self.trace.record(self, "yield")
                yield SimpleResponse(value=str(value))
                if f == -1:
                    self.trace.record(self, "error")
                    raise ArithmeticException(msg="stream error")
                if f == -2:
                    self.trace.blocked.set()
                    self.trace.blocked_streams.release()
                    await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            self.trace.record(self, "cleanup")
            self.trace.cleaned.set()


class StreamOnlyWorkerHandler(WorkerStreamHandler):
    def getFunctionTable(self) -> dict[bytes, FunctionEntry]:
        return {
            name: entry
            for name, entry in super().getFunctionTable().items()
            if entry.rpc_kind == RpcKind.SINGLE_REQUEST_STREAMING_RESPONSE
        }


async def wait_for_thread_event(event: threading.Event) -> None:
    if not await asyncio.to_thread(event.wait, SERVER_STARTUP_TIMEOUT):
        raise TimeoutError("Stream event did not arrive")


@contextlib.asynccontextmanager
async def running_stream_server(
    count: int | None, shared: bool, trace: StreamTrace, stream_only: bool = False
) -> AsyncIterator[tuple[ThriftServer, asyncio.Task[None], int]]:
    handler_class = StreamOnlyWorkerHandler if stream_only else WorkerStreamHandler
    server = ThriftServer(
        handler_class(trace, shared)
        if shared
        else lambda: handler_class(trace, shared),
        ip="::1",
    )
    if count is not None:
        server.enable_cpu_worker_threads(count)
    serve_task = asyncio.create_task(server.serve())
    try:
        address = await asyncio.wait_for(
            server.get_address(), timeout=SERVER_STARTUP_TIMEOUT
        )
        assert address.port is not None
        yield server, serve_task, address.port
    finally:
        server.stop()
        if not serve_task.cancelled():
            await asyncio.wait_for(
                asyncio.shield(serve_task), timeout=SERVER_STARTUP_TIMEOUT
            )


def stream_client(port: int) -> TestService.Async:
    return get_client(
        TestService,
        host="::1",
        port=port,
        client_type=ClientType.THRIFT_ROCKET_CLIENT_TYPE,
    )


class WorkerStreamExecutionTest(TestCase):
    def assert_stream_placement(
        self, trace: StreamTrace, count: int | None, shared: bool
    ) -> None:
        control = (threading.get_ident(), id(asyncio.get_running_loop()))
        initial = next(record for record in trace.records if record[0] == "initial")
        selected = initial[2:]
        if count is None or count == 1:
            self.assertEqual(control, selected)
        else:
            self.assertNotEqual(selected[0], control[0])
            self.assertNotEqual(selected[1], control[1])
        stream_records = [
            record
            for record in trace.records
            if record[0] in ("initial", "yield", "error", "cleanup")
        ]
        self.assertTrue(stream_records)
        for record in stream_records:
            self.assertEqual(initial[1:], record[1:])
        if not shared:
            owner_records = [
                record
                for record in trace.records
                if record[1] == initial[1] and record[0] in ("factory", "enter", "exit")
            ]
            self.assertEqual(
                ["factory", "enter", "exit"], [record[0] for record in owner_records]
            )
            for record in owner_records:
                self.assertEqual(selected, record[2:])
        self.assertLess(
            next(i for i, record in enumerate(trace.records) if record[0] == "cleanup"),
            next(i for i, record in enumerate(trace.records) if record[0] == "exit"),
        )

    @parameterized.expand(
        [
            (None, False, False),
            (1, False, False),
            (1, True, False),
            (2, False, False),
            (4, False, False),
            (2, True, False),
            (4, True, False),
            (2, False, True),
        ]
    )
    async def test_stream_response_and_items(
        self, count: int | None, shared: bool, stream_only: bool
    ) -> None:
        # GIVEN
        trace = StreamTrace()
        expected_response = 18
        expected_items = [SimpleResponse(value=str(value)) for value in range(3, 7)]
        async with running_stream_server(count, shared, trace, stream_only) as (
            _,
            _,
            port,
        ):
            async with stream_client(port) as client:
                # WHEN
                actual_response, stream = await client.sumAndNums(3, 7)
                actual_items = [item async for item in stream]

        # THEN
        self.assertEqual(expected_response, actual_response)
        self.assertEqual(expected_items, actual_items)
        self.assert_stream_placement(trace, count, shared)

    @parameterized.expand([(2, False), (4, False), (2, True)])
    async def test_empty_stream(self, count: int, shared: bool) -> None:
        # GIVEN
        trace = StreamTrace()
        expected_items: list[SimpleResponse] = []
        async with running_stream_server(count, shared, trace) as (_, _, port):
            async with stream_client(port) as client:
                # WHEN
                stream = await client.nums(0, 0)
                actual_items = [item async for item in stream]

        # THEN
        self.assertEqual(expected_items, actual_items)
        self.assert_stream_placement(trace, count, shared)

    @parameterized.expand([(False,), (True,)])
    async def test_declared_initial_and_stream_errors(self, shared: bool) -> None:
        # GIVEN
        trace = StreamTrace()
        expected_first_item = SimpleResponse(value="-1")
        expected_sum = 42
        expected_failed_initial_count = 1
        async with running_stream_server(2, shared, trace) as (_, _, port):
            async with stream_client(port) as client:
                # WHEN
                with self.assertRaises(ArithmeticException) as initial_raised:
                    await client.nums(2, 1)
                failed_initial = [
                    record for record in trace.records if record[0] == "initial"
                ]
                stream = await client.nums(-1, 3)
                actual_first_item = await stream.__anext__()
                with self.assertRaises(ArithmeticException) as stream_raised:
                    await stream.__anext__()
                actual_sum = await client.add(20, 22)

        # THEN
        self.assertEqual("initial error", initial_raised.exception.msg)
        self.assertEqual(expected_first_item, actual_first_item)
        self.assertEqual("stream error", stream_raised.exception.msg)
        self.assertEqual(expected_sum, actual_sum)
        self.assertEqual(expected_failed_initial_count, len(failed_initial))
        self.assertNotEqual(threading.get_ident(), failed_initial[0][2])
        trace.records.remove(failed_initial[0])
        self.assert_stream_placement(trace, 2, shared)

    @parameterized.expand([(False,), (True,)])
    async def test_client_cancel_cleanup_and_unary_capacity(self, shared: bool) -> None:
        # GIVEN
        trace = StreamTrace()
        expected_first_item = SimpleResponse(value="-2")
        expected_sum = 42
        async with running_stream_server(2, shared, trace) as (_, _, port):
            async with stream_client(port) as client:
                stream = await client.nums(-2, 3)
                actual_first_item = await stream.__anext__()
                await wait_for_thread_event(trace.blocked)

                # WHEN
                actual_sum_while_open = await asyncio.wait_for(client.add(20, 22), 5)
                cleaned_while_open = trace.cleaned.is_set()
            await wait_for_thread_event(trace.cleaned)
            async with stream_client(port) as client:
                actual_sum_after_close = await client.add(19, 23)

        # THEN
        self.assertEqual(expected_first_item, actual_first_item)
        self.assertEqual(expected_sum, actual_sum_while_open)
        self.assertFalse(cleaned_while_open)
        self.assertEqual(expected_sum, actual_sum_after_close)
        self.assert_stream_placement(trace, 2, shared)

    async def test_two_open_streams_release_initial_worker_capacity(self) -> None:
        # GIVEN
        trace = StreamTrace()
        expected_first_item = SimpleResponse(value="-2")
        expected_sum = 42
        expected_records_per_phase = 2
        async with running_stream_server(2, False, trace) as (_, _, port):
            async with stream_client(port) as client:
                streams = [await client.nums(-2, 3) for _ in range(2)]
                for stream in streams:
                    self.assertEqual(expected_first_item, await stream.__anext__())
                    self.assertTrue(
                        await asyncio.to_thread(
                            trace.blocked_streams.acquire,
                            timeout=SERVER_STARTUP_TIMEOUT,
                        )
                    )

                # WHEN
                actual_sum = await asyncio.wait_for(client.add(20, 22), 5)
                cleaned_while_open = trace.cleaned.is_set()

        # THEN
        self.assertEqual(expected_sum, actual_sum)
        self.assertFalse(cleaned_while_open)
        for phase in ("initial", "yield", "cleanup"):
            records = [record for record in trace.records if record[0] == phase]
            self.assertEqual(expected_records_per_phase, len(records))
            self.assertNotIn(threading.get_ident(), [record[2] for record in records])

    @parameterized.expand([(2, False), (4, False), (2, True)])
    async def test_native_stop_drains_active_stream(
        self, count: int, cancel_serve: bool
    ) -> None:
        # GIVEN
        trace = StreamTrace()
        expected_first_item = SimpleResponse(value="-2")
        async with running_stream_server(count, False, trace) as (
            server,
            serve_task,
            port,
        ):
            async with stream_client(port) as client:
                stream = await client.nums(-2, 3)
                self.assertEqual(expected_first_item, await stream.__anext__())
                await wait_for_thread_event(trace.blocked)

                # WHEN
                if cancel_serve:
                    serve_task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(
                            asyncio.shield(serve_task), SERVER_STARTUP_TIMEOUT
                        )
                else:
                    server.stop()
                    await asyncio.wait_for(
                        asyncio.shield(serve_task), SERVER_STARTUP_TIMEOUT
                    )

                # THEN
                self.assertTrue(trace.cleaned.is_set())
                with self.assertRaises(ApplicationError) as raised:
                    await asyncio.wait_for(stream.__anext__(), 5)
                self.assertEqual(
                    ApplicationErrorType.INTERRUPTION, raised.exception.type
                )
        self.assert_stream_placement(trace, count, False)

    @parameterized.expand([(False,), (True,)])
    async def test_stream_credit_timeout_cleans_on_owner_loop(
        self, shared: bool
    ) -> None:
        # GIVEN
        trace = StreamTrace()
        options = RpcOptions()
        options.chunk_buffer_size = 1
        expected_first_item = SimpleResponse(value="0")
        async with running_stream_server(2, shared, trace) as (server, _, port):
            server.set_stream_expire_time(0.1)
            async with stream_client(port) as client:
                stream = await client.nums(0, 1000000, rpc_options=options)
                self.assertEqual(expected_first_item, await stream.__anext__())

                # WHEN
                await wait_for_thread_event(trace.cleaned)

                # THEN
                self.assertLess(
                    sum(record[0] == "yield" for record in trace.records), 1000000
                )
                with self.assertRaises(ApplicationError) as raised:
                    _ = [item async for item in stream]
                self.assertEqual(ApplicationErrorType.TIMEOUT, raised.exception.type)
        self.assert_stream_placement(trace, 2, shared)


class OnewayTrace:
    """Records the thread of each oneway call that a handler runs. A oneway
    client returns before the server runs the handler, so a test counts
    `arrivals` to know when each call reached its handler."""

    def __init__(self) -> None:
        self.threads: list[threading.Thread] = []
        self.arrivals = threading.Semaphore(0)

    def record(self) -> None:
        self.threads.append(threading.current_thread())
        self.arrivals.release()

    async def arrived(self) -> bool:
        return await asyncio.to_thread(
            self.arrivals.acquire, timeout=SERVER_STARTUP_TIMEOUT
        )


class OnewayRecorder(TestServiceInterface):
    def __init__(self, trace: OnewayTrace) -> None:
        self._trace = trace

    async def oneway(self) -> None:
        self._trace.record()


def oneway_recorder_factory(trace: OnewayTrace) -> Callable[[], OnewayRecorder]:
    return lambda: OnewayRecorder(trace)


class HeldOnewayHandler(TestServiceInterface):
    """Sets `started` when its oneway call starts, holds the call until the
    test sets `release`, and then records the call in `trace`."""

    def __init__(
        self,
        trace: OnewayTrace,
        started: threading.Event,
        release: threading.Event,
    ) -> None:
        self._trace = trace
        self._started = started
        self._release = release

    async def oneway(self) -> None:
        self._started.set()
        await asyncio.to_thread(self._release.wait, SERVER_STARTUP_TIMEOUT)
        self._trace.record()


@dataclass(frozen=True)
class RunningOnewayServer:
    server: ThriftServer
    serve_task: asyncio.Task[None]
    port: int


@contextlib.asynccontextmanager
async def running_oneway_server(
    handler: TestServiceInterface | Callable[[], TestServiceInterface],
) -> AsyncIterator[RunningOnewayServer]:
    server = ThriftServer(handler, ip="::1")
    server.enable_cpu_worker_threads(2)
    serve_task = asyncio.create_task(server.serve())
    try:
        address = await asyncio.wait_for(
            server.get_address(), timeout=SERVER_STARTUP_TIMEOUT
        )
        assert address.port is not None
        yield RunningOnewayServer(server, serve_task, address.port)
    finally:
        server.stop()
        await asyncio.wait_for(
            asyncio.shield(serve_task), timeout=SERVER_STARTUP_TIMEOUT
        )


class OnewayWorkerExecutionTest(TestCase):
    @parameterized.expand(
        [
            ("handler_factory", oneway_recorder_factory),
            ("shared_handler", OnewayRecorder),
        ]
    )
    async def test_enable_cpu_worker_threads_runs_oneway_methods_on_workers(
        self,
        _mode: str,
        make_handler: Callable[
            [OnewayTrace], OnewayRecorder | Callable[[], OnewayRecorder]
        ],
    ) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        trace = OnewayTrace()
        call_count = 8
        expected_arrivals = [True] * call_count

        # WHEN
        async with running_oneway_server(make_handler(trace)) as running:
            async with get_client(TestService, host="::1", port=running.port) as client:
                for _ in range(call_count):
                    await client.oneway()
                actual_arrivals = [await trace.arrived() for _ in range(call_count)]

        # THEN
        self.assertEqual(expected_arrivals, actual_arrivals)
        self.assertNotIn(control_thread, trace.threads)

    async def test_stop_waits_for_a_oneway_call_in_flight_on_a_worker(
        self,
    ) -> None:
        # GIVEN
        control_thread = threading.current_thread()
        trace = OnewayTrace()
        started = threading.Event()
        release = threading.Event()
        expected_record_count = 1
        async with running_oneway_server(
            lambda: HeldOnewayHandler(trace, started, release)
        ) as running:
            async with get_client(TestService, host="::1", port=running.port) as client:
                await client.oneway()
                await wait_for_thread_event(started)

                # WHEN
                running.server.stop()
                done_while_held, _ = await asyncio.wait(
                    {running.serve_task}, timeout=0.2
                )
                release.set()
                await asyncio.wait_for(
                    asyncio.shield(running.serve_task), timeout=SERVER_STARTUP_TIMEOUT
                )

        # THEN
        self.assertEqual(set(), done_while_held)
        self.assertIsNone(running.serve_task.exception())
        self.assertEqual(expected_record_count, len(trace.threads))
        self.assertNotIn(control_thread, trace.threads)

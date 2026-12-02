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
from collections.abc import AsyncIterator
from ipaddress import IPv4Address, IPv6Address
from unittest import IsolatedAsyncioTestCase

from parameterized import parameterized
from thrift.lib.python.test.test_server import TestServer
from thrift.python.client import ClientType, get_client, get_sync_client
from thrift.python.exceptions import ApplicationError, ApplicationErrorType
from thrift.python.unknown_declared_exception.thrift_clients import (
    NewExceptionService,
    OldExceptionService,
)
from thrift.python.unknown_declared_exception.thrift_services import (
    NewExceptionServiceInterface,
)
from thrift.python.unknown_declared_exception.thrift_types import AddedException

MESSAGE = "added in the new IDL"
UNARY_METHODS = ("voidMethod", "valueMethod")
CLIENT_TYPES = [
    ("rocket", ClientType.THRIFT_ROCKET_CLIENT_TYPE),
    ("header", ClientType.THRIFT_HEADER_CLIENT_TYPE),
]
ROCKET = ClientType.THRIFT_ROCKET_CLIENT_TYPE


class NewHandler(NewExceptionServiceInterface):
    def __init__(self, throw: bool) -> None:
        super().__init__()
        self.throw = throw

    def maybe_throw(self) -> None:
        if self.throw:
            raise AddedException(message=MESSAGE)

    async def voidMethod(self) -> None:
        self.maybe_throw()

    async def valueMethod(self) -> int:
        self.maybe_throw()
        return 42

    async def streamMethod(self) -> AsyncIterator[int]:
        self.maybe_throw()

        async def gen() -> AsyncIterator[int]:
            yield 1
            yield 2

        return gen()


def local_server(throw: bool) -> TestServer:
    return TestServer(handler=NewHandler(throw), ip="::1")


def call_sync(
    ip: str | IPv4Address | IPv6Address,
    port: int,
    client_type: ClientType,
    method: str,
) -> object:
    with get_sync_client(
        OldExceptionService, host=ip, port=port, client_type=client_type
    ) as client:
        return getattr(client, method)()


class UnknownDeclaredExceptionTest(IsolatedAsyncioTestCase):
    def assert_unknown_declared_exception(self, error: ApplicationError) -> None:
        self.assertEqual(error.type, ApplicationErrorType.MISSING_RESULT)
        # The thrift-python server names the exception with its py3 namespace.
        self.assertEqual(
            error.message,
            f"failed: unknown declared exception thrift.python.AddedException: {MESSAGE}",
        )

    @parameterized.expand(CLIENT_TYPES)
    async def test_async_client_reports_unknown_declared_exception(
        self, _name: str, client_type: ClientType
    ) -> None:
        async with local_server(throw=True) as sa:
            assert sa.ip and sa.port
            async with get_client(
                OldExceptionService, host=sa.ip, port=sa.port, client_type=client_type
            ) as client:
                for method in UNARY_METHODS:
                    with self.subTest(method=method):
                        with self.assertRaises(ApplicationError) as cm:
                            await getattr(client, method)()
                        self.assert_unknown_declared_exception(cm.exception)

    @parameterized.expand(CLIENT_TYPES)
    async def test_sync_client_reports_unknown_declared_exception(
        self, _name: str, client_type: ClientType
    ) -> None:
        async with local_server(throw=True) as sa:
            assert sa.ip and sa.port
            for method in UNARY_METHODS:
                with self.subTest(method=method):
                    with self.assertRaises(ApplicationError) as cm:
                        await asyncio.to_thread(
                            call_sync, sa.ip, sa.port, client_type, method
                        )
                    self.assert_unknown_declared_exception(cm.exception)

    async def test_stream_initial_response_reports_unknown_declared_exception(
        self,
    ) -> None:
        async with local_server(throw=True) as sa:
            assert sa.ip and sa.port
            async with get_client(
                OldExceptionService, host=sa.ip, port=sa.port, client_type=ROCKET
            ) as client:
                with self.assertRaises(ApplicationError) as cm:
                    await client.streamMethod()
                self.assert_unknown_declared_exception(cm.exception)

    @parameterized.expand(CLIENT_TYPES)
    async def test_success_is_unchanged(
        self, _name: str, client_type: ClientType
    ) -> None:
        async with local_server(throw=False) as sa:
            assert sa.ip and sa.port
            async with get_client(
                OldExceptionService, host=sa.ip, port=sa.port, client_type=client_type
            ) as client:
                self.assertIsNone(await client.voidMethod())
                self.assertEqual(await client.valueMethod(), 42)
                if client_type == ROCKET:
                    stream = await client.streamMethod()
                    self.assertEqual([i async for i in stream], [1, 2])
            self.assertIsNone(
                await asyncio.to_thread(
                    call_sync, sa.ip, sa.port, client_type, "voidMethod"
                )
            )
            self.assertEqual(
                await asyncio.to_thread(
                    call_sync, sa.ip, sa.port, client_type, "valueMethod"
                ),
                42,
            )

    async def test_known_exception_is_unchanged(self) -> None:
        async with local_server(throw=True) as sa:
            assert sa.ip and sa.port
            async with get_client(
                NewExceptionService, host=sa.ip, port=sa.port, client_type=ROCKET
            ) as client:
                for method in (*UNARY_METHODS, "streamMethod"):
                    with self.subTest(method=method):
                        with self.assertRaises(AddedException) as cm:
                            await getattr(client, method)()
                        self.assertEqual(cm.exception.message, MESSAGE)

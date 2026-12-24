#!/usr/bin/env python3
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
import struct
import time
import unittest
from unittest import mock

from thrift.async_common import AsyncioRpcConnectionContext, FramedProtocol
from thrift.transport.THeaderTransport import MAX_FRAME_SIZE


class CollectingProtocol(FramedProtocol):
    """Records the frames data_received() hands off."""

    def __init__(self):
        super().__init__()
        self.transport = mock.Mock()
        self.frames = []

    async def message_received(self, frame):
        self.frames.append(frame)


class TestFramedProtocol(unittest.IsolatedAsyncioTestCase):
    async def test_frame_split_across_reads(self):
        payload = b"abcdefgh" * 128
        header = struct.pack("!I", len(payload))
        proto = CollectingProtocol()
        proto.data_received(header)
        for i in range(0, len(payload), 7):
            proto.data_received(payload[i : i + 7])
        await asyncio.sleep(0)
        self.assertEqual(proto.frames, [header + payload])

    async def test_several_frames_in_one_read(self):
        frames = [struct.pack("!I", n) + bytes([n]) * n for n in (1, 2, 3)]
        proto = CollectingProtocol()
        proto.data_received(b"".join(frames) + b"\x00\x00")
        await asyncio.sleep(0)
        self.assertEqual(proto.frames, frames)
        self.assertFalse(proto.transport.close.called)

    async def test_oversized_frame_closes_transport(self):
        proto = CollectingProtocol()
        proto.data_received(struct.pack("!I", MAX_FRAME_SIZE + 1))
        await asyncio.sleep(0)
        self.assertEqual(proto.frames, [])
        self.assertTrue(proto.transport.close.called)

    async def test_split_frame_is_not_recopied_per_read(self):
        # The buffer used to be rebuilt on every read, so accumulating a
        # frame cost time quadratic in its size: 8MiB dribbled in 1KiB
        # reads took over 40 seconds of event loop time here, against
        # well under a second once the buffer is appended to in place.
        size = 8 << 20
        chunk = b"x" * 1024
        proto = CollectingProtocol()
        proto.data_received(struct.pack("!I", size))
        started = time.monotonic()
        for _ in range(size // len(chunk)):
            proto.data_received(chunk)
        elapsed = time.monotonic() - started
        await asyncio.sleep(0)
        self.assertEqual(len(proto.frames), 1)
        self.assertEqual(len(proto.frames[0]), size + 4)
        self.assertLess(elapsed, 10)


class TestAsyncioRpcConnectionContext(unittest.TestCase):
    def test_getSockName(self):
        test_sock_laddr = ("198.51.100.29", 2929, 0, 0)  # TEST-NET-2
        client_socket = mock.Mock()
        client_socket.getsockname.return_value = test_sock_laddr
        context = AsyncioRpcConnectionContext(client_socket)

        ret = context.getSockName()

        self.assertEqual(ret, test_sock_laddr)

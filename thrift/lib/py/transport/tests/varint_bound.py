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


import struct
import unittest
from io import BytesIO

from thrift.protocol.TCompactProtocol import readVarint
from thrift.protocol.TProtocol import TProtocolException
from thrift.transport.THeaderTransport import (
    CLIENT_TYPE,
    HEADER_MAGIC,
    THeaderTransport,
)
from thrift.transport.TTransport import TMemoryBuffer


class VarintBound(unittest.TestCase):
    def test_overlong_varint_is_rejected(self):
        # A valid varint for a 64-bit value is at most 10 bytes; an 11-byte run
        # of continuation bytes must be rejected rather than decoded.
        with self.assertRaises(TProtocolException):
            readVarint(BytesIO(b"\x80" * 11 + b"\x00"))

    def test_max_width_varint_still_decodes(self):
        # 10 bytes (nine 0x80 then 0x01) is the widest legal encoding.
        self.assertEqual(readVarint(BytesIO(b"\x80" * 9 + b"\x01")), 1 << 63)

    def test_header_frame_with_overlong_varint(self):
        # The header-transport parser reads the proto id, header count, transform
        # ids and info-header lengths as varints before any method dispatch, so an
        # overlong varint in the header section is reachable pre-dispatch.
        body = b"\x80" * 2048
        sz = 10 + len(body)
        frame = (
            struct.pack("!I", sz)
            + struct.pack("!HH", HEADER_MAGIC >> 16, 0)
            + struct.pack("!I", 0)
            + struct.pack("!H", len(body) // 4)
            + body
        )
        trans = THeaderTransport(
            TMemoryBuffer(frame), client_types=[CLIENT_TYPE.HEADER]
        )
        with self.assertRaises(TProtocolException):
            trans.readFrame(0)


if __name__ == "__main__":
    unittest.main()

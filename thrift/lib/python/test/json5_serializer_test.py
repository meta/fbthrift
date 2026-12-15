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


from __future__ import annotations

import json
import unittest

import facebook.thrift.json5.json5_negative_test.thrift_types as negative_types
import facebook.thrift.json5.json5_test.thrift_mutable_types as mutable_test_types
import facebook.thrift.json5.json5_test.thrift_types as test_types
import thrift.python.mutable_serializer as mutable_serializer
from thrift.python.exceptions import Error, ProtocolError, ProtocolErrorType
from thrift.python.serializer import (
    deserialize,
    JSON5_MODE,
    Json5ProtocolWriterOptions,
    JsonWriterOptions,
    KeyOrder,
    Protocol,
    serialize,
    serialize_iobuf,
)

# Shared cases thrift-python does not pass yet. It orders set elements with
# `<`, which for sets is the subset relation, so `{2}` comes before `{1, 2}`,
# and which maps do not support.
KNOWN_FAILURES: frozenset[str] = frozenset({"SetSet", "MapSet"})


def shared_test_cases() -> list[test_types.TestCase]:
    return [tc for tc in test_types.testCases if tc.name not in KNOWN_FAILURES]


class Json5SerializerTest(unittest.TestCase):
    """Test JSON5 serialization using test cases from json5_test.thrift."""

    def test_deserialize(self) -> None:
        for tc in shared_test_cases():
            with self.subTest(tc.name):
                for input_json in [tc.json, tc.json5, *tc.additionalInputs]:
                    result = deserialize(
                        test_types.Example, input_json.encode(), Protocol.JSON5
                    )
                    self.assertEqual(
                        serialize(
                            result,
                            Protocol.JSON5,
                            options=Json5ProtocolWriterOptions(),
                        ).decode(),
                        tc.json,
                        f"Failed for input: {input_json}",
                    )
                    self.assertEqual(
                        serialize(result, Protocol.JSON5, options=JSON5_MODE).decode(),
                        tc.json5,
                        f"Failed for input: {input_json}",
                    )
                    if tc.example is not None:
                        self.assertEqual(
                            result, tc.example, f"Failed for input: {input_json}"
                        )

    def test_serialize(self) -> None:
        for tc in shared_test_cases():
            if tc.example is None:
                continue
            with self.subTest(tc.name):
                self.assertEqual(
                    serialize(
                        tc.example, Protocol.JSON5, options=Json5ProtocolWriterOptions()
                    ).decode(),
                    tc.json,
                )
                self.assertEqual(
                    serialize(tc.example, Protocol.JSON5, options=JSON5_MODE).decode(),
                    tc.json5,
                )


class Json5EncoderExtraTest(unittest.TestCase):
    def test_serialize_int(self) -> None:
        for value in [0, 42, -42, 2147483647, -2147483648]:
            with self.subTest(value=value):
                data = test_types.Example(i32Value=value)
                json_str = serialize(data, protocol=Protocol.JSON5).decode()
                parsed = json.loads(json_str)
                self.assertEqual(parsed["i32Value"], value)

    def test_serialize_float(self) -> None:
        for value in [
            0.0,
            1.5,
            -1.5,
            0.1,
            # Scientific notation must serialize as "1e-05", not the JSON5
            # "1.e-05" form that json.loads rejects.
            1e-05,
        ]:
            with self.subTest(value=value):
                data = test_types.Example(doubleValue=value)
                json_str = serialize(data, protocol=Protocol.JSON5).decode()
                parsed = json.loads(json_str)
                self.assertEqual(parsed["doubleValue"], value)

    def test_serialize_string(self) -> None:
        for value in [
            "",
            "Hello, world!",
            'Say "Hello"!',
            "Hello,\nworld!",
            "\U0001f44b",
        ]:
            with self.subTest(value=value):
                data = test_types.Example(stringValue=value)
                json_str = serialize(data, protocol=Protocol.JSON5).decode()
                parsed = json.loads(json_str)
                self.assertEqual(parsed["stringValue"], value)


class Json5NegativeTest(unittest.TestCase):
    """Test that JSON5 decoder rejects invalid inputs."""

    def test_error_message_with_non_ascii_byte(self) -> None:
        with self.assertRaisesRegex(Error, r"expected value, got '\\xa0'"):
            deserialize(test_types.Example, b'{"i64Value": \xa0}', Protocol.JSON5)

    def test_negative(self) -> None:
        cases = [
            ("enum", negative_types.enumValidationNegativeCases),
            ("type", negative_types.typeValidationNegativeCases),
            ("typeMismatch", negative_types.typeMismatchNegativeCases),
            ("format", negative_types.formatValidationNegativeCases),
            ("overflow", negative_types.overflowValidationNegativeCases),
        ]
        for category, test_cases in cases:
            for tc in test_cases:
                with self.subTest(f"{category}_{tc.name}"):
                    with self.assertRaises(Error):
                        deserialize(
                            test_types.Example, tc.json.encode(), Protocol.JSON5
                        )

    def test_invalid_utf8(self) -> None:
        for tc in negative_types.invalidUtf8NegativeCases:
            with self.subTest(tc.name):
                with self.assertRaises(Error):
                    deserialize(test_types.Example, tc.json, Protocol.JSON5)


class Json5SerializerOptionTest(unittest.TestCase):
    def test_serialize_json5_trailing_comma(self) -> None:
        example = test_types.Example(i64Value=42)
        options = Json5ProtocolWriterOptions(
            writer=JsonWriterOptions(object_trailing_comma=True, indent_width=0)
        )
        result = serialize(example, Protocol.JSON5, options=options).decode()
        self.assertEqual(result, '{"i64Value":42,}')

    def test_serialize_json5_compact(self) -> None:
        """indent_width=0 produces compact output."""
        example = test_types.Example(i64Value=42, stringValue="hello")
        options = Json5ProtocolWriterOptions(writer=JsonWriterOptions(indent_width=0))
        result = serialize(example, Protocol.JSON5, options=options).decode()
        self.assertEqual(result, '{"i64Value":42,"stringValue":"hello"}')

    def test_serialize_json5_allow_nan_inf(self) -> None:
        example = test_types.Example(infValue=float("inf"))
        options = Json5ProtocolWriterOptions(
            writer=JsonWriterOptions(allow_nan_inf=True, indent_width=0)
        )
        result = serialize(example, Protocol.JSON5, options=options).decode()
        self.assertEqual(result, '{"infValue":Infinity}')

    def test_serialize_json5_whole_number_float_without_fraction(self) -> None:
        example = test_types.Example(floatValue=3.0, doubleValue=100000.0)
        options = Json5ProtocolWriterOptions(writer=JsonWriterOptions(indent_width=0))
        result = serialize(example, Protocol.JSON5, options=options).decode()
        self.assertEqual(result, '{"floatValue":3.0,"doubleValue":100000.0}')

        options = Json5ProtocolWriterOptions(
            writer=JsonWriterOptions(
                whole_number_float_without_fraction=True, indent_width=0
            )
        )
        result = serialize(example, Protocol.JSON5, options=options)
        self.assertEqual(result, b'{"floatValue":3,"doubleValue":100000}')
        self.assertEqual(
            deserialize(test_types.Example, result, Protocol.JSON5), example
        )

    def test_serialize_json5_iobuf(self) -> None:
        """serialize_iobuf with options returns an IOBuf with the same content."""
        example = test_types.Example(i64Value=42, stringValue="hello")
        options = Json5ProtocolWriterOptions()
        iobuf_result = bytes(serialize_iobuf(example, Protocol.JSON5, options=options))
        bytes_result = serialize(example, Protocol.JSON5, options=options)
        self.assertEqual(iobuf_result, bytes_result)

    def test_serialize_json5_default_options_matches_no_options(self) -> None:
        """Default options produces the same output as no options."""
        for tc in shared_test_cases():
            with self.subTest(tc.name):
                example = deserialize(
                    test_types.Example, tc.json.encode(), Protocol.JSON5
                )
                without_options = serialize(example, Protocol.JSON5)
                with_options = serialize(
                    example,
                    Protocol.JSON5,
                    options=Json5ProtocolWriterOptions(),
                )
                self.assertEqual(without_options, with_options)

    def test_json5_options_invalid_protocol(self) -> None:
        """options raises ValueError when protocol is not JSON5."""
        example = test_types.Example(i64Value=42)
        with self.assertRaises(ValueError):
            serialize(
                example,
                Protocol.COMPACT,
                options=Json5ProtocolWriterOptions(),
            )

    def test_serialize_unspecified_preserves_iteration_order(self) -> None:
        """With key_order=UNSPECIFIED the C++ writer must not sort: keys
        appear in the container's iteration order. Python dicts preserve
        insertion order, so the emitted order must match the Python
        insertion order.
        """
        keys = [3, 1, 2]  # intentionally unsorted insertion order
        example = test_types.Example(i32AsKey={k: k * 10 for k in keys})
        options = Json5ProtocolWriterOptions(key_order=KeyOrder.UNSPECIFIED)
        result = serialize(example, Protocol.JSON5, options=options).decode()

        parsed = json.loads(result)
        emitted_keys = [entry["key"] for entry in parsed["i32AsKey"]]
        # No sorting: C++ order must match Python's insertion order.
        self.assertEqual(emitted_keys, keys)


class Json5WriterOptionsTest(unittest.TestCase):
    def test_json5_mode_cannot_be_changed(self) -> None:
        with self.assertRaises(AttributeError):
            # pyrefly: ignore [read-only]
            JSON5_MODE.enum_as_integer = True


class Json5SerializeErrorTest(unittest.TestCase):
    def test_invalid_utf8_string(self) -> None:
        # Binary encoding of an `Example` whose `stringValue` is not UTF-8.
        buf = b"\x0b\x00\x02\x00\x00\x00\x03\xfa\xf0\xef\x00"
        immutable = deserialize(test_types.Example, buf, Protocol.BINARY)
        mutable = mutable_serializer.deserialize(
            mutable_test_types.Example, buf, Protocol.BINARY
        )
        with self.assertRaises(ProtocolError) as ctx:
            serialize(immutable, Protocol.JSON5)
        self.assertEqual(ctx.exception.type, ProtocolErrorType.INVALID_DATA)
        with self.assertRaises(ProtocolError) as ctx:
            mutable_serializer.serialize(mutable, Protocol.JSON5)
        self.assertEqual(ctx.exception.type, ProtocolErrorType.INVALID_DATA)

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

import typing

import thrift.python.mutable_serializer as mutable_serializer
from thrift.python.adapter import Adapter
from thrift.python.mutable_types import MutableStruct
from thrift.python.types import Struct

T = typing.TypeVar("T", bound=MutableStruct)


class Packed:
    """
    Holds a serialized mutable struct, like Unicorn's `LazyAny`: `get()`
    decodes and caches the struct, and `pack()` serializes the cached struct
    again, so in-place edits to it reach the bytes.
    """

    __slots__ = ["_data", "_value"]

    def __init__(self, data: bytes = b"", value: MutableStruct | None = None) -> None:
        self._data = data
        self._value = value

    def get(self, cls: type[T]) -> T:
        if self._value is None:
            self._value = mutable_serializer.deserialize(cls, self._data)
        return typing.cast(T, self._value)

    def pack(self) -> bytes:
        if self._value is None:
            return self._data
        return mutable_serializer.serialize(self._value)


class PackedAdapter(Adapter[bytes, Packed]):
    @classmethod
    def from_thrift(
        cls,
        original: bytes,
        *,
        transitive_annotation: typing.Optional[Struct] = None,
        constant_uri: typing.Optional[str] = None,
    ) -> Packed:
        return Packed(original)

    @classmethod
    def to_thrift(
        cls,
        adapted: Packed,
        *,
        transitive_annotation: typing.Optional[Struct] = None,
        constant_uri: typing.Optional[str] = None,
    ) -> bytes:
        return adapted.pack()

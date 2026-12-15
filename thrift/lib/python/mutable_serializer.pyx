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

from cython.operator cimport dereference as deref
from cython.view cimport memoryview
from folly.iobuf cimport IOBuf, from_unique_ptr
from libcpp.utility cimport move as std_move
from thrift.python.exceptions cimport Error, ProtocolError
from thrift.python.exceptions import ProtocolErrorType
from thrift.python.mutable_exceptions cimport MutableGeneratedError
from thrift.python.mutable_types cimport (
    MutableStructInfo,
    MutableStructOrUnion,
    MutableUnion,
    MutableUnionInfo,
)
from thrift.python.protocol import Protocol
from thrift.python.serializer cimport to_c_json5_writer_options


cdef IOBuf _serialize_json5_iobuf(thrift_object, options):
    cdef const cDynamicStructInfo* info
    if isinstance(thrift_object, MutableUnion):
        info = (<MutableUnionInfo>thrift_object._fbthrift_mutable_struct_info).cpp_obj.get()
    else:
        info = (<MutableStructInfo>thrift_object._fbthrift_mutable_struct_info).cpp_obj.get()
    if isinstance(thrift_object, MutableGeneratedError):
        data = (<MutableGeneratedError>thrift_object)._fbthrift_data
    else:
        data = (<MutableStructOrUnion>thrift_object)._fbthrift_data
    return from_unique_ptr(
        std_move(c_mutable_serialize_json5(deref(info), data, to_c_json5_writer_options(options)))
    )


def serialize_iobuf(thrift_object, cProtocol protocol=cProtocol.COMPACT, options=None):
    """
    Serializes the given mutable Thrift object into an `IOBuf`, according to the given
    serialization `protocol`.

    Args:
        thrift_object (MutableStructOrUnion | MutableGeneratedError)

        protocol (cProtocol): Enum value of the serialization protocol to use.

        options (Json5ProtocolWriterOptions | None): JSON5 writer options. Only
            valid with `Protocol.JSON5`; `None` means default options.

    Raises:
      * `TypeError` if the given `thrift_object` is not a valid thrift-python object.
      * `ValueError` if `options` is given with a protocol other than `Protocol.JSON5`.
      * `ProtocolError` if JSON5 serialization fails (e.g. a string field holds
        invalid UTF-8).

    Returns (IOBuf) Serialized `thrift_object`, using the specified `protocol`.
    """
    if options is not None and protocol != cProtocol.JSON5:
        raise ValueError("options only valid with Protocol.JSON5")
    if not isinstance(thrift_object, (MutableStructOrUnion, MutableGeneratedError)):
        raise TypeError("thrift-python mutable serialization only supports mutable thrift-python types")
    if protocol == cProtocol.JSON5:
        try:
            return _serialize_json5_iobuf(thrift_object, options)
        except RuntimeError as e:
            raise ProtocolError(ProtocolErrorType.INVALID_DATA, str(e)) from None
    if isinstance(thrift_object, MutableStructOrUnion):
        return (<MutableStructOrUnion>thrift_object)._fbthrift_serialize(protocol)
    return (<MutableGeneratedError>thrift_object)._fbthrift_serialize(protocol)


def serialize(thrift_object, cProtocol protocol=cProtocol.COMPACT, options=None):
    """
    Returns the serialized form of `thrift_object` using the given Thrift
    (de)serialization `protocol`.

    Like `serialize_iobuf()`, but returns `bytes` instead of `IOBuf`.
    """
    return b''.join(serialize_iobuf(thrift_object, protocol, options))


def deserialize_with_length(thrift_class, buf, cProtocol protocol=cProtocol.COMPACT):
    """
    Deserializes the contents of `buf` as an instance of `thrift_class`, using the given
    Thrift (de)serialization `protocol`.

    Args:
        thrift_class (class):
            Type of the Thrift struct, union or exception to deserialize.

        buf (IOBuf | bytes | bytearray | memoryview):
            Source containing the serialized representation of the Thrift object to
            deserialize (using the given `protocol`).

        protocol (cProtocol): Enum value of the (de)serialization protocol to use.

    Raises:
      * `TypeError` if any input is of invalid type.
      * (Thrift) `Error` if any other exception is raised during deserialization.


    Returns: tuple(object, length), where:
        object: instance of `thrift_class`, deserialized from the given buffer.

        length: number of bytes read during deserialization.
    """
    if not issubclass(thrift_class, (MutableStructOrUnion, MutableGeneratedError)):
        raise TypeError(
            "thrift-python deserialization only supports thrift-python types"
        )

    if not isinstance(buf, (IOBuf, bytes, bytearray, memoryview)):
        raise TypeError("buf must be IOBuf, bytes, bytearray, or memoryview")

    cdef IOBuf iobuf = buf if isinstance(buf, IOBuf) else IOBuf(buf)
    inst = thrift_class.__new__(thrift_class)
    cdef uint32_t length
    try:
        if issubclass(thrift_class, MutableStructOrUnion):
            length = (<MutableStructOrUnion>inst)._fbthrift_deserialize(iobuf, protocol)
        else:
            length = (
                <MutableGeneratedError>inst
            )._fbthrift_deserialize(iobuf, protocol)
    except Exception as e:
        raise Error.__new__(Error, *e.args) from None
    return inst, length


def deserialize(thrift_class, buf, cProtocol protocol=cProtocol.COMPACT):
    """
    Deserializes the contents of `buf` as an instance of `thrift_class`, using the given
    Thrift (de)serialization `protocol`.

    Like `deserialize_with_length()`, but only returns the deserialized object.
    """
    return deserialize_with_length(thrift_class, buf, protocol)[0]

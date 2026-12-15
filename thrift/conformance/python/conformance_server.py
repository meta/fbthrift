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

# pyre-unsafe

import asyncio

from apache.thrift.type_system.record.thrift_types import (  # @manual=//thrift/lib/thrift:record-python-types
    SerializableRecord as WireRecord,
)
from apache.thrift.type_system.type_id.thrift_types import (  # @manual=//thrift/lib/thrift:type_id-python-types
    TypeId as WireTypeId,
)
from apache.thrift.type_system.type_system.thrift_types import (  # @manual=//thrift/lib/thrift:type_system-python-types
    SerializableTypeSystem,
)
from thrift.conformance.conformance.thrift_services import ConformanceServiceInterface
from thrift.conformance.patch_data.thrift_types import PatchOpRequest, PatchOpResponse
from thrift.conformance.path.thrift_types import (
    PathError,
    PathRequest,
    PathResponse,
    PathStep,
)
from thrift.conformance.schema.thrift_types import SchemaRequest, SchemaResponse
from thrift.conformance.serialization.thrift_types import (
    RoundTripRequest,
    RoundTripResponse,
)
from thrift.conformance.test_suite.thrift_types import TestCase
from thrift.facebook.python.conformance.omni_registry import OmniAnyRegistry
from thrift.lib.python.schema._datum import (
    resolved,
    true_type,
    UNSET,
    value_from_record,
)
from thrift.lib.python.schema._record import (
    BoolRecord,
    ByteArrayRecord,
    FieldSetRecord,
    Float32Record,
    Float64Record,
    Int16Record,
    Int32Record,
    Int64Record,
    Int8Record,
    InvalidRecordError,
    ListRecord,
    MapRecord,
    SetRecord,
    TextRecord,
)
from thrift.lib.python.schema._serializable import (
    from_wire_record,
    resolve_type_id,
    to_type_id,
    to_wire_record,
)
from thrift.lib.python.schema._serializable_builder import from_serializable
from thrift.lib.python.schema.dynamic_value import MutableDynamicValue
from thrift.lib.python.schema.path import (
    AnyType,
    FieldAccess,
    InvalidPathAccessError,
    ListElement,
    MapKey,
    MapValue,
    PathBuilder,
    SetElement,
)
from thrift.lib.python.schema.type_system import (
    EnumTypeRef,
    InvalidTypeError,
    ListTypeRef,
    MapTypeRef,
    Primitive,
    PrimitiveTypeRef,
    SetTypeRef,
    StructTypeRef,
    UnionTypeRef,
)
from thrift.python.exceptions import Error as ThriftError
from thrift.python.serializer import deserialize, Protocol, serialize
from thrift.python.server import ThriftServer

_PRIMITIVE_RECORDS = {
    Primitive.BOOL: BoolRecord,
    Primitive.BYTE: Int8Record,
    Primitive.I16: Int16Record,
    Primitive.I32: Int32Record,
    Primitive.I64: Int64Record,
    Primitive.FLOAT: Float32Record,
    Primitive.DOUBLE: Float64Record,
    Primitive.STRING: TextRecord,
    Primitive.BINARY: ByteArrayRecord,
}


def _record(datum, type_ref):
    """The ``SerializableRecord`` of a datum, as C++ ``toSerializableRecord``
    writes it: enums as their i32, unions as a field set of at most one."""
    target = true_type(type_ref)
    match target:
        case PrimitiveTypeRef(primitive=primitive):
            return _PRIMITIVE_RECORDS[primitive](datum)
        case EnumTypeRef():
            return Int32Record(datum)
        case ListTypeRef():
            element = resolved(target.element_type)
            return ListRecord([_record(e, element) for e in datum])
        case SetTypeRef():
            element = resolved(target.element_type)
            return SetRecord([_record(e, element) for e in datum])
        case MapTypeRef():
            key, value = resolved(target.key_type), resolved(target.value_type)
            return MapRecord(
                [(_record(k, key), _record(v, value)) for k, v in datum.items()]
            )
        case StructTypeRef():
            return FieldSetRecord(
                {
                    f.identity.id: _record(v, f.type)
                    for f, v in zip(target.node.fields, datum)
                    if v is not UNSET
                }
            )
        case UnionTypeRef():
            if not datum:
                return FieldSetRecord({})
            field = target.node.field_by_id(datum[0])
            return FieldSetRecord({datum[0]: _record(datum[1], field.type)})
    raise InvalidTypeError(f"no record for values of type {type_ref}")


def _encode_value(value) -> bytes:
    record = _record(value.to_datum(), value.type_ref)
    return serialize(to_wire_record(record), Protocol.COMPACT)


def _decode_record(data: bytes):
    try:
        wire = deserialize(WireRecord, data, Protocol.COMPACT)
    except ThriftError as e:
        raise InvalidRecordError(str(e)) from e
    return from_wire_record(wire)


def _decode_value(data: bytes, type_ref):
    """The root value. A record that doesn't fit the root type is an invalid
    record, as in the C++ runner."""
    record = _decode_record(data)
    try:
        return value_from_record(record, type_ref)
    except InvalidTypeError as e:
        raise InvalidRecordError(str(e)) from e


def _decode_key(data: bytes, type_ref):
    """A step's key. One that doesn't fit the key or element type is a
    selector of the wrong type, which C++ ``PathBuilder`` rejects."""
    record = _decode_record(data)
    try:
        return value_from_record(record, type_ref)
    except InvalidTypeError as e:
        raise InvalidPathAccessError(str(e)) from e


def _selector_type(builder: PathBuilder, kind, access: str):
    current = true_type(builder.current_type)
    if not isinstance(current, kind):
        raise InvalidPathAccessError(f"cannot access {access} on {current}")
    if isinstance(current, SetTypeRef):
        return resolved(current.element_type)
    return resolved(current.key_type)


def _enter(builder: PathBuilder, types, step: PathStep) -> None:
    match step.type:
        case PathStep.Type.fieldName:
            builder.enter_field(step.fieldName)
        case PathStep.Type.fieldId:
            builder.enter_field(step.fieldId)
        case PathStep.Type.listIndex:
            builder.enter_list_element(step.listIndex)
        case PathStep.Type.setElement:
            element = _selector_type(builder, SetTypeRef, "set element")
            builder.enter_set_element(_decode_key(step.setElement, element))
        case PathStep.Type.mapKey:
            key = _selector_type(builder, MapTypeRef, "map key")
            builder.enter_map_key(_decode_key(step.mapKey, key))
        case PathStep.Type.mapValue:
            key = _selector_type(builder, MapTypeRef, "map value")
            builder.enter_map_value(_decode_key(step.mapValue, key))
        case PathStep.Type.anyType:
            type_id = deserialize(WireTypeId, step.anyType, Protocol.COMPACT)
            builder.enter_any_type(resolve_type_id(type_id, types))
        case _:
            raise ValueError("empty PathStep")


def _step(component) -> PathStep:
    match component:
        case FieldAccess():
            return PathStep(fieldId=component.field_id)
        case ListElement():
            return PathStep(listIndex=component.index)
        case SetElement():
            return PathStep(setElement=_encode_value(component.value))
        case MapKey():
            return PathStep(mapKey=_encode_value(component.key))
        case MapValue():
            return PathStep(mapValue=_encode_value(component.key))
        case AnyType():
            return PathStep(
                anyType=serialize(to_type_id(component.type), Protocol.COMPACT)
            )
    raise ValueError(f"unknown path component {component!r}")


def run_path_request(request: PathRequest) -> PathResponse:
    types = from_serializable(
        deserialize(SerializableTypeSystem, request.typeSystem, Protocol.COMPACT)
    )
    root = resolve_type_id(
        deserialize(WireTypeId, request.rootType, Protocol.COMPACT), types
    )
    try:
        if request.parse is not None:
            builder = PathBuilder.from_string(types, root, request.parse)
            return PathResponse(
                path=builder.to_string(),
                steps=[_step(c) for c in builder.path().components],
            )
        builder = PathBuilder(root)
        for step in request.steps:
            _enter(builder, types, step)
        selected = None
        if request.value is not None:
            value = MutableDynamicValue(root, _decode_value(request.value, root))
            found = builder.path().traverse(value.read_only())
            if found is not None:
                selected = _encode_value(found)
        return PathResponse(path=builder.to_string(), selected=selected)
    except InvalidPathAccessError:
        return PathResponse(error=PathError.INVALID_PATH_ACCESS)
    except InvalidTypeError:
        return PathResponse(error=PathError.INVALID_TYPE)
    except InvalidRecordError:
        return PathResponse(error=PathError.INVALID_RECORD)


class Handler(ConformanceServiceInterface):
    async def roundTrip(self, request: RoundTripRequest) -> RoundTripResponse:
        registry = OmniAnyRegistry()
        obj = registry.load(request.value)
        protocol = request.targetProtocol
        if protocol is None:
            protocol = request.value.protocol
        # pyre-fixme[6]: For 2nd argument expected `Optional[StandardProtocol]` but
        #  got `Union[None, StandardProtocol, ProtocolStruct]`.
        return RoundTripResponse(value=registry.store(obj, protocol))

    async def patch(self, request: PatchOpRequest) -> PatchOpResponse:
        raise NotImplementedError

    async def path(self, request: PathRequest) -> PathResponse:
        return run_path_request(request)

    async def schema(self, request: SchemaRequest) -> SchemaResponse:
        raise NotImplementedError

    async def sendTestCase(self, testCase: TestCase):
        pass


async def main():
    # Ensure OmniAnyRegistry is initialized before we start ThriftServer
    OmniAnyRegistry()

    server = ThriftServer(Handler())
    serve_task = asyncio.create_task(server.serve())
    addr = await server.get_address()
    print(addr.port, flush=True)
    try:
        await serve_task
    finally:
        server.stop()


def invoke_main() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    invoke_main()  # pragma: no cover

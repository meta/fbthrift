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

from thrift.python.mutable_typeinfos cimport MutableStructTypeInfo

cdef extern from "<Python.h>":
    int Py_EnterRecursiveCall(const char* where) except *
    void Py_LeaveRecursiveCall()


cdef inline bint _is_adapted_field(FieldInfo field):
    return field.adapter_info is not None or isinstance(field.type_info, AdaptedTypeInfo)


cdef enum class _WriteKind:
    STRUCT
    UNION
    LIST
    MAP


cdef class _WritePlan:
    cdef _WriteKind kind
    cdef object info
    cdef object children
    cdef tuple field_ids


cdef _WritePlan _new_write_plan(_WriteKind kind, info, tuple field_ids):
    cdef _WritePlan plan = _WritePlan()
    plan.kind = kind
    plan.info = info
    plan.field_ids = field_ids
    return plan


cdef object _write_node(type_info):
    while isinstance(type_info, AdaptedTypeInfo):
        type_info = (<AdaptedTypeInfo>type_info)._orig_type_info
    if isinstance(type_info, MutableStructTypeInfo):
        info = (<MutableStructTypeInfo>type_info)._mutable_struct_class._fbthrift_mutable_struct_info
        if isinstance(info, MutableStructInfo):
            return (<MutableStructInfo>info).write_plan
        return (<MutableUnionInfo>info).write_plan

    cdef _WriteKind kind
    cdef _WritePlan plan
    if isinstance(type_info, MutableListTypeInfo):
        kind = _WriteKind.LIST
        child = _write_node((<MutableListTypeInfo>type_info).val_info)
    elif isinstance(type_info, MutableMapTypeInfo):
        kind = _WriteKind.MAP
        child = _write_node((<MutableMapTypeInfo>type_info).val_info)
    else:
        return None

    if child is None:
        return None
    plan = _new_write_plan(kind, None, None)
    plan.children = child
    return plan


cdef void _link_write_plan(_WritePlan plan, tuple fields) except *:
    cdef MutableStructInfo struct_info
    cdef MutableUnionInfo union_info
    cdef FieldInfo field
    indexed_fields = {f.id: (i, f) for i, f in enumerate(fields)}
    children = []
    adapted = []
    for field_id in plan.field_ids:
        index, field = indexed_fields[field_id]
        if plan.kind == _WriteKind.UNION:
            index = field_id
        if _is_adapted_field(field):
            adapted.append(index)
        child = _write_node(field.type_info)
        if child is not None:
            children.append((index, child))
    if plan.kind == _WriteKind.STRUCT:
        struct_info = plan.info
        for index in adapted:
            struct_info.adapted_field_indices.push_back(index)
        plan.children = tuple(children)
    else:
        union_info = plan.info
        union_info.adapted_field_indices = tuple(adapted)
        plan.children = dict(children)


cdef list _refresh_struct_fields(list data, MutableStructInfo info):
    if info.adapted_field_indices.empty() or len(data) == len(info.fields):
        return data

    # The only extra slot in a mutable struct list is its struct or exception owner.
    owner = data[-1]
    # A struct reset can leave an older backing list in a parent or container.
    if isinstance(owner, MutableStruct):
        if (<MutableStruct>owner)._fbthrift_data is not data:
            return data
    elif (<MutableGeneratedError>owner)._fbthrift_data is not data:
        return data

    cdef list cache = owner._fbthrift_field_cache
    cdef list snapshot = data
    cdef TypeInfoBase type_info
    cdef Py_ssize_t index
    for index in info.adapted_field_indices:
        value = cache[index]
        if value is None or data[index] is None:
            continue

        type_info = info.type_infos[index]
        internal = type_info.to_internal_data(
            _adapt_mutable_field(owner, info.fields[index], type_info, value)
        )
        if internal is not data[index]:
            if snapshot is data:
                snapshot = data[:]
            snapshot[index] = internal
    return snapshot


cdef list _refresh_union_field(list data, MutableUnionInfo info, int field_id):
    if len(data) != 3:
        return data

    cdef MutableUnion owner = data[2]
    if info.id_to_adapter_info[field_id] is not None:
        value = owner._fbthrift_adapted_value
    else:
        value = owner._fbthrift_current_value
    if value is None:
        return data

    internal = owner._fbthrift_convert_field_python_value_to_internal_data(
        field_id, value
    )
    if internal is data[1]:
        return data
    return [field_id, internal]


cdef inline object _snapshot_for_write(object data, _WritePlan plan, set active):
    if data is None:
        return data
    if plan.kind == _WriteKind.STRUCT and not plan.children:
        return _refresh_struct_fields(data, <MutableStructInfo>plan.info)

    data_id = id(data)
    if data_id in active:
        raise RecursionError("Cannot serialize cyclic mutable Thrift data")

    Py_EnterRecursiveCall(" while preparing adapted Thrift fields for serialization")
    try:
        active.add(data_id)
        return _snapshot_children(data, plan, active)
    finally:
        active.discard(data_id)
        Py_LeaveRecursiveCall()


cdef object _snapshot_children(object data, _WritePlan plan, set active):
    cdef list source
    cdef list snapshot
    cdef int field_id
    cdef Py_ssize_t index
    cdef dict map_snapshot
    cdef _WritePlan element_plan
    cdef MutableStructInfo element_info
    children = plan.children
    if plan.kind == _WriteKind.STRUCT:
        snapshot = _refresh_struct_fields(data, <MutableStructInfo>plan.info)
        for index, child in children:
            value = snapshot[index]
            updated = _snapshot_for_write(value, child, active)
            if updated is not value:
                if snapshot is data:
                    snapshot = data[:]
                snapshot[index] = updated
        return snapshot

    if plan.kind == _WriteKind.UNION:
        field_id = data[0]
        if not field_id:
            return data
        snapshot = data
        if field_id in (<MutableUnionInfo>plan.info).adapted_field_indices:
            snapshot = _refresh_union_field(data, <MutableUnionInfo>plan.info, field_id)
        child = children.get(field_id)
        if child is not None:
            value = snapshot[1]
            updated = _snapshot_for_write(value, child, active)
            if updated is not value:
                if snapshot is data:
                    snapshot = data[:]
                snapshot[1] = updated
        return snapshot

    if plan.kind == _WriteKind.LIST:
        source = data
        snapshot = source
        element_plan = children
        if element_plan.kind == _WriteKind.STRUCT and not element_plan.children:
            element_info = element_plan.info
            for index, value in enumerate(source):
                updated = _refresh_struct_fields(value, element_info)
                if updated is not value:
                    if snapshot is source:
                        snapshot = source[:]
                    snapshot[index] = updated
        else:
            for index, value in enumerate(source):
                updated = _snapshot_for_write(value, element_plan, active)
                if updated is not value:
                    if snapshot is source:
                        snapshot = source[:]
                    snapshot[index] = updated
        return snapshot

    map_snapshot = data
    for key, value in (<dict>data).items():
        updated = _snapshot_for_write(value, children, active)
        if updated is not value:
            if map_snapshot is data:
                map_snapshot = data.copy()
            map_snapshot[key] = updated
    return map_snapshot


cdef list _snapshot_structured_data(list data, object plan):
    return _snapshot_for_write(data, <_WritePlan>plan, set())

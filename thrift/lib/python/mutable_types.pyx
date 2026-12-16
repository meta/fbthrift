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

from libcpp.memory cimport make_unique
from libcpp.utility cimport move as std_move
from folly.iobuf cimport from_unique_ptr

from cpython.object cimport PyCallable_Check, Py_TYPE, PyTypeObject
from cpython.ref cimport Py_INCREF, Py_DECREF
from cpython.tuple cimport PyTuple_New, PyTuple_SET_ITEM
from cpython.unicode cimport PyUnicode_AsUTF8String

import enum
import copy

from thrift.python.mutable_containers cimport (
    MutableList,
    MutableSet,
    MutableMap,
)
from thrift.python.mutable_exceptions cimport MutableGeneratedError
from thrift.python.mutable_serializer cimport c_mutable_serialize, c_mutable_deserialize
import thrift.python.mutable_serializer as mutable_serializer
from thrift.python.mutable_typeinfos cimport (
    MutableListTypeInfo,
    MutableSetTypeInfo,
    MutableMapTypeInfo,
)
from thrift.python.types cimport (
    AdaptedTypeInfo,
    cInternalDataLayout,
    FieldInfo,
    StringTypeInfo,
    TypeInfoBase,
    getCTypeInfo,
    _fbthrift_compare_struct_less,
    _validate_union_init_kwargs,
)

from cython.operator cimport dereference as deref
from cython cimport (
    final as _cython__final,
    fused_type as _cython__fused_type,
)

include "thrift/python/mutable_write_plan.pyx"


cdef extern from "<Python.h>":
    cdef const char * PyUnicode_AsUTF8(object unicode)

@_cython__final
cdef class _ThriftListWrapper:
    def __cinit__(self, list_data):
        self._list_data = list_data

def to_thrift_list(list_data):
    return _ThriftListWrapper(list_data)


@_cython__final
cdef class _ThriftSetWrapper:
    def __cinit__(self, set_data):
        self._set_data = set_data

def to_thrift_set(set_data):
    return _ThriftSetWrapper(set_data)


@_cython__final
cdef class _ThriftMapWrapper:
    def __cinit__(self, map_data):
        self._map_data = map_data

def to_thrift_map(map_data):
    return _ThriftMapWrapper(map_data)


@_cython__final
cdef class _ThriftContainerWrapper:
    def __cinit__(self, container_data):
        self._container_data = container_data


def fill_specs(*structured_thrift_classes):
    """
    Completes the initialization of the given Thrift-generated Struct (and
    Union) classes.

    This is called at the end of the modules that define the corresponding
    generated types (i.e., the `thrift_types.py` files), after the given classes
    have been created but not yet fully initialized. It provides support for
    dependent classes being defined in arbitrary order.

    If struct A has a field of type struct B, but the generated class A is
    defined before B, we are not able to populate the specs for A as part of the
    class creation, hence this call.

    Args:
        *structured_thrift_classes: Sequence of class objects, each one of which
            corresponds to a `MutableStruct` (i.e., created by/instance of
            `MutableStructMeta`) or a `MutableUnion` (i.e., created by/instance
            of `MutableUnionMeta`).
    """

    for cls in structured_thrift_classes:
        cls._fbthrift_fill_spec()

    for cls in structured_thrift_classes:
        if not isinstance(cls, MutableUnionMeta):
            cls._fbthrift_store_field_values()


cdef _resetFieldToStandardDefault(structOrError, field_index):
    if isinstance(structOrError, MutableStruct):
        (<MutableStruct>structOrError)._fbthrift_reset_field_to_standard_default(field_index)
    else:
        (<MutableGeneratedError>structOrError)._fbthrift_reset_field_to_standard_default(field_index)


def _repr_value_helper(value):
    if isinstance(value, MutableList):
        return f"to_thrift_list({repr(value)})"
    elif isinstance(value, MutableSet):
        return f"to_thrift_set({repr(value)})"
    elif isinstance(value, MutableMap):
        return f"to_thrift_map({repr(value)})"
    else:
        return f"{repr(value)}"


@_cython__final
cdef class _MutablePrimitiveField:
    """
    The `_MutablePrimitiveField` class is a descriptor class that is used to
    manage the access to a specific field in a mutable Thrift struct object.
    It uses the descriptor protocol.

    It can *only* be used for primitive types, i.e., types where the internal
    data type is exactly the Python value type.
    """
    # `_field_index` is the insertion order of the field in `MutableStructInfo`,
    # not the Thrift field id
    cdef int16_t _field_index
    cdef bint _is_optional
    __slots__ = ('_field_index', '_is_optional')

    def __init__(self, field_id, is_optional):
        self._field_index = field_id
        self._is_optional = <bint>is_optional

    def __get__(self, obj, objtype):
        if obj is None:
            return None

        if isinstance(obj, MutableStruct):
            return (<MutableStruct>obj)._fbthrift_data[self._field_index]
        else:
            return (<MutableGeneratedError>obj)._fbthrift_data[self._field_index]

    def __set__(self, obj, value):
        if obj is None:
            return

        if value is None and self._is_optional:
            # reseting optional field to default is setting it to `None`
            _resetFieldToStandardDefault(obj, self._field_index)
            return

        if isinstance(obj, MutableStruct):
            (<MutableStruct>obj)._fbthrift_set_field_value(self._field_index, value)
        else:
            (<MutableGeneratedError>obj)._fbthrift_set_field_value(self._field_index, value)

    def __delete__(self, obj):
        raise AttributeError(f"Cannot delete attributes of mutable thrift-python struct")


@_cython__final
cdef class _MutableStructCachedField:
    cdef int16_t _field_index
    cdef bint _is_optional

    def __init__(self, field_id, is_optional):
        self._field_index = field_id
        self._is_optional = <bint>is_optional

    def __get__(self, obj, objtype):
        if obj is None:
            return None

        if isinstance(obj, MutableStruct):
            return (<MutableStruct>obj)._fbthrift_get_cached_field_value(self._field_index)
        else:
            return (<MutableGeneratedError>obj)._fbthrift_get_cached_field_value(self._field_index)

    def __set__(self, obj, value):
        if obj is None:
            return

        if value is None and self._is_optional:
            # reseting optional field to default is setting it to `None`
            _resetFieldToStandardDefault(obj, self._field_index)
            obj._fbthrift_field_cache[self._field_index] = None
            return

        if isinstance(obj, MutableStruct):
            (<MutableStruct>obj)._fbthrift_set_field_value(self._field_index, value)
        else:
            (<MutableGeneratedError>obj)._fbthrift_set_field_value(self._field_index, value)

        obj._fbthrift_field_cache[self._field_index] = None

    def __delete__(self, obj):
        raise AttributeError(f"Cannot delete attributes of mutable thrift-python struct")


cdef void set_mutable_struct_field(list struct_list, int16_t index, value) except *:
    """
    Updates the given `struct_list` to have the given `value` for the field at
    the given `index`.

     Args:
        struct_list: see `createImmutableStructListWithDefaultValues()`
        index: field index, as defined by its insertion order in the parent
            `StructInfo` (this is not the field id).
        value: new value for this field, in "internal data" represntation (as
            opposed to "Python value" representation - see `*TypeInfo` classes).
    """
    struct_list[index] = value


cdef inline object _adapt_mutable_field(
    owner, FieldInfo field, TypeInfoBase type_info, value
):
    if field.adapter_info is not None:
        adapter, annotation = field.adapter_info
        value = adapter.to_thrift_field(
            value, field.id, owner, transitive_annotation=annotation()
        )
        if type_info.is_container():
            # The container type checker expects a Thrift container wrapper.
            value = _ThriftContainerWrapper(value)

    return value


cdef class MutableStructOrUnion:
    def fbthrift_reset(self):
        """
        Resets this Thrift struct or union instance to its (standard) default values.
        """
        raise NotImplementedError("Not implemented on base MutableStructOrUnion class")

    cdef IOBuf _fbthrift_serialize(self, Protocol proto):
        raise NotImplementedError("Not implemented on base MutableStructOrUnion class")

    cdef uint32_t _fbthrift_deserialize(self, IOBuf buf, Protocol proto) except? 0:
        raise NotImplementedError("Not implemented on base MutableStructOrUnion class")

    cdef _fbthrift_get_field_value(self, int16_t index):
        raise NotImplementedError("Not implemented on base MutableStructOrUnion class")


def _unpickle_struct(klass, bytes data):
    cdef IOBuf iobuf = IOBuf(data)
    inst = klass.__new__(klass)
    (<MutableStruct>inst)._fbthrift_deserialize(iobuf, Protocol.COMPACT)
    return inst


cdef class MutableStruct(MutableStructOrUnion):
    """
    Base class for all generated (mutable) classes corresponding to Thrift
    struct in thrift-python.

    Instance variables:
        _fbthrift_data: "mutable struct list" that holds the values for all fields,
            in field order. See `createMutableStructListWithDefaultValues()`.
            A `MutableStruct` instance might be appended to `_fbthrift_data` as the
            last element. This instance is not considered by the serialization or the
            deserialization logic; it is used to ensure field-cache consistency in the
            mutable thrift-python runtime, as `_fbthrift_field_cache` is part of the
            `MutableStruct` instance rather than `_fbthrift_data`.

        _fbthrift_field_cache: This is a list that stores instances of a field's
            Python value. It is especially useful when creating a Python value is
            relatively expensive, such as when calling the `TypeInfo.to_python_value()`
            method. For example, in the case of adapted types, we store the Python
            value in this list to avoid repeated calls to the adapter class.
            This list also stores instances when we want to return the same instance
            multiple times. For instance, if a struct field is a Thrift `list`, we store
            the `MutableList` instance in this list. This allows us to return the same
            `MutableList` instance for all attribute accesses.
    """

    def __cinit__(self, **kwargs):
        """
        Args:
            **kwargs: names and values of the Thrift fields to set for this
                 instance. All names must match declared fields of this Thrift
                 Struct (or a `TypeError` will be raised). Values are in
                 "Python value" representation, as opposed to "internal data"
                 representation (see `*TypeInfo` classes).
        """
        self._fbthrift_reset_struct_field_state(kwargs)

    def __init__(self, **kwargs):
        pass

    def fbthrift_reset(self):
        """
        Resets this Struct instance to its (standard) default values.

        After a call to this method, this instance is equal to a newly initialized
        instance of this Struct type (with no initialization argument).
        """
        self._fbthrift_reset_struct_field_state(kwargs={})

    cdef _fbthrift_reset_struct_field_state(self, kwargs) except *:
        """
        Resets all state in this Struct instance related to its fields (including
        any cached values).

        Args:
            kwargs (dict | None): see `__cinit__()`.
        """
        self._initStructListWithValues(kwargs)
        cdef MutableStructInfo mutable_struct_info = type(self)._fbthrift_mutable_struct_info
        self._fbthrift_field_cache = [None] * len(mutable_struct_info.fields)
        # Append `MutableStruct` instance, see `_fbthrift_has_struct_instance()`
        self._fbthrift_data.append(self)


    def __call__(self, **kwargs):
        self_copy = copy.deepcopy(self)

        for field_name, value in kwargs.items():
            if value is None:
                self_copy._fbthrift_internal_resetFieldToStandardDefault(field_name)
            else:
                setattr(self_copy, field_name, value)

        return self_copy

    def __deepcopy__(self, memo):
        # Use serialization-deserialization to create a truly fresh copy.
        # Using deepcopy with memo has implications for containers of structs
        # where references to the same struct in container in original
        # cause the same linking to be present in copied container.
        # For example, if we have lst = [s, s], then deepcopy(lst) with memo
        # yields [s1, s1]. But deepcopy semantic implies each object should
        # be a fresh copy, so we instead product deepycopy(lst) -> [s1, s2]
        cdef bytes buf = mutable_serializer.serialize(self, Protocol.BINARY)
        return mutable_serializer.deserialize(type(self), buf, Protocol.BINARY)

    def __replace__(self, **kwargs):
        return self(**kwargs)

    def fbthrift_shallow_copy_I_KNOW_WHAT_IM_DOING(self, other):
        """
        Shallow-copies the content of `other` into the current struct.

        WARNING: this is a SHALLOW copy. It assigns `other`'s internal data
        slice directly, so `self` and `other` share references to nested structs
        and containers. Mutating a nested struct/container through one is visible
        through the other. This is fast but aliasing; prefer `copy.deepcopy` for
        an independent copy. The explicit name is intentional: callers must
        acknowledge the aliasing semantics.
        """
        if type(self) is not type(other):
            raise TypeError(f"Cannot copy from {type(other)} to {type(self)}")

        self.fbthrift_reset()
        # Last element is the `MutableStruct` instance, do not copy
        self._fbthrift_data[:-1] = (<MutableStruct>other)._fbthrift_data[:-1]

    cdef _initStructListWithValues(self, kwargs) except *:
        """
        Initializes the underlying "struct data container".

        Assigns `self._fbthrift_data` to a "struct container" with `numFields`
        fields (initialized to the values of the corresponding fields - either the
        default ones or the ones provided by `kwargs`). Most notably, it does NOT
        hold a reference to this struct instance at the end
        (see `_fbthrift_has_struct_instance()`).

        Args:
            kwargs (dict | None): see `__cinit__()`.
        """
        cdef MutableStructInfo mutable_struct_info = type(self)._fbthrift_mutable_struct_info
        # If no keyword arguments are provided, initialize the Struct with
        # default values.
        if not kwargs:
            self._fbthrift_data = createMutableStructListWithDefaultValues(
                mutable_struct_info.cpp_obj.get().getStructInfo()
            )
            return

        # Instantiate a list with 'None' values, then assign the provided
        # keyword arguments to the respective fields.
        self._fbthrift_data = createStructListWithNones(
            mutable_struct_info.cpp_obj.get().getStructInfo()
        )
        for name, value in kwargs.items():
            field_index = mutable_struct_info.name_to_index.get(name)
            if field_index is None:
                field_index = _get_index_if_mangled(mutable_struct_info, self, name)
                if field_index is None:
                    raise TypeError(
                        f"{type(self)} initialization error: unknown keyword argument "
                        f"'{name}'."
                    )

            if value is None:
                continue

            self._fbthrift_set_field_value(field_index, value)

        # If any fields remain unset, initialize them with their respective
        # default values.
        populateMutableStructListUnsetFieldsWithDefaultValues(
                self._fbthrift_data,
                mutable_struct_info.cpp_obj.get().getStructInfo()
        )

    cdef _fbthrift_set_field_value(self, int16_t index, object value):
        cdef MutableStructInfo mutable_struct_info = self._fbthrift_mutable_struct_info
        cdef FieldInfo field_info = mutable_struct_info.fields[index]
        cdef TypeInfoBase field_type_info = mutable_struct_info.type_infos[index]

        try:
            value = _adapt_mutable_field(self, field_info, field_type_info, value)
            set_mutable_struct_field(
                self._fbthrift_data,
                index,
                field_type_info.to_internal_data(value),
            )
        except Exception as exc:
            raise type(exc)(
                f"{type(self)}: error setting Thrift struct field "
                f"'{field_info.py_name}': {exc}"
            ) from exc


    cdef _fbthrift_get_field_value(self, int16_t index):
        cdef MutableStructInfo mutable_struct_info = self._fbthrift_mutable_struct_info
        cdef TypeInfoBase field_type_info = mutable_struct_info.type_infos[index]
        cdef FieldInfo field_info = mutable_struct_info.fields[index]

        data = self._fbthrift_data[index]
        if field_info.adapter_info is not None:
            py_value = field_type_info.to_python_value(data)
            adapter_class, transitive_annotation = field_info.adapter_info
            return adapter_class.from_thrift_field(
                py_value,
                field_info.id,
                self,
                transitive_annotation=transitive_annotation(),
            )

        return field_type_info.to_python_value(data) if data is not None else None

    cdef _fbthrift_get_cached_field_value(MutableStruct self, int16_t index):
        cached = self._fbthrift_field_cache[index]
        if cached is not None:
            return cached

        value = self._fbthrift_get_field_value(index)
        self._fbthrift_field_cache[index] = value
        return value

    def __eq__(MutableStruct self, other):
        if other is self:
            return True

        if type(other) != type(self):
            return False

        for name, value in self:
            if value != getattr(other, name):
                return False

        return True

    def __lt__(self, other):
        return _fbthrift_compare_struct_less(self, other, False)

    def __le__(self, other):
        return _fbthrift_compare_struct_less(self, other, True)

    def __iter__(self):
        cdef MutableStructInfo info = self._fbthrift_mutable_struct_info
        for name in info.name_to_index:
            yield name, getattr(self, name)

    def __dir__(self):
        return dir(type(self))

    def __repr__(self):
        fields = ", ".join(f"{name}={_repr_value_helper(value)}" for name, value in self)
        return f"{type(self).__name__}({fields})"

    def __reduce__(self):
        return (_unpickle_struct, (type(self), b''.join(self._fbthrift_serialize(Protocol.COMPACT))))

    cdef _fbthrift_reset_field_to_standard_default(self, int16_t index):
        cdef MutableStructInfo mutable_struct_info = self._fbthrift_mutable_struct_info
        resetFieldToStandardDefault(
            self._fbthrift_data,
            mutable_struct_info.cpp_obj.get().getStructInfo(),
            index,
        )

    cdef IOBuf _fbthrift_serialize(self, Protocol proto):
        cdef MutableStructInfo info = self._fbthrift_mutable_struct_info
        data = mutable_data_for_write(info.write_plan, self._fbthrift_data)
        return from_unique_ptr(
            std_move(c_mutable_serialize(deref(info.cpp_obj), data, proto))
        )

    cdef uint32_t _fbthrift_deserialize(self, IOBuf buf, Protocol proto) except? 0:
        cdef MutableStructInfo info = self._fbthrift_mutable_struct_info
        cdef uint32_t length = c_mutable_deserialize(
            deref(info.cpp_obj), buf._this, self._fbthrift_data, proto
        )
        return length

    def _fbthrift_internal_resetFieldToStandardDefault(self, field_name: str):
        """
        This method is the mechanism to reset the field to its standard default
        value. For optional fields, this method sets the field to `None`.
        """
        cdef MutableStructInfo mutable_struct_info = self._fbthrift_mutable_struct_info
        field_index = mutable_struct_info.name_to_index.get(field_name)
        if field_index is None:
            raise TypeError(f"got an unexpected field_name: '{field_name}'")
        self._fbthrift_reset_field_to_standard_default(field_index)
        self._fbthrift_field_cache[field_index] = None

    @classmethod
    def _fbthrift_from_internal_data(cls, data):
        if cls._fbthrift_has_struct_instance(data):
            # An instance of `MutableStruct` has already created for given
            # `._fbthrift_data`, just return the previous instance.
            return data[-1]

        cdef MutableStruct inst = cls.__new__(cls)
        inst._fbthrift_data = data
        # Append `MutableStruct` instance, see `_fbthrift_has_struct_instance()`
        inst._fbthrift_data.append(inst)
        return inst

    @classmethod
    def _fbthrift_has_struct_instance(cls, list fbthrift_data):
        """
        `MutableStruct._fbthrift_data` is populated by multiple sources, such as
        `MutableStruct.__cinit__()` or `MutableStruct._fbthrift_deserialize()`.
        It stores the data for each field, in field order. If a `MutableStruct`
        instance is created for a specific `_fbthrift_data`, that instance is
        appended as the last element. The
        instance is not considered by the serialization/deserialization logic;
        it is used to ensure field-cache consistency in the mutable thrift-python
        runtime.

        For example, consider the following structs:

        struct Struct_A {
          1: i32 i32_field;
        }

        struct Struct_B {
          1: list<Struct_A> list_of_struct_A;
        }

        =======================================================================

        s1 = Struct_B(list_of_struct_A=to_thrift_list([Struct_A()]))

        # In the code above, there is one `__cinit__()` call for `Struct_A` and
        # one for `Struct_B`. Since `__cinit__()` populates `_fbthrift_data` with
        # `MutableStruct` instance, both `_fbthrift_data` lists have their
        # `MutableStruct` instances populated.

        # However, if we send `s1` over the wire and receive the `Struct_B`
        # instance after deserialization:

        serialized_data = serialize(s1, COMPACT)
        s2 = deserialize(Struct_B, serialized_data)

        # At this point, the instance is populated for `s2._fbthrift_data`.
        # However, the struct in the `s2.list_of_struct_A[0]` has no instance
        # populated because we never access that struct in the Python runtime
        # after deserialization.

        # After accessing `s2.list_of_struct_A[0]` in the below, the instance
        # is populated.

        s2.list_of_struct_A[0]

        =======================================================================

        This function returns `True` if the given `_fbthrift_data` contains a
        `MutableStruct` instance.
        """
        return len(fbthrift_data) and isinstance(fbthrift_data[-1], cls)

# attributes that start with __ are mangled to _{{struct:name}}__{{field:py_name}}
cdef inline _get_index_if_mangled(MutableStructInfo struct_info, instance, str name) noexcept:
    if not name.startswith("__"):
        return None
    cdef str mangle = f"_{instance.__class__.__name__}{name}"
    return struct_info.name_to_index.get(mangle)


@_cython__final
cdef class MutableStructInfo:
    """
    Stores information for a specific Thrift Struct class.

    Instance Variables:
        fields: tuple[FieldInfo, ...] (from `_fbthrift_SPEC`).

        cpp_obj: cDynamicStructInfo for this struct.

        type_infos: Tuple whose size matches the number of fields in the Thrift
            struct. Initialized by calling `fill()`.

        name_to_index: Dict[str (field name), int (index in `fields`).].
            Initialized by calling `fill()`.
    """

    def __cinit__(self, name: str, fields: tuple[FieldInfo, ...], tuple write_fields=None):
        """
        Stores information for a Thrift Struct class with the given name.

        Args:
            name (str): Name of the Thrift Struct (as specified in IDL)
            fields (Set[Tuple]): Field spec tuples. See class docstring above.
        """
        self.fields = fields
        cdef int16_t num_fields = len(fields)
        self.cpp_obj = make_unique[cDynamicStructInfo](
            PyUnicode_AsUTF8(name),
            num_fields,
            True, # isMutable
            cInternalDataLayout.kStructFastComparable,
        )
        self.type_infos = PyTuple_New(num_fields)
        self.name_to_index = {}
        if write_fields is not None:
            self.write_plan = _new_write_plan(_WriteKind.STRUCT, self, write_fields)

    cdef void fill(self) except *:
        """
        Completes the initialization of this instance by populating all
        information relative to this Struct's fields.

        Must be called exactly once, after `__cinit__()` but before any other
        method.

        Upon successful return, the following attributes are fully initialized:
          - `self.type_infos`
          - `self.name_to_index`
          - field infos in the `self.cpp_obj` (see
            `DynamicStructInfo::addFieldInfo()`)
        """

        cdef cDynamicStructInfo* dynamic_struct_info = self.cpp_obj.get()
        type_infos = self.type_infos
        for idx, field_info in enumerate(self.fields):
            # field_type_info can be a lambda function so types with dependencies
            # won't need to be defined in order, see class docstring above.
            field_type_info = field_info.type_info
            if PyCallable_Check(field_type_info):
                field_type_info = field_type_info()

            # The rest of the code assumes that all the `TypeInfo` classes extend
            # from `TypeInfoBase`. Instances are typecast to `TypeInfoBase` before
            # the `to_internal_data()` and `to_python_value()` methods are called.
            if not isinstance(field_type_info, TypeInfoBase):
                raise TypeError(f"{type(field_type_info).__name__} is not subclass of TypeInfoBase.")

            Py_INCREF(field_type_info)
            PyTuple_SET_ITEM(type_infos, idx, field_type_info)
            field_info.type_info = field_type_info
            self.name_to_index[field_info.py_name] = idx
            dynamic_struct_info.addMutableFieldInfo(
                field_info.id,
                field_info.qualifier,
                PyUnicode_AsUTF8(field_info.name),
                getCTypeInfo(field_type_info),
            )

        if self.write_plan is not None:
            _link_write_plan(self.write_plan, self.fields)

    cdef void _initialize_default_values(self) except *:
        """
        Initializes the default values of fields in this Struct.

        Upon successful return, the field value(s) in `self.cpp_obj` are
        iniitalized (see `DynamicStructInfo::addFieldValue()`).
        """
        cdef cDynamicStructInfo* dynamic_struct_info = self.cpp_obj.get()
        for idx, field in enumerate(self.fields):
            default_value = field.default_value
            if default_value is None:
                continue
            if callable(default_value):
                default_value = default_value()

            type_info = self.type_infos[idx]
            if isinstance(type_info, AdaptedTypeInfo):
                type_info = (<AdaptedTypeInfo>type_info)._orig_type_info

            if field.idl_type == ThriftIdlType.List:
                default_value = to_thrift_list(default_value)

            default_value = (<TypeInfoBase>type_info).to_internal_data(default_value)
            dynamic_struct_info.addFieldValue(idx, default_value)

cdef inline _is_primitive_field(FieldInfo field_info) noexcept:
    return field_info.is_primitive and field_info.adapter_info is None \
        and not isinstance(field_info.type_info, AdaptedTypeInfo)

cdef object _mutable_struct_meta_new(cls, cls_name, tuple bases, dict dct):
    """
    See the `MutableStructMeta.__new__()` method for documentation.
    """
    # Set[Tuple (field spec)]. See `MutableStructInfo` class docstring for the
    # contents of the field spec tuples.
    cdef tuple fields = dct.pop('_fbthrift_SPEC')
    dct["_fbthrift_mutable_struct_info"] = MutableStructInfo(
        cls_name, fields, dct.pop("_fbthrift_write_plan", None)
    )

    # Field values live in `_fbthrift_data`, so field-name __slots__ would be
    # dead storage. Only `_fbthrift_field_cache` is a real slot.
    cdef list slots = ['_fbthrift_field_cache']
    cdef Py_ssize_t field_index
    cdef FieldInfo field_info
    # Descriptors don't reference the class, so install them in `dct`
    # pre-creation to avoid a `type.__setattr__` per field.
    for field_index, field_info in enumerate(fields):
        # if field has an adapter or is not primitive type, consider
        # as "non-primitive"
        if _is_primitive_field(field_info):
            descriptor_kls = _MutablePrimitiveField
        else:
            descriptor_kls = _MutableStructCachedField
        is_optional = <int>field_info.qualifier == <int>FieldQualifier.Optional
        dct[field_info.py_name] = descriptor_kls(field_index, is_optional)

    dct["__slots__"] = slots
    if "_fbthrift_abstract_base_class" in dct:
        bases += (dct.pop("_fbthrift_abstract_base_class"),)
    klass = type.__new__(cls, cls_name, bases, dct)

    return klass


class MutableStructMeta(type):
    """Metaclass for all generated (mutable) thrift-python Struct types."""

    def __new__(cls, cls_name, bases, dct):
        """
        Returns a new Thrift Struct class with the given name and members.

        Args:
            cls_name (str): Name of the Thrift Struct, as specified in the
                Thrift IDL.
            bases: Unused, expected to always be empty. If not, this method
                will raise a `TypeError`.
            dct (Dict): Class members, including the SPEC for this class under
                the key '_fbthrift_SPEC'.

        Returns:
            A new class, with the given `cls_name`, corresponding to a Thrift
            Struct. The returned class inherits from `MutableStruct` and
            provides properties for all primitive and non-primitive fields
            (including any adapted fields) specified in the SPEC.

            The returned class will also have the following additional class
            attribute, meant for internal (Thrift) processing:

                _fbthrift_mutable_struct_info: MutableStructInfo
        """
        if bases:
            raise TypeError("Inheriting from thrift-python data types is forbidden: "
                           f"'{cls_name}' cannot inherit from '{bases[0].__name__}'")

        return _mutable_struct_meta_new(cls, cls_name, (MutableStruct,), dct)

    def _fbthrift_fill_spec(cls):
        """
        Completes the initialization of all specs for this Struct class.

        This should be called once, after all generated classes (including
        unions and structs) for a given module have been created.
        """
        (<MutableStructInfo>cls._fbthrift_mutable_struct_info).fill()

    def _fbthrift_store_field_values(cls):
        """
        Initializes the default values of fields (if any) for this Struct.

        This should be called once, after `_fbthrift_fill_spec()` has been
        called for all generated classes (including unions and structs) in
        a module.
        """
        (<MutableStructInfo>cls._fbthrift_mutable_struct_info)._initialize_default_values()

    def __dir__(cls):
        return tuple(name for name, _ in cls) + (
            "__iter__",
        )

    def __iter__(cls):
        """
        Iterating over Thrift-generated Struct classes yields the names of the
        fields in the struct.

        Should not be called prior to `_fbthrift_fill_spec()`.
        """
        cdef MutableStructInfo mutable_struct_info = cls._fbthrift_mutable_struct_info
        for name in mutable_struct_info.name_to_index.keys():
            yield name, None


@_cython__final
cdef class MutableUnionInfo:
    def __cinit__(self, union_name: str, field_infos: tuple[FieldInfo, ...], tuple write_fields=None):
        self.fields = field_infos
        self.cpp_obj = make_unique[cDynamicStructInfo](
            PyUnicode_AsUTF8(union_name),
            len(field_infos),
            True, # isMutable
            cInternalDataLayout.kUnion,
        )
        self.type_infos = {}
        self.id_to_adapter_info = {}
        self.name_to_index = {}
        if write_fields is not None:
            self.write_plan = _new_write_plan(_WriteKind.UNION, self, write_fields)

    cdef void _fill_mutable_union_info(self) except *:
        cdef cDynamicStructInfo* dynamic_struct_info = self.cpp_obj.get()
        for idx, field_info in enumerate(self.fields):
            # type_info can be a lambda function so types with dependencies
            # won't need to be defined in order
            if callable(field_info.type_info):
                field_info.type_info = field_info.type_info()
            self.type_infos[field_info.id] = field_info.type_info
            self.id_to_adapter_info[field_info.id] = field_info.adapter_info
            self.name_to_index[field_info.py_name] = idx
            dynamic_struct_info.addMutableFieldInfo(
                field_info.id,
                field_info.qualifier,
                PyUnicode_AsUTF8(field_info.name),
                getCTypeInfo(field_info.type_info)
            )
        if self.write_plan is not None:
            _link_write_plan(self.write_plan, self.fields)


@_cython__final
cdef class _MutableUnionAdapterState:
    pass


cdef inline _MutableUnionAdapterState _fbthrift_get_or_create_union_adapter_state(
    _FieldAdaptedMutableUnion union
):
    if union._fbthrift_adapter_state is None:
        union._fbthrift_adapter_state = _MutableUnionAdapterState()
    return union._fbthrift_adapter_state


cdef inline bint _fbthrift_has_union_adapter_state(MutableUnion union):
    return Py_TYPE(union).tp_base == <PyTypeObject*>_FieldAdaptedMutableUnion


cdef inline object _fbthrift_union_current_value(MutableUnion union):
    if _fbthrift_has_union_adapter_state(union):
        return (<_FieldAdaptedMutableUnion>union)._fbthrift_get_adapted_current_value()
    return union._fbthrift_current_value


cdef object _fbthrift_compare_union_less(
    object lhs,
    object rhs,
    return_if_same_value
):
    if type(lhs) != type(rhs):
        return NotImplemented
    if lhs is rhs:
        return return_if_same_value

    lhs_union = <MutableUnion>(lhs)
    rhs_union = <MutableUnion>(rhs)

    cdef int lhs_id = _fbthrift_get_MutableUnion_type_int(lhs_union)
    cdef int rhs_id = _fbthrift_get_MutableUnion_type_int(rhs_union)
    if lhs_id != rhs_id:
        return lhs_id < rhs_id

    if _fbthrift_has_union_adapter_state(lhs_union):
        lhs_value = (<_FieldAdaptedMutableUnion>lhs_union)._fbthrift_get_adapted_current_value()
        rhs_value = (<_FieldAdaptedMutableUnion>rhs_union)._fbthrift_get_adapted_current_value()
    else:
        lhs_value = lhs_union._fbthrift_current_value
        rhs_value = rhs_union._fbthrift_current_value
    # Tuple comparison treats identical or equal values as a tie.
    if lhs_value is rhs_value or lhs_value == rhs_value:
        return return_if_same_value
    return lhs_value <= rhs_value if return_if_same_value else lhs_value < rhs_value

cdef inline int _fbthrift_get_MutableUnion_type_int(MutableUnion u):
        return u._fbthrift_data[0]

cdef class MutableUnion(MutableStructOrUnion):
    def __cinit__(self):
        self._fbthrift_data = createMutableUnionDataHolder()
        self._fbthrift_data.append(self)
        self.py_fbthrift_current_field = None

    def __init__(self, **kwargs):
        self_type = type(self)
        field_enum, field_python_value = _validate_union_init_kwargs(
            self_type, self_type.FbThriftUnionFieldEnum, kwargs
        )
        cdef int field_id = field_enum.value

        # If no field is specified, exit early.
        if field_id == 0:
            self._fbthrift_update_current_field_attributes()
            return

        self._fbthrift_set_mutable_union_value(field_id, field_python_value)

    def fbthrift_reset(self):
        """
        Resets (or "clears") this union, ensuring none of its fields are set.

        Following this call, the following are true:
            * the current value (`self.fbthrift_current_value`) is`None`
            * the current field (`self.py_fbthrift_current_field`) is `None`.
        """
        self._fbthrift_set_mutable_union_value(field_id=0, field_python_value=None)

    def fbthrift_shallow_copy_I_KNOW_WHAT_IM_DOING(self, other):
        """
        Shallow-copies the content of `other` into this union.

        WARNING: this is a SHALLOW copy. It reuses the active field's internal
        data where possible. In-place mutations of the active adapted value are applied
        before copying. The unions may still share nested structs or containers.
        Prefer `copy.deepcopy` for an independent copy.
        """
        if type(self) is not type(other):
            raise TypeError(f"Cannot copy from {type(other)} to {type(self)}")

        cdef list data = (<MutableUnion>other)._fbthrift_data_for_shallow_copy()
        self._fbthrift_data[0] = data[0]
        self._fbthrift_data[1] = data[1]
        self._fbthrift_update_current_field_attributes()

    cdef void _fbthrift_set_mutable_union_value(
        self, int field_id, object field_python_value
    ) except *:
        """
        Updates this union to hold the given value (corresponding to the given field).

        If the corresponding field has an adapter, the given value should be in the
        adapted type, and will be "adapted back" to the underlying Thrift type.

        Args:
            field_id: Thrift field ID of the field being set (or 0 to "clear" this union
                and mark it as empty).
            field_python_value: Value for the given field, in "python value" format (as
                opposed to "internal data", see `TypeInfoBase`). If `field_id` is 0,
                this must be `None`. If field is adapted, should be in the adapted type.
        """
        try:
            field_internal_value = (
                self._fbthrift_convert_field_python_value_to_internal_data(
                    field_id, field_python_value
                )
            )

            # For immutable types, `._fbthrift_set_union_value()` method is more
            # complicated because we use `tuple` as the internal data container.
            # Since `tuple` is immutable, to update an immutable container, we
            # use `PyTuple_SET_ITEM()`. We also need to manually handle `INCREF`
            # and `DECREF`. After switching to `list` as the internal data
            # container for mutable types, we simply update the `list` as usual.
            self._fbthrift_data[0] = field_id
            self._fbthrift_data[1] = field_internal_value

            self._fbthrift_update_current_field_attributes()
        except Exception as exc:
            raise type(exc)(
                f"{type(self)}: error setting Thrift union field with id {field_id}: "
                f"{exc}"
            ) from exc

    cdef object _fbthrift_convert_field_python_value_to_internal_data(
        self, int field_id, object field_python_value
    ):
        """
        Converts the given python value to its "internal data" representation, assuming
        it is a value for a field of this Thrift union with id `field_id`.

        If `field_id` is the special value 0 (corresponding to the case where the Thrift
        union is "empty", i.e. does not have any field set), `field_python_value` MUST
        be `None` and the returned value will always be `None`.

        If the field corresponding to `field_id` has an adapter, the given
        `field_python_value` should be in the adapted type, and will be "adapted back"
        to the underlying Thrift type.

        Raises:
            AssertionError if `field_id` is 0 (i.e., EMPTY) but
            `field_python_value` is not `None`.

            Exception if the operation cannot be completely successfully.
        """
        if field_id == 0:
            assert field_python_value is None
            return None

        cdef MutableUnionInfo union_info = <MutableUnionInfo>(
            type(self)._fbthrift_mutable_struct_info
        )

        adapter_info = union_info.id_to_adapter_info[field_id]
        cdef _MutableUnionAdapterState state
        cdef bint was_converting
        if adapter_info:
            adapter_class, transitive_annotation = adapter_info
            # An adapter can inspect its owner's current value during conversion.
            state = _fbthrift_get_or_create_union_adapter_state(<_FieldAdaptedMutableUnion>self)
            was_converting = state.converting
            state.converting = True
            try:
                field_python_value = adapter_class.to_thrift_field(
                    field_python_value,
                    field_id,
                    self,
                    transitive_annotation=transitive_annotation(),
                )
            finally:
                state.converting = was_converting

        cdef TypeInfoBase type_info = <TypeInfoBase>union_info.type_infos[field_id]
        return type_info.to_internal_data(field_python_value)

    cdef void _fbthrift_update_current_field_attributes(self) except *:
        """
        Updates the `fbthrift_current_*` attributes of this instance with the
        information of the current field for this union (or the corresponding field enum
        value if this union is empty).
        """
        cdef int current_field_enum_value = self._fbthrift_data[0]
        self.py_fbthrift_current_field  = None
        cdef _MutableUnionAdapterState state
        if _fbthrift_has_union_adapter_state(self):
            state = (<_FieldAdaptedMutableUnion>self)._fbthrift_adapter_state
            if state is not None:
                state.value = None
        self._fbthrift_current_value = self._fbthrift_get_current_field_python_value(
            current_field_enum_value, self._fbthrift_data[1]
        )

    cdef object _fbthrift_current_field_enum(self):
        '''
        Initializes self.py_fbthrift_current_field enum if None.
        '''
        if self.py_fbthrift_current_field is None:
            self.py_fbthrift_current_field = type(self).FbThriftUnionFieldEnum(
                _fbthrift_get_MutableUnion_type_int(self)
            )
        return self.py_fbthrift_current_field

    @property
    def fbthrift_current_field(MutableUnion self not None):
        return self._fbthrift_current_field_enum()

    @property
    def fbthrift_current_value(MutableUnion self not None):
        """
        Once a field-adapted value has been read, this is derived from it on each
        access, so mutate the adapted value rather than this one.
        """
        return _fbthrift_union_current_value(self)

    cdef object _fbthrift_get_current_field_python_value(
        self, int current_field_enum_value, object field_internal_data
    ):
        """
        Returns the current value for this union, in "python" format (as opposed to
        "internal data", see `TypeInfoBase`), or None if this union is empty.

        Converts the field's internal data using its type info, without applying a
        field-level adapter.

        Args:
            current_field_enum_value: the field ID of the current field, read from
                `self._fbthrift_data[0]` and passed in to avoid unnecessarily reading it
                again. This can be 0 (for an empty union).
            field_internal_data: the current field's value in internal data format.

        Returns:
            Python value of the current field, or None if the union is empty.
        """
        if current_field_enum_value == 0:
            assert field_internal_data is None

        # DO_BEFORE(aristidis,20240701): Determine logic for accessing adapted fields
        # in unions (there seems to be a discrepancy with structs, see
        # `MutableStruct._fbthrift_get_field_value()`).
        if field_internal_data is None:
            return None

        cdef MutableUnionInfo union_info = (
            <MutableUnionInfo>type(self)._fbthrift_mutable_struct_info
        )
        cdef TypeInfoBase type_info = (
            <TypeInfoBase>union_info.type_infos[current_field_enum_value]
        )
        return type_info.to_python_value(field_internal_data)


    cdef object _fbthrift_get_field_value(self, int16_t field_id):
        """
        Returns the value of the field with the given `field_id` if it is indeed the
        field that is (currently) set for this union.

        This method DOES NOT handle adapted fields, i.e. if the field corresponding to
        the given `field_id` has an adapter (and satisfies the conditions above), the
        returned value will NOT be the adapted value, but rather that of the underlying
        Thrift type (in "python value" format, not internal data).

        Raises:
            ValueError if `field_id` does not correspond to a valid field id for this
                Thrift union.

            AttributeError if this union does not currently hold a value for the given
                `field_id` (i.e., it either holds a value for another field, or is
                empty).
        """
        cdef int current_field_enum_value = _fbthrift_get_MutableUnion_type_int(self)
        if (current_field_enum_value == field_id):
            return self._fbthrift_current_value

        # ERROR: Requested field_id does not match current field.
        union_class = type(self)
        requested_field_enum = union_class.FbThriftUnionFieldEnum(field_id)
        current_field_enum = self._fbthrift_current_field_enum()
        raise AttributeError(
            f"Error retrieving Thrift union ({union_class.__name__}) field: requested "
            f"'{requested_field_enum.name}', but currently holds "
            f"'{current_field_enum.name}'."
        )

    cdef list _fbthrift_data_for_shallow_copy(self):
        cdef MutableUnionInfo info = self._fbthrift_mutable_struct_info
        if not info.adapted_field_indices:
            return self._fbthrift_data

        cdef int field_id = _fbthrift_get_MutableUnion_type_int(self)
        if field_id in info.adapted_field_indices:
            return _refresh_union_field(self._fbthrift_data, info, field_id)
        return self._fbthrift_data

    def __copy__(self):
        # When `copy` is called on an instance (`self`), the instance must
        # already be populated in `_fbthrift_data`.
        assert len(self._fbthrift_data) == 3
        return self._fbthrift_from_internal_data(self._fbthrift_data_for_shallow_copy()[:2])

    def __deepcopy__(self, memo):
        # Use serialization-deserialization to create a truly fresh copy.
        # See the comment for MutableStruct.__deepcopy__ for more explanation.
        cdef bytes buf = mutable_serializer.serialize(self, Protocol.BINARY)
        return mutable_serializer.deserialize(type(self), buf, Protocol.BINARY)

    @classmethod
    def _fbthrift_from_internal_data(cls, data):
        if cls._fbthrift_has_union_instance(data):
            # An instance of `MutableUnion` has already created for given
            # `._fbthrift_data`, just return the previous instance.
            return data[-1]

        cdef MutableUnion inst = cls.__new__(cls)
        inst._fbthrift_data = data
        inst._fbthrift_update_current_field_attributes()
        # Append `MutableUnion` instance, see `_fbthrift_has_union_instance()`
        inst._fbthrift_data.append(inst)
        return inst

    @classmethod
    def _fbthrift_has_union_instance(cls, list fbthrift_data):
        """
        `MutableUnion._fbthrift_data` is populated by multiple sources, such as
        `MutableUnion.__cinit__()` or `MutableUnion._fbthrift_deserialize()`.
        It stores the `py_fbthrift_current_field` and `fbthrift_current_value`.
        If a `MutableUnion` instance is created for a specific `_fbthrift_data`,
        that instance is appended as the last element. The instance is not
        considered by the serialization/deserialization logic; it ensures
        consistency between the union instances that have the same
        `_fbthrift_data` in the mutable thrift-python runtime.

        This function returns `True` if the given `_fbthrift_data` contains a
        `MutableUnion` instance.
        """
        return len(fbthrift_data) == 3 and isinstance(fbthrift_data[2], cls)

    __hash__ = None

    def __eq__(MutableUnion self, other):
        if other is self:
            return True

        if type(other) != type(self):
            return False

        other_union = <MutableUnion>(other)
        if _fbthrift_get_MutableUnion_type_int(other_union) != _fbthrift_get_MutableUnion_type_int(self):
            return False

        if _fbthrift_has_union_adapter_state(self):
            return (
                (<_FieldAdaptedMutableUnion>other_union)._fbthrift_get_adapted_current_value()
                == (<_FieldAdaptedMutableUnion>self)._fbthrift_get_adapted_current_value()
            )
        return other_union._fbthrift_current_value == self._fbthrift_current_value

    def __lt__(self, other):
        return _fbthrift_compare_union_less(
            self,
            other,
            False, # return_if_same_value
        )

    def __le__(self, other):
        return _fbthrift_compare_union_less(
            self,
            other,
            True, # return_if_same_value
        )

    cdef IOBuf _fbthrift_serialize(self, Protocol proto):
        cdef MutableUnionInfo info = self._fbthrift_mutable_struct_info
        data = mutable_data_for_write(info.write_plan, self._fbthrift_data)
        return from_unique_ptr(
            std_move(c_mutable_serialize(deref(info.cpp_obj), data, proto))
        )

    cdef uint32_t _fbthrift_deserialize(self, IOBuf buf, Protocol proto) except? 0:
        cdef MutableUnionInfo info = self._fbthrift_mutable_struct_info
        cdef uint32_t size = c_mutable_deserialize(deref(info.cpp_obj), buf._this, self._fbthrift_data, proto)
        self._fbthrift_update_current_field_attributes()
        return size

    def __dir__(self):
        return dir(type(self))

    def get_type(self):
        return self._fbthrift_current_field_enum()

    def __repr__(self):
        try:
            value = _fbthrift_union_current_value(self)
        except Exception:
            # An invalid in-place adapter mutation raises on serialization, not in repr.
            value = self._fbthrift_current_value
        return f"{type(self).__name__}({self._fbthrift_current_field_enum().name}={_repr_value_helper(value)})"

cdef class _FieldAdaptedMutableUnion(MutableUnion):
    cdef object _fbthrift_get_adapted_current_value(self):
        cdef _MutableUnionAdapterState state = self._fbthrift_adapter_state
        if state is None or state.value is None or state.converting:
            return self._fbthrift_current_value

        cdef int field_id = _fbthrift_get_MutableUnion_type_int(self)
        internal = self._fbthrift_convert_field_python_value_to_internal_data(
            field_id, state.value
        )
        if internal is self._fbthrift_data[1]:
            return self._fbthrift_current_value
        return self._fbthrift_get_current_field_python_value(field_id, internal)


def _gen_mutable_union_field_enum_members(field_infos):
    yield ("EMPTY", 0)
    for f in field_infos:
        yield (f.py_name, f.id)


cdef class _MutableUnionFieldDescriptor:
    def __cinit__(self, FieldInfo field_info):
        self._field_id = field_info.id

    def __set__(self, union_instance, field_python_value):
        if union_instance is None:
            return

        (<MutableUnion>union_instance)._fbthrift_set_mutable_union_value(
            self._field_id, field_python_value
        )


@_cython__final
cdef class _MutableUnionFieldValueDescriptor(_MutableUnionFieldDescriptor):
    def __get__(self, union_instance, unused_union_class):
        if union_instance is None:
            return None

        return (<MutableUnion>union_instance)._fbthrift_get_field_value(
            self._field_id
        )


@_cython__final
cdef class _MutableUnionFieldAdapterDescriptor(_MutableUnionFieldDescriptor):
    cdef object _adapter_info

    def __cinit__(self, FieldInfo field_info):
        self._adapter_info = field_info.adapter_info

    def __get__(self, union_instance, unused_union_class):
        if union_instance is None:
            return None

        cdef _FieldAdaptedMutableUnion owner = <_FieldAdaptedMutableUnion>union_instance
        cdef int field_id = self._field_id
        field_python_value = owner._fbthrift_get_field_value(field_id)
        cdef _MutableUnionAdapterState state = _fbthrift_get_or_create_union_adapter_state(owner)
        if state.value is None:
            adapter_class, transitive_annotation = self._adapter_info
            state.value = adapter_class.from_thrift_field(
                field_python_value,
                field_id,
                union_instance,
                transitive_annotation=transitive_annotation(),
            )
        return state.value


class MutableUnionMeta(type):
    """Metaclass for all generated (mutable) thrift-python Union types."""

    def __new__(cls, union_name, bases, union_class_namespace):
        """
        Returns a new Thrift Union class with the given name and members.
        """
        if bases:
            raise TypeError(
                "Inheriting from thrift-python data types is forbidden: "
                f"'{union_name}' cannot inherit from '{bases[0].__name__}'"
            )

        field_infos = union_class_namespace.pop('_fbthrift_SPEC')
        num_fields = len(field_infos)

        union_class_namespace["_fbthrift_mutable_struct_info"] = MutableUnionInfo(
            union_name, field_infos, union_class_namespace.pop("_fbthrift_write_plan", None)
        )

        union_class_namespace["FbThriftUnionFieldEnum"] = (
            union_class_namespace.pop('_fbthrift_abstract_base_class').FbThriftUnionFieldEnum
                if "_fbthrift_abstract_base_class" in union_class_namespace
                else enum.Enum(f"{union_name}", _gen_mutable_union_field_enum_members(field_infos))
        )

        # Field values live in the union's internal storage, so field-name
        # __slots__ would be dead storage. Keep it empty (but present) to
        # suppress a per-instance __dict__.
        union_class_namespace["__slots__"] = []

        # Descriptors don't reference the class, so install them pre-creation to
        # avoid a `type.__setattr__` per field.
        base = MutableUnion
        cdef FieldInfo field_info
        for field_info in field_infos:
            if field_info.adapter_info is None:
                descriptor = _MutableUnionFieldValueDescriptor(field_info)
            else:
                descriptor = _MutableUnionFieldAdapterDescriptor(field_info)
                base = _FieldAdaptedMutableUnion
            union_class_namespace[field_info.py_name] = descriptor

        type_obj = super().__new__(cls, union_name, (base,), union_class_namespace)

        return type_obj

    def _fbthrift_fill_spec(cls):
        (<MutableUnionInfo>cls._fbthrift_mutable_struct_info)._fill_mutable_union_info()

    def __dir__(cls):
        return (
            tuple((<MutableUnionInfo>cls._fbthrift_mutable_struct_info).name_to_index.keys())
            +
            ('fbthrift_current_field', 'fbthrift_current_value')
        )

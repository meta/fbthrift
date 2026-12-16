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

import copy
import pickle
import time
import unittest
from datetime import datetime
from typing import cast, Type, TypeVar
from unittest.mock import call, MagicMock, patch

import thrift.python.mutable_serializer as mutable_serializer
import thrift.python.serializer as immutable_serializer
from parameterized import parameterized_class
from thrift.python.mutable_types import (
    MutableStructOrUnion,
    to_thrift_list,
    to_thrift_map,
    to_thrift_set,
)
from thrift.python.test.adapters.datetime import DatetimeAdapter

DatetimeAdapter_from_thrift = MagicMock(wraps=DatetimeAdapter.from_thrift)
DatetimeAdapter.from_thrift = DatetimeAdapter_from_thrift
DatetimeAdapter_to_thrift = MagicMock(wraps=DatetimeAdapter.to_thrift)
DatetimeAdapter.to_thrift = DatetimeAdapter_to_thrift
DatetimeAdapter_from_thrift_field = MagicMock(wraps=DatetimeAdapter.from_thrift_field)
DatetimeAdapter.from_thrift_field = DatetimeAdapter_from_thrift_field
DatetimeAdapter_to_thrift_field = MagicMock(wraps=DatetimeAdapter.to_thrift_field)
DatetimeAdapter.to_thrift_field = DatetimeAdapter_to_thrift_field

import python_test.adapter.thrift_mutable_types as mutable_types
import python_test.adapter.thrift_types as immutable_types
from python_test.adapter.thrift_mutable_types import (
    AdaptedFieldMutations,
    AdaptedInt as AdaptedIntMutable,
    AdaptedUnionMutations,
    AdapterError,
    Bar as BarMutable,
    Baz as BazMutable,
    Datetime as DatetimeMutable,
    Foo as FooMutable,
    IncludedAdapterHolder,
    NestedAdapters,
    RecursiveAdapterMap,
    UnionMapWithInvariantAdaptedValueTypes,
)
from python_test.adapter.thrift_types import (
    AdaptedInt,
    Bar,
    Baz,
    Datetime,
    Foo,
    NINETEEN_EIGHTY_FOUR,
)
from thrift.python.test.adapters.noop import Wrapped, Wrapper
from thrift.python.test.adapters.packed import Packed

# @manual=//thrift/lib/python/test:adapter_thrift-python-types
from python_test.adapter.thrift_types import (
    _fbthrift_unadapted_AsDatetime,
    _fbthrift_unadapted_Baz,
    _fbthrift_unadapted_NINETEEN_EIGHTY_FOUR,
)  # isort:skip

# @manual=//thrift/lib/python/test:adapter_thrift-python-types
from python_test.adapter.thrift_mutable_types import (
    _fbthrift_unadapted_AsDatetime as _fbthrift_unadapted_AsDatetime_Mutable,
    _fbthrift_unadapted_Baz as _fbthrift_unadapted_Baz_Mutable,
)  # isort:skip


@parameterized_class(
    ("thrift_types"),
    [
        (immutable_types,),
        (mutable_types,),
    ],
)
class AdapterTest(unittest.TestCase):
    def setUp(self) -> None:
        self.AdaptedInt: Type[AdaptedInt] | Type[AdaptedIntMutable] = (
            # pyre-ignore[16]: `AdapterTest` has no attribute `thrift_types`
            self.thrift_types.AdaptedInt
        )
        # pyrefly: ignore [missing-attribute]
        self.Bar: Type[Bar] | Type[BarMutable] = self.thrift_types.Bar
        # pyrefly: ignore [missing-attribute]
        self.Baz: Type[Baz] | Type[BazMutable] = self.thrift_types.Baz
        self.Datetime: Type[Datetime] | Type[DatetimeMutable] = (
            # pyrefly: ignore [missing-attribute]
            self.thrift_types.Datetime
        )
        # pyrefly: ignore [missing-attribute]
        self.Foo: Type[Foo] | Type[FooMutable] = self.thrift_types.Foo
        self.NINETEEN_EIGHTY_FOUR: (
            # pyre-fixme[11]: Annotation is not defined as a type.
            Type[NINETEEN_EIGHTY_FOUR]
            # pyrefly: ignore [bad-assignment]
        ) = immutable_types.NINETEEN_EIGHTY_FOUR
        self._fbthrift_unadapted_NINETEEN_EIGHTY_FOUR: (
            # pyre-fixme[11]: Annotation is not defined as a type.
            Type[_fbthrift_unadapted_NINETEEN_EIGHTY_FOUR]
            # pyrefly: ignore [bad-assignment]
        ) = immutable_types._fbthrift_unadapted_NINETEEN_EIGHTY_FOUR
        self._fbthrift_unadapted_AsDatetime: (
            Type[_fbthrift_unadapted_AsDatetime]
            | Type[_fbthrift_unadapted_AsDatetime_Mutable]
            # pyrefly: ignore [missing-attribute]
        ) = self.thrift_types._fbthrift_unadapted_AsDatetime
        self._fbthrift_unadapted_Baz: (
            Type[_fbthrift_unadapted_Baz] | Type[_fbthrift_unadapted_Baz_Mutable]
            # pyrefly: ignore [missing-attribute]
        ) = self.thrift_types._fbthrift_unadapted_Baz
        # pyrefly: ignore [missing-attribute]
        self.is_mutable_run: bool = self.thrift_types.__name__.endswith(
            "thrift_mutable_types"
        )

    def test_round_trip(self) -> None:
        now = datetime.fromtimestamp(int(time.time()))
        foo = self.Foo(created_at=now)
        self.assertIsInstance(foo.created_at, datetime)
        self.assertEqual(foo.created_at, now)

    def test_update(self) -> None:
        now = datetime.fromtimestamp(int(time.time()))
        foo = self.Foo(created_at=now)
        future = datetime.fromtimestamp(int(time.time()) + 100)
        foo = foo(created_at=future)
        self.assertEqual(foo.created_at, future)

    def test_union(self) -> None:
        now = datetime.fromtimestamp(int(time.time()))
        bar = self.Bar(ts=now)
        self.assertEqual(bar.ts, now)

    def test_struct_adapter_called_with_transitive_annotation(self) -> None:
        DatetimeAdapter_from_thrift.reset_mock()
        DatetimeAdapter_to_thrift.reset_mock()
        now_ts = int(time.time())
        now = datetime.fromtimestamp(now_ts)
        foo = self.Foo(updated_at=now)
        DatetimeAdapter_to_thrift.assert_called_once_with(
            now,
            transitive_annotation=self._fbthrift_unadapted_AsDatetime(
                signature="DatetimeTypedef"
            ),
        )
        foo.updated_at
        DatetimeAdapter_from_thrift.assert_called_once_with(
            now_ts,
            transitive_annotation=self._fbthrift_unadapted_AsDatetime(
                signature="DatetimeTypedef"
            ),
        )

    def test_field_adapter_called_with_field_id_and_trasitive_annotation(self) -> None:
        DatetimeAdapter_from_thrift_field.reset_mock()
        DatetimeAdapter_to_thrift_field.reset_mock()
        now_ts = int(time.time())
        now = datetime.fromtimestamp(now_ts)
        foo = self.Foo(created_at=now)
        DatetimeAdapter_to_thrift_field.assert_called_once_with(
            now,
            1,
            foo,
            transitive_annotation=self._fbthrift_unadapted_AsDatetime(
                signature="DatetimeField"
            ),
        )
        foo.created_at
        DatetimeAdapter_from_thrift_field.assert_called_once_with(
            now_ts,
            1,
            foo,
            transitive_annotation=self._fbthrift_unadapted_AsDatetime(
                signature="DatetimeField"
            ),
        )

        DatetimeAdapter_from_thrift_field.reset_mock()
        DatetimeAdapter_to_thrift_field.reset_mock()
        bar = self.Bar(ts=now)
        DatetimeAdapter_to_thrift_field.assert_called_once_with(
            now,
            2,
            bar,
            transitive_annotation=self._fbthrift_unadapted_AsDatetime(
                signature="DatetimeField"
            ),
        )
        bar.ts
        DatetimeAdapter_from_thrift_field.assert_called_once_with(
            now_ts,
            2,
            bar,
            transitive_annotation=self._fbthrift_unadapted_AsDatetime(
                signature="DatetimeField"
            ),
        )

    def test_typedef_field(self) -> None:
        now = datetime.fromtimestamp(int(time.time()))
        foo = self.Foo(updated_at=now)
        self.assertIsInstance(foo.updated_at, datetime)
        self.assertEqual(foo.updated_at, now)

    def test_double_adapters(self) -> None:
        now = datetime.fromtimestamp(int(time.time()))
        foo = self.Foo(another_time=now)
        self.assertIsInstance(foo.another_time, datetime)
        self.assertEqual(foo.another_time, now)

    def test_typedefs(self) -> None:
        self.assertEqual(datetime, self.Datetime)
        self.assertEqual(int, self.AdaptedInt)

    def test_adapted_type_in_containers(self) -> None:
        int_list = [1, 2, 3]
        int_list_list = [[1, 2, 3], [4, 5, 6]]
        int_set = {4, 5, 6}
        int_to_datetime_map = {42: datetime.fromtimestamp(int(time.time()))}
        foo = (
            self.Foo(
                # pyre-fixme[6]
                int_list=to_thrift_list(int_list),
                # pyre-fixme[6]
                int_set=to_thrift_set(int_set),
                # pyre-fixme[6]
                int_to_datetime_map=to_thrift_map(int_to_datetime_map),
                # pyre-fixme[6]
                int_list_list=to_thrift_list(int_list_list),
            )
            if self.is_mutable_run
            else self.Foo(
                # pyre-fixme[6]
                int_list=int_list,
                # pyre-fixme[6]
                int_set=int_set,
                # pyre-fixme[6]
                int_to_datetime_map=int_to_datetime_map,
                # pyre-fixme[6]
                int_list_list=int_list_list,
            )
        )
        self.assertEqual(foo.int_list, int_list)
        self.assertEqual(foo.int_set, int_set)
        self.assertEqual(foo.int_to_datetime_map, int_to_datetime_map)
        self.assertEqual(foo.int_list_list, int_list_list)

    def test_adapted_container_of_adapted_type(self) -> None:
        str_list = ["1", "1", "2", "3", "5", "8", "13"]
        foo = self.Foo(adapted_list=str_list)
        self.assertEqual(foo.adapted_list, str_list)

    def test_adapted_nested_container_of_adapted_type(self) -> None:
        str_list = [
            [{"1": "2", "3": "4"}, {"1": "5"}],
            [{"2": "6"}],
            [{"3": "5"}, {"8": "13"}],
        ]
        foo = self.Foo(adapted_list_nested=str_list)
        self.assertEqual(foo.adapted_list_nested, str_list)

    def test_directly_annotated(self) -> None:
        foo = self.Foo()
        self.assertEqual(self.Baz, Wrapped[self._fbthrift_unadapted_Baz])
        self.assertIsInstance(foo.baz, Wrapped)
        self.assertIsInstance(foo.baz.value, self._fbthrift_unadapted_Baz)

    def test_adapted_variable(self) -> None:
        self.assertEqual(self.NINETEEN_EIGHTY_FOUR, datetime.fromtimestamp(441792000))
        self.assertEqual(self._fbthrift_unadapted_NINETEEN_EIGHTY_FOUR, 441792000)

    def test_adapted_field_with_default_value(self) -> None:
        foo = self.Foo()
        self.assertIs(True, foo.wrapped_bool.value)
        self.assertIs(True, foo.double_wrapped_bool.value.value)

    def test_adapted_field_with_container_value_annotation(self) -> None:
        foo = self.Foo()
        self.assertIs(0, foo.abc.value)


class AdapterTestNotParameterized(unittest.TestCase):
    def test_adapted_variable(self) -> None:
        # Called once for immutable (mutable no longer has constants)
        self.assertEqual(DatetimeAdapter_from_thrift.call_count, 1)
        DatetimeAdapter_from_thrift.assert_has_calls(
            [
                call(
                    441792000,
                    transitive_annotation=_fbthrift_unadapted_AsDatetime(
                        signature="DatetimeConstant"
                    ),
                    constant_uri="thrift.com/python/test/NINETEEN_EIGHTY_FOUR",
                ),
            ]
        )

    def test_const_with_adapter_from_included_file(self) -> None:
        from python_test.adapter_const_only.thrift_types import (
            CONST_WITH_INCLUDED_ADAPTER,
        )
        from thrift.python.test.adapters.included import IncludedAdapterConfig

        self.assertIsInstance(CONST_WITH_INCLUDED_ADAPTER, IncludedAdapterConfig)


_T = TypeVar("_T", bound=MutableStructOrUnion)


def _round_trip(obj: _T) -> _T:
    return mutable_serializer.deserialize(type(obj), mutable_serializer.serialize(obj))


class MutableAdapterSerializationTest(unittest.TestCase):
    def test_mutating_wrapped_thrift_struct_is_serialized(self) -> None:
        foo = FooMutable(baz=Wrapped(_fbthrift_unadapted_Baz_Mutable(name="before")))

        foo.baz.value.name = "after"

        decoded = mutable_serializer.deserialize(
            FooMutable, mutable_serializer.serialize(foo)
        )
        self.assertEqual(decoded.baz.value.name, "after")

    def test_replacing_value_inside_struct_adapter_is_serialized(self) -> None:
        foo = FooMutable(baz=Wrapped(_fbthrift_unadapted_Baz_Mutable(name="before")))
        foo.baz.value = _fbthrift_unadapted_Baz_Mutable(name="after")

        self.assertEqual(_round_trip(foo).baz.value.name, "after")

    def test_mutating_wrapped_bool_is_serialized(self) -> None:
        foo = FooMutable(wrapped_bool=Wrapped(True))
        wrapped_bool = foo.wrapped_bool
        wrapped_bool.value = False

        self.assertFalse(foo.wrapped_bool.value)
        decoded = mutable_serializer.deserialize(
            FooMutable, mutable_serializer.serialize(foo)
        )
        self.assertFalse(decoded.wrapped_bool.value)

        wrapped_bool.value = True

        decoded = mutable_serializer.deserialize(
            FooMutable, mutable_serializer.serialize(foo)
        )
        self.assertTrue(decoded.wrapped_bool.value)

    def test_mutating_adapted_list_field_is_serialized(self) -> None:
        foo = FooMutable(adapted_list=["1", "2"])
        cast(list[str], foo.adapted_list).append("3")

        self.assertEqual(foo.adapted_list, ["1", "2", "3"])
        self.assertEqual(_round_trip(foo).adapted_list, ["1", "2", "3"])

    def test_mutating_field_wrapper_value_is_serialized(self) -> None:
        mutations = AdaptedFieldMutations(field_wrapped_bool=Wrapped(True))
        mutations.field_wrapped_bool.value = False

        self.assertFalse(mutations.field_wrapped_bool.value)
        self.assertFalse(_round_trip(mutations).field_wrapped_bool.value)

    def test_mutating_typedef_adapted_union_field_is_serialized(self) -> None:
        union = AdaptedUnionMutations(wrapped_bool=Wrapped(True))
        union.wrapped_bool.value = False

        self.assertFalse(union.wrapped_bool.value)
        self.assertFalse(_round_trip(union).wrapped_bool.value)

    def test_mutating_field_adapted_union_field_is_serialized(self) -> None:
        union = AdaptedUnionMutations(field_wrapped_bool=Wrapped(True))
        union.field_wrapped_bool.value = False

        self.assertFalse(union.field_wrapped_bool.value)
        self.assertFalse(_round_trip(union).field_wrapped_bool.value)

        union.field_wrapped_bool = Wrapped(True)
        self.assertTrue(_round_trip(union).field_wrapped_bool.value)

    def test_union_comparison_and_repr_see_in_place_mutation(self) -> None:
        before = AdaptedUnionMutations(field_wrapped_bool=Wrapped(True))
        after = AdaptedUnionMutations(field_wrapped_bool=Wrapped(False))
        union = AdaptedUnionMutations(field_wrapped_bool=Wrapped(True))

        union.field_wrapped_bool.value = False

        self.assertIs(union.fbthrift_current_value, False)
        self.assertEqual(union, after)
        self.assertNotEqual(union, before)
        self.assertLess(union, before)
        self.assertLessEqual(union, after)
        self.assertLessEqual(union, union)
        self.assertFalse(union < after)
        self.assertEqual(repr(union), repr(after))

        union.field_wrapped_bool.value = True
        self.assertEqual(union, before)

    def test_copy_keeps_field_adapted_union_mutation(self) -> None:
        union = AdaptedUnionMutations(field_wrapped_bool=Wrapped(True))
        union.field_wrapped_bool.value = False

        self.assertFalse(copy.copy(union).field_wrapped_bool.value)

        destination = AdaptedUnionMutations()
        destination.fbthrift_shallow_copy_I_KNOW_WHAT_IM_DOING(union)
        self.assertFalse(destination.field_wrapped_bool.value)

    def test_union_adapter_can_read_owner_during_conversion(self) -> None:
        union = _round_trip(AdaptedUnionMutations(field_wrapped_bool=Wrapped(True)))

        def convert(
            value: Wrapped[bool],
            _field_id: int,
            owner: AdaptedUnionMutations,
            **_kwargs: object,
        ) -> bool:
            self.assertTrue(owner.field_wrapped_bool.value)
            self.assertIs(owner.fbthrift_current_value, True)
            return value.value

        with patch.object(Wrapper, "to_thrift_field", side_effect=convert):
            union.field_wrapped_bool = Wrapped(False)

        self.assertIs(union.fbthrift_current_value, False)
        self.assertFalse(union.field_wrapped_bool.value)

    def test_copy_keeps_typedef_adapted_union_mutation(self) -> None:
        union = AdaptedUnionMutations(wrapped_bool=Wrapped(True))
        union.wrapped_bool.value = False

        self.assertFalse(copy.copy(union).wrapped_bool.value)

    def test_union_repr_survives_invalid_in_place_mutation(self) -> None:
        union = AdaptedUnionMutations(field_wrapped_bool=Wrapped(True))
        cast(Wrapped[object], union.field_wrapped_bool).value = "not a bool"

        self.assertEqual(
            repr(union), repr(AdaptedUnionMutations(field_wrapped_bool=Wrapped(True)))
        )
        with self.assertRaises(TypeError):
            mutable_serializer.serialize(union)

    def test_mutating_struct_decoded_by_adapter_is_serialized(self) -> None:
        mutations = AdaptedFieldMutations(
            packed_baz=Packed(value=_fbthrift_unadapted_Baz_Mutable(name="before"))
        )
        mutations.packed_baz.get(_fbthrift_unadapted_Baz_Mutable).name = "after"

        decoded = _round_trip(mutations)
        self.assertEqual(
            decoded.packed_baz.get(_fbthrift_unadapted_Baz_Mutable).name, "after"
        )

    def test_invalid_in_place_mutation_raises_on_serialize(self) -> None:
        foo = FooMutable(wrapped_bool=Wrapped(True))
        cast(Wrapped[object], foo.wrapped_bool).value = "not a bool"

        with self.assertRaises(TypeError):
            mutable_serializer.serialize(foo)

    def test_adapter_error_raises_on_serialize(self) -> None:
        foo = FooMutable(wrapped_bool=Wrapped(True))
        del foo.wrapped_bool.value

        with self.assertRaises(AttributeError):
            mutable_serializer.serialize(foo)

    def test_serialize_keeps_cached_field_values(self) -> None:
        foo = FooMutable(baz=Wrapped(_fbthrift_unadapted_Baz_Mutable(name="before")))
        wrapped_bool = foo.wrapped_bool
        wrapped_bool.value = False
        baz = foo.baz
        baz_value = baz.value

        mutable_serializer.serialize(foo)

        self.assertIs(foo.wrapped_bool, wrapped_bool)
        self.assertFalse(foo.wrapped_bool.value)
        self.assertIs(foo.baz, baz)
        self.assertIs(foo.baz.value, baz_value)

    def test_replaced_adapted_value_is_detached(self) -> None:
        foo = FooMutable(wrapped_bool=Wrapped(True))
        old = foo.wrapped_bool
        foo.wrapped_bool = Wrapped(True)
        old.value = False

        self.assertTrue(foo.wrapped_bool.value)
        self.assertTrue(_round_trip(foo).wrapped_bool.value)

    def test_cleared_optional_adapted_value_is_detached(self) -> None:
        mutations = AdaptedFieldMutations(optional_wrapped_bool=Wrapped(True))
        old = mutations.optional_wrapped_bool
        assert old is not None
        mutations.optional_wrapped_bool = None
        old.value = False

        self.assertIsNone(mutations.optional_wrapped_bool)
        self.assertIsNone(_round_trip(mutations).optional_wrapped_bool)

    def test_mutating_adapted_list_element_is_lost_on_read(self) -> None:
        mutations = AdaptedFieldMutations(wrapped_bools=to_thrift_list([Wrapped(True)]))
        mutations.wrapped_bools[0].value = False

        self.assertTrue(mutations.wrapped_bools[0].value)
        self.assertTrue(_round_trip(mutations).wrapped_bools[0].value)

    def test_mutating_struct_wrapped_by_adapted_map_value(self) -> None:
        union = UnionMapWithInvariantAdaptedValueTypes(
            field_1=to_thrift_map(
                {1: Wrapped(_fbthrift_unadapted_Baz_Mutable(name="before"))}
            )
        )
        wrapped = union.field_1[1]
        wrapped.value.name = "after"

        self.assertEqual(_round_trip(union).field_1[1].value.name, "after")

        wrapped.value = _fbthrift_unadapted_Baz_Mutable(name="replacement")

        self.assertEqual(union.field_1[1].value.name, "after")
        self.assertEqual(_round_trip(union).field_1[1].value.name, "after")

    def test_deepcopy_keeps_in_place_mutation(self) -> None:
        foo = FooMutable(wrapped_bool=Wrapped(True))
        foo.wrapped_bool.value = False

        self.assertFalse(copy.deepcopy(foo).wrapped_bool.value)

    def test_pickle_keeps_in_place_mutation(self) -> None:
        foo = FooMutable(wrapped_bool=Wrapped(True))
        foo.wrapped_bool.value = False

        self.assertFalse(pickle.loads(pickle.dumps(foo)).wrapped_bool.value)

    def test_mutating_adapted_field_in_nested_struct_is_serialized(self) -> None:
        holder = NestedAdapters(items=to_thrift_list([FooMutable()]))
        holder.items[0].double_wrapped_bool.value.value = False

        decoded = mutable_serializer.deserialize(
            NestedAdapters, mutable_serializer.serialize(holder)
        )
        self.assertFalse(decoded.items[0].double_wrapped_bool.value.value)

    def test_reset_child_mutation_leaves_original_parent_data(self) -> None:
        child = FooMutable(wrapped_bool=Wrapped(True))
        holder = NestedAdapters(items=to_thrift_list([child]))
        child.fbthrift_reset()
        child.wrapped_bool.value = False

        self.assertTrue(_round_trip(holder).items[0].wrapped_bool.value)
        self.assertFalse(_round_trip(child).wrapped_bool.value)

    def test_cyclic_adapted_data_raises_recursion_error(self) -> None:
        holder = RecursiveAdapterMap()
        holder.children["self"] = holder
        try:
            with self.assertRaises(RecursionError):
                mutable_serializer.serialize(holder)
        finally:
            del holder.children["self"]

    def test_mutating_adapted_union_in_recursive_map_is_serialized(self) -> None:
        union = AdaptedUnionMutations(field_wrapped_bool=Wrapped(True))
        leaf = RecursiveAdapterMap(value=union)
        holder = RecursiveAdapterMap(children=to_thrift_map({"a": leaf, "b": leaf}))
        union.field_wrapped_bool.value = False

        decoded = _round_trip(holder)
        for key in ("a", "b"):
            value = decoded.children[key].value
            assert value is not None
            self.assertFalse(value.field_wrapped_bool.value)
            self.assertIs(holder.children[key].value, union)

    def test_mutating_nested_adapter_from_an_include_is_serialized(self) -> None:
        holder = IncludedAdapterHolder()
        holder.child.value.value = True

        self.assertTrue(_round_trip(holder).child.value.value)

    def test_mutating_adapted_exception_field_is_serialized(self) -> None:
        error = AdapterError(wrapped_bool=Wrapped(True))
        error.wrapped_bool.value = False

        decoded = mutable_serializer.deserialize(
            AdapterError, mutable_serializer.serialize(error)
        )
        self.assertFalse(decoded.wrapped_bool.value)


class ImmutableAdapterSerializationTest(unittest.TestCase):
    def test_replacing_adapted_field_is_serialized(self) -> None:
        foo = Foo(wrapped_bool=Wrapped(True))
        foo.wrapped_bool.value = False

        decoded = immutable_serializer.deserialize(
            Foo, immutable_serializer.serialize(foo)
        )
        self.assertTrue(decoded.wrapped_bool.value)

        updated = foo(wrapped_bool=Wrapped(False))
        decoded = immutable_serializer.deserialize(
            Foo, immutable_serializer.serialize(updated)
        )
        self.assertFalse(decoded.wrapped_bool.value)

/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <thrift/lib/cpp2/op/Get.h>

#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include <folly/Traits.h>
#include <folly/Utility.h>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRefTraits.h>
#include <thrift/lib/thrift/gen-cpp2/schema_types.h>
#include <thrift/test/gen-cpp2/get_value_or_null_types.h>

namespace apache::thrift::op {
namespace {
// TODO(afuller): Use shared test structs instead, e.g. testset
using test::FieldRefNotOptionalStruct;
using test::FieldRefOptionalStruct;
using test::OutOfOrderFieldIdStruct;
using test::SmartPointerStruct;
using test::UnionStruct;
using type::DecodedUri;

TEST(GetTest, GetField) {
  DecodedUri actual;
  using Tag = type::struct_t<DecodedUri>;
  actual.scheme() = "foo";
  EXPECT_EQ(*(op::get<>(type::ordinal<1>{}, actual)), "foo");
  EXPECT_EQ(*(op::get<ident::scheme>(actual)), "foo");
  EXPECT_EQ(*(op::get<type::field_id<1>, DecodedUri>(actual)), "foo");
  EXPECT_EQ(*(op::get<type::field_id<1>, Tag>(actual)), "foo");
}

// O(N) impl for testing.
template <typename T>
FieldId findIdByName(const std::string& name) {
  return find_by_field_id<T>([&](auto id) {
    return op::get_field_name<T, decltype(id)>() == name ? id() : FieldId{};
  });
}

static_assert(
    std::string_view(op::get_class_name_v<DecodedUri>) == "DecodedUri");
static_assert(
    std::string_view(op::get_name_v<DecodedUri, ident::scheme>) == "scheme");
static_assert(op::get_class_name<DecodedUri>() == "DecodedUri");
static_assert(op::get_field_name<DecodedUri, type::field_id<1>>() == "scheme");

TEST(GetTest, FindByOrdinal) {
  EXPECT_EQ(findIdByName<DecodedUri>("unknown"), FieldId{});
  EXPECT_EQ(findIdByName<DecodedUri>("scheme"), FieldId{1});
}

template <typename Id, typename T>
void testFieldRef(T obj) {
  auto field = op::get<Id>(obj);
  field = 2;
  EXPECT_EQ(*op::get_value_or_null(field), 2);
  // test with const T&
  const auto& objRef = obj;
  auto fieldConst = op::get<Id>(objRef);
  EXPECT_EQ(*op::get_value_or_null(fieldConst), 2);
}

template <typename Id, typename T>
void testGetValueNotOptional(T obj) {
  auto field = op::get<Id>(obj);
  EXPECT_EQ(*op::get_value_or_null(field), 0);
  testFieldRef<Id>(obj);
}

template <typename Id, typename T>
void testGetValueOptional(T obj) {
  auto field = op::get<Id>(obj);
  EXPECT_EQ(op::get_value_or_null(field), nullptr);
  testFieldRef<Id>(obj);
}

template <typename Id, typename T>
void testGetValueSmartPointer(T obj) {
  auto& field = op::get<Id>(obj);
  EXPECT_EQ(op::get_value_or_null(field), nullptr);
  if constexpr (thrift::detail::is_unique_ptr_v<
                    std::remove_reference_t<decltype(field)>>) {
    field = std::make_unique<int32_t>(2);
  } else {
    field = std::make_shared<int32_t>(2);
  }
  EXPECT_EQ(*op::get_value_or_null(field), 2);
  // test with const T&
  const auto& fieldConst = field;
  EXPECT_EQ(*op::get_value_or_null(fieldConst), 2);
}

TEST(GetValueOrNullTest, FieldRefNotOptional) {
  FieldRefNotOptionalStruct obj;
  op::for_each_ordinal<FieldRefNotOptionalStruct>(
      [&](auto id) { testGetValueNotOptional<decltype(id)>(obj); });
}

TEST(GetValueOrNullTest, FieldRefOptional) {
  FieldRefOptionalStruct obj;
  op::for_each_ordinal<FieldRefOptionalStruct>(
      [&](auto id) { testGetValueOptional<decltype(id)>(obj); });
}

TEST(GetValueOrNullTest, SmartPointer) {
  SmartPointerStruct obj;
  op::for_each_ordinal<SmartPointerStruct>(
      [&](auto id) { testGetValueSmartPointer<decltype(id)>(obj); });
}

TEST(GetValueOrNullTest, Optional) {
  std::optional<int> opt;
  EXPECT_EQ(op::get_value_or_null(opt), nullptr);
  opt = 1;
  EXPECT_EQ(*op::get_value_or_null(opt), 1);
  // test with const T&
  const auto& optConst = opt;
  opt = 2;
  EXPECT_EQ(*op::get_value_or_null(optConst), 2);
}

TEST(GetValueOrNullTest, Union) {
  {
    UnionStruct obj;
    EXPECT_EQ(op::get_value_or_null(obj.field()), nullptr);
    obj.field().emplace().int_field() = 2;
    EXPECT_EQ(
        op::get_value_or_null(obj.field())->int_field().as_const().value(), 2);
  }
  {
    // test with const T&
    UnionStruct obj;
    const auto& objConst = obj;
    EXPECT_EQ(op::get_value_or_null(objConst.field()), nullptr);
    obj.field().emplace().string_field() = "foo";
    EXPECT_EQ(
        op::get_value_or_null(objConst.field())->string_field().value(), "foo");
  }
}

template <size_t>
struct Tag {};

template <size_t... I>
folly::tag_t<Tag<I>...> makeTags(std::index_sequence<I...>);

// Tag<0>, ..., Tag<N - 1>.
template <size_t N>
using Tags = decltype(makeTags(std::make_index_sequence<N>{}));

template <class... A, class... B>
folly::tag_t<A..., B...> concat(folly::tag_t<A...>, folly::tag_t<B...>);

template <class A, class B>
using Concat = decltype(concat(A{}, B{}));

template <class T, class List>
constexpr size_t ordinalOf =
    folly::to_underlying(detail::FindOrdinalInUniqueTypes<T, List>);

// Each Tag<I> in Tags<N> is found at ordinal I + 1, and Tag<N> is not found.
template <size_t N>
constexpr bool findsEveryTag() {
  return []<size_t... I>(std::index_sequence<I...>) {
    return ((ordinalOf<Tag<I>, Tags<N>> == I + 1) && ...) &&
        ordinalOf<Tag<N>, Tags<N>> == 0;
  }(std::make_index_sequence<N>{});
}

TEST(FindOrdinalInUniqueTypesTest, EveryPosition) {
  static_assert(findsEveryTag<0>());
  static_assert(findsEveryTag<1>());
  static_assert(findsEveryTag<62>());
  static_assert(findsEveryTag<63>());
  static_assert(findsEveryTag<64>());
  static_assert(findsEveryTag<126>());
  static_assert(findsEveryTag<127>());
}

TEST(FindOrdinalInUniqueTypesTest, Wide) {
  using List = Tags<4096>;
  static_assert(ordinalOf<Tag<0>, List> == 1);
  static_assert(ordinalOf<Tag<62>, List> == 63);
  static_assert(ordinalOf<Tag<63>, List> == 64);
  static_assert(ordinalOf<Tag<125>, List> == 126);
  static_assert(ordinalOf<Tag<126>, List> == 127);
  static_assert(ordinalOf<Tag<4031>, List> == 4032);
  static_assert(ordinalOf<Tag<4094>, List> == 4095);
  static_assert(ordinalOf<Tag<4095>, List> == 4096);
  static_assert(ordinalOf<Tag<4096>, List> == 0);
  static_assert(ordinalOf<int, List> == 0);
}

TEST(FindOrdinalInUniqueTypesTest, DuplicatesFindFirst) {
  static_assert(ordinalOf<int, folly::tag_t<char, int, long, int>> == 2);
  static_assert(ordinalOf<short, folly::tag_t<char, int, int>> == 0);

  using Repeated = Concat<Tags<63>, Tags<63>>;
  static_assert(ordinalOf<Tag<0>, Repeated> == 1);
  static_assert(ordinalOf<Tag<62>, Repeated> == 63);
}

TEST(GetOrdinalTest, IdentNotInEmptyStruct) {
  static_assert(
      get_ordinal_v<test::Empty, ident::int_field> ==
      static_cast<FieldOrdinal>(0));
}

TEST(FindByOrdinal, Empty) {
  EXPECT_FALSE(find_by_ordinal<test::Empty>([](auto) { return true; }));
}

TEST(ForEachFieldIdAscendingTest, OutOfOrderFields) {
  // OutOfOrderFieldIdStruct: field_c=3 (ordinal 1), field_a=1 (ordinal 2),
  // field_b=2 (ordinal 3)
  std::vector<FieldId> ordinalOrderIds;
  for_each_field_id<OutOfOrderFieldIdStruct>(
      [&](auto id) { ordinalOrderIds.push_back(id()); });
  EXPECT_EQ(ordinalOrderIds, (std::vector{FieldId{3}, FieldId{1}, FieldId{2}}));

  std::vector<FieldId> ascendingOrderIds;
  for_each_field_id_ascending<OutOfOrderFieldIdStruct>(
      [&](auto id) { ascendingOrderIds.push_back(id()); });
  EXPECT_EQ(
      ascendingOrderIds, (std::vector{FieldId{1}, FieldId{2}, FieldId{3}}));

  EXPECT_NE(ordinalOrderIds, ascendingOrderIds);
}

TEST(ForEachFieldIdAscendingTest, AlreadyOrdered) {
  std::vector<FieldId> ordinalOrderIds;
  for_each_field_id<FieldRefNotOptionalStruct>(
      [&](auto id) { ordinalOrderIds.push_back(id()); });

  std::vector<FieldId> ascendingOrderIds;
  for_each_field_id_ascending<FieldRefNotOptionalStruct>(
      [&](auto id) { ascendingOrderIds.push_back(id()); });

  EXPECT_EQ(ordinalOrderIds, ascendingOrderIds);
}

TEST(ForEachFieldIdAscendingTest, EmptyStruct) {
  std::vector<FieldId> ids;
  for_each_field_id_ascending<test::Empty>(
      [&](auto id) { ids.push_back(id()); });
  EXPECT_TRUE(ids.empty());
}

TEST(VisitUnionTest, Basic) {
  test::Union obj;

  auto visit = [&] {
    int fid;
    op::visit_union_with_tag(
        obj,
        [&]<typename ident>(folly::tag_t<ident>, auto& value) {
          fid = folly::to_underlying(op::get_field_id_v<test::Union, ident>);
          LOG(INFO) << "Active field: "
                    << op::get_field_name<test::Union, ident>()
                    << " with value: " << value;
        },
        [&]() {
          fid = 0;
          LOG(INFO) << "No active field";
        });
    return fid;
  };

  EXPECT_EQ(visit(), 0);

  obj.int_field() = 0;
  EXPECT_EQ(visit(), 1);

  obj.string_field() = "foo";
  EXPECT_EQ(visit(), 2);

  apache::thrift::clear(obj);
  EXPECT_EQ(visit(), 0);

  // Ensure examples compile.
  op::visit_union_with_tag(
      obj,
      [&](folly::tag_t<ident::int_field>, int& f) {
        LOG(INFO) << "Int value: " << f;
      },
      [&](folly::tag_t<ident::string_field>, std::string& f) {
        LOG(INFO) << "String value: " << f;
      },
      [&]() { LOG(INFO) << "No active field"; });
  op::visit_union_with_tag(
      obj,
      []<typename ident>(folly::tag_t<ident>, auto& value) {
        LOG(INFO) << op::get_field_name<test::Union, ident>() << " --> "
                  << value;
      },
      []() { LOG(INFO) << "Empty union"; });
}

} // namespace
} // namespace apache::thrift::op

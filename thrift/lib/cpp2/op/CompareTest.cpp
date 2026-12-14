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

#include <array>
#include <compare>
#include <cstdint>
#include <limits>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <thrift/lib/cpp2/op/Compare.h>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/op/detail/Compare.h>
#include <thrift/lib/cpp2/protocol/test/gen-cpp2/Module_types_custom_protocol.h>
#include <thrift/lib/thrift/gen-cpp2/protocol_types_custom_protocol.h>

namespace apache::thrift::op {
namespace {

struct CompareThreeWayBeforeLessStringAdapter {
  [[maybe_unused]] static bool equal(const std::string&, const std::string&) {
    return false;
  }
  [[maybe_unused]] static bool less(
      const std::string& lhs, const std::string& rhs) {
    return lhs > rhs;
  }
  static std::partial_ordering compareThreeWay(
      const std::string& lhs, const std::string& rhs) {
    return lhs <=> rhs;
  }
};

struct EqualOnlyStringAdapter {
  [[maybe_unused]] static bool equal(const std::string&, const std::string&) {
    return false;
  }
};

// Hides `const_pointer`, like a class that privately inherits a container and
// re-exports only the part of its interface it needs.
template <typename Base>
class PrivateBase : private Base {
 public:
  using Base::Base;
  using Base::begin;
  using Base::end;
  using Base::size;
  using typename Base::const_iterator;
  using typename Base::value_type;
};

TEST(CompareTest, IOBuf) {
  using STag = type::cpp_type<folly::IOBuf, type::string_t>;
  using BTag = type::cpp_type<folly::IOBuf, type::binary_t>;

  auto one = IOBuf::wrapBufferAsValue("a", 1);
  auto two = IOBuf::wrapBufferAsValue("ab", 2);

  EXPECT_TRUE(op::equal<STag>(one, one));
  EXPECT_FALSE(op::equal<BTag>(one, two));
  EXPECT_FALSE(op::equal<STag>(two, one));
  EXPECT_TRUE(op::equal<BTag>(two, two));

  EXPECT_FALSE(op::less<STag>(one, one));
  EXPECT_TRUE(op::less<BTag>(one, two));
  EXPECT_FALSE(op::less<STag>(two, one));
  EXPECT_FALSE(op::less<BTag>(two, two));

  EXPECT_EQ(op::compare<STag>(one, one), std::partial_ordering::equivalent);
  EXPECT_EQ(op::compare<BTag>(one, two), std::partial_ordering::less);
  EXPECT_EQ(op::compare<STag>(two, one), std::partial_ordering::greater);
  EXPECT_EQ(op::compare<BTag>(two, two), std::partial_ordering::equivalent);
}

TEST(CompareTest, AdapterCompareThreeWayBeforeLessFallback) {
  using Tag =
      type::adapted<CompareThreeWayBeforeLessStringAdapter, type::string_t>;
  const std::string one = "1";
  const std::string two = "2";

  EXPECT_EQ(compare<Tag>(one, two), std::partial_ordering::less);
  EXPECT_EQ(compare<Tag>(two, one), std::partial_ordering::greater);
}

TEST(CompareTest, EqualOnlyAdapterFallsThroughToNativeCompare) {
  using Tag = type::adapted<EqualOnlyStringAdapter, type::string_t>;
  const std::string one = "1";
  const std::string two = "2";

  EXPECT_EQ(compare<Tag>(one, two), std::partial_ordering::less);
  EXPECT_EQ(compare<Tag>(one, one), std::partial_ordering::equivalent);
}

TEST(CompareTest, Double) {
  auto hash = op::hash<type::double_t>;
  EXPECT_EQ(hash(0.0), hash(-0.0));

  // 1 is identical and equal to itself.
  EXPECT_TRUE(identical<double>(1.0, 1.0));
  EXPECT_TRUE(equal<double>(1.0, 1.0));
  EXPECT_FALSE(less<double>(1.0, 1.0));
  EXPECT_EQ(compare<double>(1.0, 1.0), std::partial_ordering::equivalent);

  // 1 is neither identical or equal to 2.
  EXPECT_FALSE(identical<type::double_t>(1.0, 2.0));
  EXPECT_FALSE(equal<type::double_t>(1.0, 2.0));
  EXPECT_TRUE(less<type::double_t>(1.0, 2.0));
  EXPECT_EQ(compare<type::double_t>(1.0, 2.0), std::partial_ordering::less);

  // -0 is equal to, but not identical to 0.
  EXPECT_FALSE(identical<>(-0.0, +0.0));
  EXPECT_TRUE(equal<>(-0.0, +0.0));
  EXPECT_FALSE(less<>(-0.0, +0.0));
  EXPECT_EQ(compare<>(-0.0, +0.0), std::partial_ordering::equivalent);

  // NaN is identical to, but not equal to itself.
  EXPECT_TRUE(
      identical<type::double_t>(
          std::numeric_limits<double>::quiet_NaN(),
          std::numeric_limits<double>::quiet_NaN()));
  EXPECT_FALSE(
      equal<type::double_t>(
          std::numeric_limits<double>::quiet_NaN(),
          std::numeric_limits<double>::quiet_NaN()));
  EXPECT_FALSE(
      less<type::double_t>(
          std::numeric_limits<double>::quiet_NaN(),
          std::numeric_limits<double>::quiet_NaN()));
  EXPECT_EQ(
      compare<type::double_t>(
          std::numeric_limits<double>::quiet_NaN(),
          std::numeric_limits<double>::quiet_NaN()),
      std::partial_ordering::unordered);
  EXPECT_EQ(
      compare<type::double_t>(std::numeric_limits<double>::quiet_NaN(), 1.0),
      std::partial_ordering::unordered);
}

TEST(CompareTest, Float) {
  auto hash = op::hash<type::float_t>;
  EXPECT_EQ(hash(0.0f), hash(-0.0f));

  // 1 is equal and identical to itself.
  EXPECT_TRUE(equal<float>(1.0f, 1.0f));
  EXPECT_TRUE(identical<float>(1.0f, 1.0f));

  // 1 is neither equal or identical to 2.
  EXPECT_FALSE(equal<type::float_t>(1.0f, 2.0f));
  EXPECT_FALSE(identical<type::float_t>(1.0f, 2.0f));

  // -0 is equal to, but not identical to 0.
  EXPECT_TRUE(equal<type::float_t>(-0.0f, +0.0f));
  EXPECT_FALSE(identical<type::float_t>(-0.0f, +0.0f));

  // NaN is identical to, but not equal to itself.
  EXPECT_FALSE(
      equal<type::float_t>(
          std::numeric_limits<float>::quiet_NaN(),
          std::numeric_limits<float>::quiet_NaN()));
  EXPECT_TRUE(
      identical<type::float_t>(
          std::numeric_limits<float>::quiet_NaN(),
          std::numeric_limits<float>::quiet_NaN()));
  EXPECT_EQ(
      compare<type::float_t>(
          std::numeric_limits<float>::quiet_NaN(),
          std::numeric_limits<float>::quiet_NaN()),
      std::partial_ordering::unordered);
}

TEST(CompareTest, ListLessStopsAtUnorderedElement) {
  using Tag = type::list<type::double_t>;
  using List = std::vector<double>;
  const double nan = std::numeric_limits<double>::quiet_NaN();

  EXPECT_EQ(
      compare<Tag>(List{nan, 0.0}, List{nan, 1.0}),
      std::partial_ordering::unordered);
  EXPECT_FALSE(less<Tag>(List{nan, 0.0}, List{nan, 1.0}));
  EXPECT_FALSE(less<Tag>(List{nan}, List{nan, 1.0}));
}

TEST(CompareTest, SetAndMapWithoutConstPointer) {
  using Set = PrivateBase<std::unordered_set<double>>;
  using Map = PrivateBase<std::unordered_map<int32_t, double>>;
  using SetTag = type::cpp_type<Set, type::set<type::double_t>>;
  using MapTag = type::cpp_type<Map, type::map<type::i32_t, type::double_t>>;
  const double nan = std::numeric_limits<double>::quiet_NaN();

  EXPECT_TRUE(op::identical<SetTag>(Set{nan, 1.0}, Set{1.0, nan}));
  EXPECT_FALSE(op::identical<SetTag>(Set{-0.0}, Set{+0.0}));
  EXPECT_TRUE(op::identical<MapTag>(Map{{1, nan}}, Map{{1, nan}}));
  EXPECT_FALSE(op::identical<MapTag>(Map{{1, -0.0}}, Map{{1, +0.0}}));
  EXPECT_FALSE(op::identical<MapTag>(Map{{1, 1.0}}, Map{{2, 1.0}}));
}

// std::vector<bool>'s iterator returns elements by value.
TEST(CompareTest, SetWithByValueIterator) {
  using Tag = type::cpp_type<std::vector<bool>, type::set<type::bool_t>>;
  EXPECT_TRUE(op::identical<Tag>({true, false}, {false, true}));
  EXPECT_FALSE(op::identical<Tag>({true}, {false}));
}

TEST(CompareTest, StructWithFloat) {
  protocol::Value lhs;
  protocol::Value rhs;
  EqualTo<type::struct_t<protocol::Value>> equal;
  IdenticalTo<type::struct_t<protocol::Value>> identical;

  lhs.ensure_float() = std::numeric_limits<float>::quiet_NaN();
  rhs.ensure_float() = std::numeric_limits<float>::quiet_NaN();
  EXPECT_FALSE(op::equal<protocol::Value>(lhs, rhs));
  EXPECT_FALSE(op::identical<protocol::Value>(lhs, rhs)); // Should be true!

  lhs.ensure_float() = -0.0f;
  rhs.ensure_float() = +0.0f;
  EXPECT_TRUE(equal(lhs, rhs));
  EXPECT_TRUE(identical(lhs, rhs)); // Should be false!
}

TEST(CompareTest, GeneratedRelationalOperatorsRespectUnordered) {
  test::OneOfEach lhs;
  test::OneOfEach rhs;

  lhs.myDouble() = std::numeric_limits<double>::quiet_NaN();
  rhs.myDouble() = 1.0;

  EXPECT_EQ(lhs <=> rhs, std::partial_ordering::unordered);
  EXPECT_FALSE(lhs < rhs);
  EXPECT_FALSE(lhs <= rhs);
  EXPECT_FALSE(lhs > rhs);
  EXPECT_FALSE(lhs >= rhs);
}

TEST(CompareTest, ListWithDouble) {
  EqualTo<type::list<type::double_t>> equal;
  IdenticalTo<type::list<type::double_t>> identical;

  EXPECT_FALSE(equal(
      {1, std::numeric_limits<float>::quiet_NaN()},
      {1, std::numeric_limits<float>::quiet_NaN()}));
  EXPECT_TRUE(identical(
      {1, std::numeric_limits<float>::quiet_NaN()},
      {1, std::numeric_limits<float>::quiet_NaN()}));

  EXPECT_TRUE(equal({-0.0, 2.0}, {+0.0, 2.0}));
  EXPECT_FALSE(identical({-0.0, 2.0}, {+0.0, 2.0}));
}

TEST(CompareTest, Set) {
  using Tag = type::set<type::i32_t>;
  using Set = std::set<int32_t>;
  EXPECT_EQ(compare<Tag>(Set{1, 2}, Set{1, 3}), std::partial_ordering::less);
  EXPECT_EQ(compare<Tag>(Set{1, 3}, Set{1, 2}), std::partial_ordering::greater);
  EXPECT_EQ(
      compare<Tag>(Set{1, 2}, Set{1, 2}), std::partial_ordering::equivalent);
}

TEST(CompareTest, SetWithDouble) {
  EqualTo<type::set<type::double_t>> equal;
  IdenticalTo<type::set<type::double_t>> identical;

  // Note: NaN in a set is undefined behavior.
  EXPECT_TRUE(equal({-0.0, 2.0}, {+0.0, 2.0}));
  EXPECT_FALSE(identical({-0.0, 2.0}, {+0.0, 2.0}));
}

TEST(CompareTest, MapWithDouble) {
  EqualTo<type::map<type::double_t, type::float_t>> equal;
  IdenticalTo<type::map<type::double_t, type::float_t>> identical;

  // Note: NaN in a map keys is undefined behavior.
  EXPECT_FALSE(equal(
      {{1, std::numeric_limits<float>::quiet_NaN()}},
      {{1, std::numeric_limits<float>::quiet_NaN()}}));
  EXPECT_TRUE(identical(
      {{1, std::numeric_limits<float>::quiet_NaN()}},
      {{1, std::numeric_limits<float>::quiet_NaN()}}));

  EXPECT_TRUE(equal({{-0.0, 2.0}}, {{+0.0, 2.0}}));
  EXPECT_FALSE(identical({{-0.0, 2.0}}, {{+0.0, 2.0}}));
  EXPECT_TRUE(equal({{2.0, +0.0}}, {{2.0, -0.0}}));
  EXPECT_FALSE(identical({{2.0, +0.0}}, {{2.0, -0.0}}));
  EXPECT_TRUE(equal({{-0.0, +0.0}}, {{+0.0, -0.0}}));
  EXPECT_FALSE(identical({{-0.0, +0.0}}, {{+0.0, -0.0}}));
}

// Sets and maps that use representational uniqueness.
template <typename KTag, typename T = type::native_type<KTag>>
using InternSet = std::unordered_set<T, Hash<KTag>, IdenticalTo<KTag>>;
template <typename KTag>
using InternSetTag = type::cpp_type<InternSet<KTag>, type::set<KTag>>;

TEST(CompareTest, InternSet_Dbl) {
  using Tag = InternSetTag<type::double_t>;
  using SetT = type::native_type<Tag>;
  static_assert(detail::less_than_comparable_v<Tag>);
  static_assert(detail::comparable_v<Tag>);

  EXPECT_FALSE(identical<Tag>({0.0}, {-0.0}));
  // Comparing whether these two sets are equal is undefined behavior because
  // operator== for double is not a refinement of IdenticalTo.
  EXPECT_TRUE(less<Tag>({0}, {1}));
  EXPECT_FALSE(less<Tag>({0, 1}, {1, 0}));

  SetT set{0.0, -0.0};
  EXPECT_EQ(set.size(), 2);
  EXPECT_TRUE(identical<Tag>(set, SetT(set)));
  EXPECT_TRUE(equal<Tag>(set, SetT(set)));
  EXPECT_FALSE(less<Tag>(set, SetT(set)));
}

template <
    typename KTag,
    typename VTag,
    typename K = type::native_type<KTag>,
    typename V = type::native_type<VTag>>
using InternMap = std::unordered_map<K, V, Hash<KTag>, IdenticalTo<KTag>>;
template <typename KTag, typename VTag>
using InternMapTag =
    type::cpp_type<InternMap<KTag, VTag>, type::map<KTag, VTag>>;

TEST(CompareTest, InternMap_Flt) {
  using Tag = InternMapTag<type::float_t, type::float_t>;
  using MapT = type::native_type<Tag>;
  static_assert(detail::less_than_comparable_v<Tag>);
  static_assert(detail::comparable_v<Tag>);

  MapT map{{0.0f, 0.0f}, {-0.0f, 0.0f}};
  EXPECT_EQ(map.size(), 2);

  // identical and equal to a copy of itself.
  EXPECT_TRUE(identical<Tag>(map, MapT(map)));
  EXPECT_TRUE(equal<Tag>(map, MapT(map)));
  EXPECT_FALSE(less<Tag>(map, MapT(map)));

  // Equal, but not identical to a map with equal but not identical values.
  MapT otherMap{{0.0f, 0.0f}, {-0.0f, -0.0f}};
  EXPECT_FALSE(identical<Tag>(map, otherMap));
  EXPECT_TRUE(equal<Tag>(map, otherMap));
  EXPECT_FALSE(less<Tag>(map, otherMap));

  MapT largerMap{{1.0f, 0.0f}};
  EXPECT_FALSE(identical<Tag>(map, largerMap));
  EXPECT_FALSE(equal<Tag>(map, largerMap));
  EXPECT_TRUE(less<Tag>(map, largerMap));
}

TEST(CompareTest, MapOfUnorderedMaps) {
  using InnerMapTag = InternMapTag<type::i32_t, type::i32_t>;
  using Tag = type::map<type::i32_t, InnerMapTag>;

  using MapT = type::native_type<Tag>;

  // using res_t = decltype(less<Tag>(MapT{}, MapT{}));
  static_assert(detail::less_than_comparable_v<Tag>);
  static_assert(detail::comparable_v<Tag>);

  MapT map{{1, {{0, 1}}}, {2, {{2, 3}}}};
  MapT largerMap{{1, {{0, 1}}}, {2, {{2, 3}, {3, 5}}}};
  EXPECT_FALSE(identical<Tag>(map, largerMap));
  EXPECT_FALSE(equal<Tag>(map, largerMap));
  EXPECT_TRUE(less<Tag>(map, largerMap));
}

TEST(CompareTest, Struct) {
  detail::StructEquality equalTo;
  detail::StructLessThan lessThan;
  test::OneOfEach lhs;
  test::OneOfEach rhs;
  EXPECT_TRUE(equalTo(lhs, rhs));
  EXPECT_FALSE(lessThan(lhs, rhs));
  EXPECT_EQ(
      op::compare<test::OneOfEach>(lhs, rhs),
      std::partial_ordering::equivalent);

  --*lhs.myStruct()->mySubI64();
  EXPECT_FALSE(equalTo(lhs, rhs));
  EXPECT_TRUE(lessThan(lhs, rhs));
  EXPECT_EQ(
      op::compare<test::OneOfEach>(lhs, rhs), std::partial_ordering::less);
  EXPECT_EQ(
      op::compare<test::OneOfEach>(rhs, lhs), std::partial_ordering::greater);

  --*rhs.myStruct()->mySubI64();
  EXPECT_TRUE(equalTo(lhs, rhs));
  EXPECT_FALSE(lessThan(lhs, rhs));
  EXPECT_EQ(
      op::compare<test::OneOfEach>(lhs, rhs),
      std::partial_ordering::equivalent);

  // compare lhs with lhs
  EXPECT_TRUE(equalTo(lhs, lhs));
  EXPECT_FALSE(lessThan(lhs, lhs));
  EXPECT_EQ(
      op::compare<test::OneOfEach>(lhs, lhs),
      std::partial_ordering::equivalent);
}

TEST(CompareTest, UnorderedFields) {
  detail::StructEquality equalTo;
  detail::StructLessThan lessThan;

  test::CppTemplateListField lhs;
  test::CppTemplateListField rhs;
  EXPECT_TRUE(equalTo(lhs, rhs));
  EXPECT_FALSE(lessThan(lhs, rhs));

  lhs.f1()->emplace_front("0");
  EXPECT_FALSE(equalTo(lhs, rhs));
  EXPECT_TRUE(lessThan(lhs, rhs));

  rhs.f1()->emplace_front("0");
  EXPECT_TRUE(equalTo(lhs, rhs));
  EXPECT_FALSE(lessThan(lhs, rhs));

  // compare lhs with lhs
  EXPECT_TRUE(equalTo(lhs, lhs));
  EXPECT_FALSE(lessThan(lhs, lhs));
}

TEST(CompareTest, Union) {
  detail::UnionEquality equalTo;
  detail::UnionLessThan lessThan;
  test::UnionIntegers empty, u1, u2;
  u1.myI16() = 10;
  u2.myI32() = 1;
  EXPECT_TRUE(lessThan(empty, u1));
  EXPECT_FALSE(equalTo(empty, u1));
  EXPECT_EQ(
      op::compare<test::UnionIntegers>(empty, u1), std::partial_ordering::less);
  EXPECT_TRUE(lessThan(u1, u2));
  EXPECT_FALSE(equalTo(u1, u2));
  EXPECT_EQ(
      op::compare<test::UnionIntegers>(u1, u2), std::partial_ordering::less);
  EXPECT_FALSE(lessThan(u1, u1));
  EXPECT_TRUE(equalTo(u1, u1));
  EXPECT_EQ(
      op::compare<test::UnionIntegers>(u1, u1),
      std::partial_ordering::equivalent);
  EXPECT_FALSE(lessThan(u2, u1));
  EXPECT_FALSE(equalTo(u2, u1));
  EXPECT_EQ(
      op::compare<test::UnionIntegers>(u2, u1), std::partial_ordering::greater);
  EXPECT_FALSE(lessThan(empty, empty));
  EXPECT_TRUE(equalTo(empty, empty));
  EXPECT_EQ(
      op::compare<test::UnionIntegers>(empty, empty),
      std::partial_ordering::equivalent);

  u2.myI16() = 10;
  EXPECT_FALSE(lessThan(u1, u2));
  EXPECT_TRUE(equalTo(u1, u2));
  EXPECT_EQ(
      op::compare<test::UnionIntegers>(u1, u2),
      std::partial_ordering::equivalent);
}

TEST(CompareTest, ListIOBufCompare) {
  detail::StructEquality equalTo;
  detail::StructLessThan lessThan;

  test::ListIOBuf lhs, rhs;
  EXPECT_FALSE(lessThan(lhs, rhs));
  EXPECT_TRUE(equalTo(lhs, rhs));

  lhs.field()->push_back(*folly::IOBuf::copyBuffer("a", 1));
  rhs.field()->push_back(*folly::IOBuf::copyBuffer("b", 1));
  EXPECT_TRUE(lessThan(lhs, rhs));
  EXPECT_FALSE(equalTo(lhs, rhs));

  lhs.field()->insert(lhs.field()->begin(), *folly::IOBuf::copyBuffer("b", 1));
  rhs.field()->push_back(*folly::IOBuf::copyBuffer("a", 1));
  EXPECT_FALSE(lessThan(lhs, rhs));
  EXPECT_TRUE(equalTo(lhs, rhs));
}

TEST(CompareTest, MapIOBufCompare) {
  detail::StructEquality equalTo;
  detail::StructLessThan lessThan;

  test::ListIOBuf lhs, rhs;
  EXPECT_FALSE(lessThan(lhs, rhs));
  EXPECT_TRUE(equalTo(lhs, rhs));

  lhs.field_2()["10"];
  rhs.field_2()["10"] = *folly::IOBuf::copyBuffer("a", 1);
  EXPECT_TRUE(lessThan(lhs, rhs));
  EXPECT_FALSE(equalTo(lhs, rhs));

  lhs.field_2()["10"] = *folly::IOBuf::copyBuffer("a", 1);
  EXPECT_FALSE(lessThan(lhs, rhs));
  EXPECT_TRUE(equalTo(lhs, rhs));

  rhs.field_2()["11"];
  EXPECT_TRUE(lessThan(lhs, rhs));
  EXPECT_FALSE(equalTo(lhs, rhs));
}

TEST(CompareTest, Nan) {
  test::OneOfEach value;
  value.myDouble() = NAN;
  EXPECT_FALSE(detail::StructEquality{}(value, value));
  EXPECT_FALSE(detail::StructLessThan{}(value, value));
  EXPECT_EQ(
      op::compare<test::OneOfEach>(value, value),
      std::partial_ordering::unordered);
}

TEST(CompareTest, ThriftObjectModelLess_FloatingPoint) {
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr double kInf = std::numeric_limits<double>::infinity();
  const std::vector<double> ascending = {-kNan, -kInf, -1.0, 1.0, kInf, kNan};
  for (std::size_t i = 0; i + 1 < ascending.size(); ++i) {
    EXPECT_TRUE(stable_less<type::double_t>(ascending[i], ascending[i + 1]))
        << i;
    EXPECT_FALSE(stable_less<type::double_t>(ascending[i + 1], ascending[i]))
        << i;
  }
  EXPECT_FALSE(stable_less<type::double_t>(kNan, kNan));
  EXPECT_FALSE(
      stable_less<type::list<type::float_t>>(
          std::vector<float>{-0.0f, 2.0f}, std::vector<float>{0.0f, 1.0f}));
  EXPECT_TRUE(
      stable_less<type::list<type::double_t>>(
          std::vector<double>{1.0}, std::vector<double>{kNan}));
}

TEST(CompareTest, ThriftObjectModelLess_OutOfOrderStruct) {
  // OutOfOrderStruct has field_2 (id=2) declared first and field_1 (id=1)
  // declared second.
  test::OutOfOrderStruct lhs, rhs;
  lhs.field_1() = 2;
  lhs.field_2() = 10;
  rhs.field_1() = 1;
  rhs.field_2() = 20;

  // operator< (declaration order): field_2 compared first: 10 < 20 → true
  EXPECT_TRUE(lhs < rhs);
  // stable_less (field ID order): field_1 compared first:
  // 2 > 1 → false
  EXPECT_FALSE(stable_less<test::OutOfOrderStruct>(lhs, rhs));
  // and the reverse
  EXPECT_FALSE(rhs < lhs);
  EXPECT_TRUE(stable_less<test::OutOfOrderStruct>(rhs, lhs));

  // Test the case when struct is nested
  test::OutOfOrderNested l, r;
  l.s() = lhs;
  r.s() = rhs;
  EXPECT_LT(l, r);
  EXPECT_FALSE(stable_less<test::OutOfOrderNested>(l, r));
  EXPECT_TRUE(stable_less<test::OutOfOrderNested>(r, l));
}

TEST(CompareTest, ThriftObjectModelLess_OutOfOrderException) {
  test::OutOfOrderException lhs, rhs;
  lhs.field_1() = 2;
  lhs.field_2() = 10;
  rhs.field_1() = 1;
  rhs.field_2() = 20;

  // stable_less compares field_1 (id=1) first, as for structs: 2 > 1.
  EXPECT_FALSE(stable_less<test::OutOfOrderException>(lhs, rhs));
  EXPECT_TRUE(stable_less<test::OutOfOrderException>(rhs, lhs));
}

TEST(CompareTest, ThriftObjectModelLess_OutOfOrderUnion) {
  // OutOfOrderUnion has field_2 (id=2) and field_1 (id=1).
  test::OutOfOrderUnion empty, lhs, rhs;
  lhs.field_1() = 10;
  rhs.field_2() = 10;
  EXPECT_EQ(folly::to_underlying(lhs.getType()), 1); // active type id=1
  EXPECT_EQ(folly::to_underlying(rhs.getType()), 2); // active type id=2

  // operator<: field id compared first, type id 1 < type id 2 → true
  EXPECT_TRUE(lhs < rhs);
  EXPECT_EQ(
      op::compare<test::OutOfOrderUnion>(lhs, rhs),
      std::partial_ordering::less);
  // stable_less: logically, `field_1` compared first. It's set in
  // lhs but unset in rhs: 10 > unset → false
  EXPECT_FALSE(stable_less<test::OutOfOrderUnion>(lhs, rhs));
  // and the reverse
  EXPECT_FALSE(rhs < lhs);
  EXPECT_EQ(
      op::compare<test::OutOfOrderUnion>(rhs, lhs),
      std::partial_ordering::greater);
  EXPECT_TRUE(stable_less<test::OutOfOrderUnion>(rhs, lhs));

  // Test empty case
  EXPECT_EQ(
      op::compare<test::OutOfOrderUnion>(empty, lhs),
      std::partial_ordering::less);
  EXPECT_EQ(
      op::compare<test::OutOfOrderUnion>(lhs, empty),
      std::partial_ordering::greater);
  EXPECT_EQ(
      op::compare<test::OutOfOrderUnion>(empty, empty),
      std::partial_ordering::equivalent);
  EXPECT_TRUE(stable_less<test::OutOfOrderUnion>(empty, lhs));
  EXPECT_FALSE(stable_less<test::OutOfOrderUnion>(lhs, empty));
  EXPECT_FALSE(stable_less<test::OutOfOrderUnion>(empty, empty));

  // Test the case when union is nested
  test::OutOfOrderNested l, r;
  l.u() = lhs;
  r.u() = rhs;
  EXPECT_LT(l, r);
  EXPECT_EQ(
      op::compare<test::OutOfOrderNested>(l, r), std::partial_ordering::less);
  EXPECT_FALSE(stable_less<test::OutOfOrderNested>(l, r));
  EXPECT_TRUE(stable_less<test::OutOfOrderNested>(r, l));
}

} // namespace
} // namespace apache::thrift::op

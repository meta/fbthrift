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

#include <thrift/lib/cpp2/pmr/CopyRange.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <memory_resource>
#include <numeric>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <folly/FBString.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/container/sorted_vector_types.h>
#include <thrift/lib/cpp2/pmr/Rebind.h>

namespace apache::thrift::pmr {
namespace {

template <class R>
using CopyRangeOf = decltype(copyRange(std::declval<const R&>()));

using Int64s = CopyRangeOf<std::pmr::vector<std::int64_t>>;
static_assert(std::is_convertible_v<Int64s, std::vector<std::int64_t>>);
static_assert(std::is_convertible_v<Int64s, std::pmr::vector<std::int64_t>>);
static_assert(std::is_convertible_v<Int64s, std::set<std::int64_t>>);
static_assert(std::is_assignable_v<std::vector<std::int64_t>&, Int64s>);
static_assert(std::is_assignable_v<std::pmr::vector<std::int64_t>&, Int64s>);
static_assert(
    !std::is_convertible_v<Int64s, std::initializer_list<std::int64_t>>);
static_assert(!std::is_convertible_v<Int64s, std::span<const std::int64_t>>);
static_assert(!std::is_convertible_v<Int64s, bool>);
static_assert(!std::is_convertible_v<Int64s, std::vector<int>>);
static_assert(!std::is_convertible_v<Int64s, std::vector<double>>);
static_assert(!std::is_convertible_v<Int64s, std::vector<std::string>>);
static_assert(!std::is_convertible_v<Int64s&, std::vector<std::int64_t>>);
static_assert(!std::is_convertible_v<const Int64s&, std::vector<std::int64_t>>);
static_assert(!std::is_copy_constructible_v<Int64s>);
static_assert(!std::is_move_constructible_v<Int64s>);

using String = CopyRangeOf<std::pmr::string>;
static_assert(std::is_convertible_v<String, std::string>);
static_assert(std::is_convertible_v<String, folly::fbstring>);
static_assert(std::is_assignable_v<std::string&, String>);
static_assert(std::is_assignable_v<std::pmr::string&, String>);
static_assert(!std::is_convertible_v<String, std::string_view>);
static_assert(!std::is_convertible_v<String, const char*>);
static_assert(!std::is_convertible_v<String, char>);

using Nested =
    CopyRangeOf<std::pmr::vector<std::pmr::vector<std::pmr::string>>>;
static_assert(
    std::is_convertible_v<Nested, std::vector<std::vector<std::string>>>);
static_assert(!std::is_convertible_v<Nested, std::vector<std::string>>);
static_assert(!std::is_convertible_v<Nested, std::vector<std::int64_t>>);

template <class R>
concept CanCopyRange = requires(const R& range) { copyRange(range); };
static_assert(CanCopyRange<std::string>);
static_assert(CanCopyRange<std::vector<std::int64_t>>);
static_assert(!CanCopyRange<char[4]>);
static_assert(!CanCopyRange<std::int64_t[3]>);

constexpr const char* kLong =
    "This is too long for the small string optimization";
constexpr const char* kOther =
    "This is also too long for the small string optimization";

using Groups = std::map<std::string, std::vector<std::string>>;
using PmrGroups = Rebind<Groups>::type;
using Scores = std::map<std::string, std::vector<double>>;
using PmrScores = Rebind<Scores>::type;
using Grid = std::vector<std::vector<std::string>>;
using PmrGrid = Rebind<Grid>::type;

class ScopedDefaultResource {
 public:
  explicit ScopedDefaultResource(std::pmr::memory_resource* resource)
      : prev_(std::pmr::set_default_resource(resource)) {}
  ScopedDefaultResource(const ScopedDefaultResource&) = delete;
  ScopedDefaultResource& operator=(const ScopedDefaultResource&) = delete;
  ~ScopedDefaultResource() { std::pmr::set_default_resource(prev_); }

 private:
  std::pmr::memory_resource* prev_;
};

template <class T>
std::pmr::memory_resource* resource(const T& value) {
  return value.get_allocator().resource();
}

void expectOn(const PmrGroups& groups, std::pmr::memory_resource* r) {
  EXPECT_EQ(resource(groups), r);
  for (const auto& [key, values] : groups) {
    EXPECT_EQ(resource(key), r);
    EXPECT_EQ(resource(values), r);
    for (const auto& value : values) {
      EXPECT_EQ(resource(value), r);
    }
  }
}

std::int64_t sum(const std::vector<std::int64_t>& values) {
  return std::accumulate(values.begin(), values.end(), std::int64_t{0});
}

TEST(CopyRangeTest, PmrToPlain) {
  std::pmr::monotonic_buffer_resource arena;
  const std::pmr::vector<std::int64_t> ints({1, 2, 3}, &arena);
  const std::pmr::string str(kLong, &arena);
  const PmrGrid grid({{kLong, kOther}, {}}, &arena);
  const PmrScores scores({{kLong, {1.5, 2.5}}, {kOther, {}}}, &arena);
  const std::pmr::set<std::pmr::string> names({kLong, kOther}, &arena);

  ScopedDefaultResource noDefault(std::pmr::null_memory_resource());
  std::vector<std::int64_t> plainInts = copyRange(ints);
  std::string plainStr = copyRange(str);
  Grid plainGrid = copyRange(grid);
  Scores plainScores = copyRange(scores);
  std::set<std::string> plainNames = copyRange(names);

  EXPECT_EQ(plainInts, (std::vector<std::int64_t>{1, 2, 3}));
  EXPECT_EQ(plainStr, kLong);
  EXPECT_EQ(plainGrid, (Grid{{kLong, kOther}, {}}));
  EXPECT_EQ(plainScores, (Scores{{kLong, {1.5, 2.5}}, {kOther, {}}}));
  EXPECT_EQ(plainNames, (std::set<std::string>{kLong, kOther}));
  EXPECT_EQ(sum(copyRange(ints)), 6);
}

TEST(CopyRangeTest, PlainToPmrUsesTheDefaultResource) {
  const Groups groups{{kLong, {kOther, kLong}}, {kOther, {}}};
  const PmrGroups expected{{kLong, {kOther, kLong}}, {kOther, {}}};
  std::pmr::monotonic_buffer_resource arena;
  const PmrGroups onArena(expected, &arena);

  std::pmr::monotonic_buffer_resource defaultArena;
  ScopedDefaultResource defaultResource(&defaultArena);
  PmrGroups fromPlain = copyRange(groups);
  PmrGroups fromPmr = copyRange(onArena);
  std::pmr::string str = copyRange(std::string(kLong));

  EXPECT_EQ(fromPlain, expected);
  expectOn(fromPlain, &defaultArena);
  EXPECT_EQ(fromPmr, expected);
  expectOn(fromPmr, &defaultArena);
  EXPECT_EQ(str, kLong);
  EXPECT_EQ(resource(str), &defaultArena);
}

TEST(CopyRangeTest, FollyStringsAndContainers) {
  std::pmr::monotonic_buffer_resource arena;
  const PmrScores scores({{kLong, {1.5}}, {kOther, {}}}, &arena);
  Rebind<folly::F14FastMap<std::string, std::string>>::type f14(&arena);
  f14.emplace(kLong, kOther);

  folly::sorted_vector_map<std::string, std::vector<double>> sorted =
      copyRange(scores);
  folly::F14FastMap<std::string, std::string> plainF14 = copyRange(f14);
  folly::fbstring fb = copyRange(std::pmr::string(kLong, &arena));
  std::pmr::string fromFb = copyRange(fb);

  EXPECT_EQ(
      sorted,
      (folly::sorted_vector_map<std::string, std::vector<double>>{
          {kLong, {1.5}}, {kOther, {}}}));
  EXPECT_EQ(
      plainF14, (folly::F14FastMap<std::string, std::string>{{kLong, kOther}}));
  EXPECT_EQ(fb, kLong);
  EXPECT_EQ(fromFb, kLong);
}

TEST(CopyRangeTest, KeepsTheOrderOfF14VectorContainers) {
  using Map = folly::F14VectorMap<std::int64_t, std::vector<std::int64_t>>;
  using Set = folly::F14VectorSet<std::int64_t>;
  std::pmr::monotonic_buffer_resource arena;
  Rebind<Map>::type map(&arena);
  Rebind<Set>::type set(&arena);
  for (std::int64_t i = 0; i < 50; ++i) {
    map[i * 37 % 50].push_back(i);
    set.insert(i * 13 % 50);
  }
  set.erase(0);

  Map plainMap = copyRange(map);
  Set plainSet = copyRange(set);
  Rebind<Map>::type pmrMap = copyRange(plainMap);
  std::vector<std::int64_t> setElements = copyRange(set);

  auto entriesEqual = [](const auto& lhs, const auto& rhs) {
    return lhs.first == rhs.first && std::ranges::equal(lhs.second, rhs.second);
  };
  EXPECT_TRUE(std::ranges::equal(map, plainMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(set, plainSet));
  EXPECT_TRUE(std::ranges::equal(map, pmrMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(set, setElements));
}

TEST(CopyRangeTest, KeepsTheOrderOfF14FastContainersWithLargeElements) {
  // Elements of 24 bytes or more make these store and iterate like
  // F14VectorMap and F14VectorSet.
  using Map = folly::F14FastMap<std::int64_t, std::vector<std::int64_t>>;
  using Set = folly::F14FastSet<std::string>;
  std::pmr::monotonic_buffer_resource arena;
  Rebind<Map>::type map(&arena);
  Rebind<Set>::type set(&arena);
  for (std::int64_t i = 0; i < 50; ++i) {
    map[i * 37 % 50].push_back(i);
    set.insert(std::string(kLong) + std::to_string(i * 13 % 50));
  }
  set.erase(std::string(kLong) + "0");

  Map plainMap = copyRange(map);
  Set plainSet = copyRange(set);
  Rebind<Map>::type pmrMap = copyRange(plainMap);
  Map sameTypeMap = copyRange(plainMap);
  folly::F14VectorMap<std::int64_t, std::vector<std::int64_t>> vectorMap =
      copyRange(map);
  Map fromVectorMap = copyRange(vectorMap);
  std::vector<std::string> setElements = copyRange(set);
  // emplace builds the map through a base class's inherited constructor.
  Rebind<folly::F14FastMap<std::int64_t, Map>>::type nested(&arena);
  nested.emplace(0, copyRange(plainMap));

  auto entriesEqual = [](const auto& lhs, const auto& rhs) {
    return lhs.first == rhs.first && std::ranges::equal(lhs.second, rhs.second);
  };
  EXPECT_TRUE(std::ranges::equal(map, plainMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(set, plainSet, std::ranges::equal));
  EXPECT_TRUE(std::ranges::equal(map, pmrMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(map, sameTypeMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(map, vectorMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(map, fromVectorMap, entriesEqual));
  EXPECT_TRUE(std::ranges::equal(set, setElements, std::ranges::equal));
  EXPECT_TRUE(std::ranges::equal(map, nested.at(0), entriesEqual));
}

TEST(CopyRangeTest, KeepsTheOrderOfF14FastMapsOfSmallMaps) {
  // The outer map keeps its 40-byte elements in an array, the inner maps keep
  // their 16-byte elements in chunks.
  using Map = folly::
      F14FastMap<std::int64_t, folly::F14FastMap<std::int64_t, std::int64_t>>;
  std::pmr::monotonic_buffer_resource arena;
  Rebind<Map>::type map(&arena);
  for (std::int64_t i = 0; i < 50; ++i) {
    auto& inner = map[i * 37 % 50];
    inner[i] = i;
    inner[i + 50] = -i;
  }

  Map plainMap = copyRange(map);

  EXPECT_TRUE(
      std::ranges::equal(map, plainMap, [](const auto& lhs, const auto& rhs) {
        return lhs.first == rhs.first &&
            lhs.second.size() == rhs.second.size() &&
            std::ranges::all_of(rhs.second, [&](const auto& entry) {
                 return lhs.second.at(entry.first) == entry.second;
               });
      }));
}

TEST(CopyRangeTest, AssignmentReplacesTheContents) {
  std::pmr::monotonic_buffer_resource arena;
  const std::pmr::vector<std::int64_t> ints({1, 2}, &arena);
  const PmrScores scores({{kLong, {1.5}}}, &arena);
  std::vector<std::int64_t> storage{7, 8, 9};
  std::string str = kOther;
  Scores plainScores{{kOther, {0.5}}};
  const Groups groups{{kLong, {kOther}}};
  PmrGroups pmrGroups({{kOther, {kLong}}}, &arena);

  storage = copyRange(ints);
  str = copyRange(std::pmr::string(kLong, &arena));
  plainScores = copyRange(scores);
  pmrGroups = copyRange(groups);

  EXPECT_EQ(storage, (std::vector<std::int64_t>{1, 2}));
  EXPECT_EQ(str, kLong);
  EXPECT_EQ(plainScores, (Scores{{kLong, {1.5}}}));
  EXPECT_EQ(pmrGroups, (PmrGroups{{kLong, {kOther}}}));
  expectOn(pmrGroups, &arena);
}

TEST(CopyRangeTest, ListInitializationCopiesTheWholeRange) {
  std::pmr::monotonic_buffer_resource arena;
  const PmrGrid grid({{kLong}, {kOther, kLong}}, &arena);
  const std::pmr::vector<std::pmr::string> names({kLong, kOther}, &arena);

  Grid plainGrid{copyRange(grid)};
  std::vector<std::string> plainNames{copyRange(names)};

  EXPECT_EQ(plainGrid, (Grid{{kLong}, {kOther, kLong}}));
  EXPECT_EQ(plainNames, (std::vector<std::string>{kLong, kOther}));
}

} // namespace
} // namespace apache::thrift::pmr

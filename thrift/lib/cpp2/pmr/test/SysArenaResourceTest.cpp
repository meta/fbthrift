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

#include <thrift/lib/cpp2/pmr/SysArenaResource.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <memory_resource>
#include <new>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include <folly/memory/Arena.h>
#include <thrift/lib/cpp2/pmr/ArenaResource.h>

namespace {

using apache::thrift::pmr::isArenaResource;
using apache::thrift::pmr::SysArenaResource;

TEST(SysArenaResourceTest, AlignedFromTheArena) {
  folly::SysArena arena;
  SysArenaResource resource{arena};
  for (std::size_t alignment : {1, 16, 64, 4096}) {
    for (std::size_t bytes : {1, 100, 5000}) {
      const std::size_t used = arena.bytesUsed();
      void* p = resource.allocate(bytes, alignment);
      EXPECT_EQ(reinterpret_cast<std::uintptr_t>(p) % alignment, 0);
      EXPECT_GE(arena.bytesUsed() - used, bytes);
      std::memset(p, 1, bytes);
    }
  }
}

TEST(SysArenaResourceTest, AlignedFromAnArenaWithASmallerMaxAlign) {
  for (std::size_t alignment : {2, 8, 16}) {
    folly::SysArena arena{
        folly::SysArena::kDefaultMinBlockSize,
        folly::SysArena::kNoSizeLimit,
        /* maxAlign */ 1};
    SysArenaResource resource{arena};
    // Leaves the arena at an odd address.
    (void)resource.allocate(1, 1);
    void* p = resource.allocate(24, alignment);
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(p) % alignment, 0);
    std::memset(p, 1, 24);
  }
}

TEST(SysArenaResourceTest, ZeroBytesGiveDistinctPointers) {
  folly::SysArena arena;
  SysArenaResource resource{arena};
  void* a = resource.allocate(0, 1);
  void* b = resource.allocate(0, 1);
  EXPECT_NE(a, nullptr);
  EXPECT_NE(b, nullptr);
  EXPECT_NE(a, b);
}

TEST(SysArenaResourceTest, PaddingOverflowThrowsBadAlloc) {
  folly::SysArena arena;
  SysArenaResource resource{arena};
  constexpr std::size_t kMax = std::numeric_limits<std::size_t>::max();
  for (std::size_t alignment : {64, 4096}) {
    EXPECT_THROW(
        (void)resource.allocate(kMax - alignment + 2, alignment),
        std::bad_alloc);
  }
}

TEST(SysArenaResourceTest, DeallocateDoesNothing) {
  folly::SysArena arena;
  SysArenaResource resource{arena};
  void* p = resource.allocate(64);
  const std::size_t used = arena.bytesUsed();
  const std::size_t total = arena.totalSize();
  resource.deallocate(p, 64);
  EXPECT_EQ(arena.bytesUsed(), used);
  EXPECT_EQ(arena.totalSize(), total);
  EXPECT_NE(resource.allocate(64), p);
}

TEST(SysArenaResourceTest, EqualOnlyToItself) {
  folly::SysArena arena;
  SysArenaResource a{arena};
  SysArenaResource b{arena};
  std::pmr::monotonic_buffer_resource monotonic;
  EXPECT_TRUE(a.is_equal(a));
  EXPECT_FALSE(a == b);
  EXPECT_FALSE(a.is_equal(monotonic));
}

TEST(SysArenaResourceTest, IsAnArena) {
  folly::SysArena arena;
  SysArenaResource resource{arena};
  EXPECT_TRUE(isArenaResource(resource));
  EXPECT_TRUE(isArenaResource(std::pmr::polymorphic_allocator<>{&resource}));
}

TEST(SysArenaResourceTest, ContainersAllocateFromTheArena) {
  folly::SysArena arena;
  SysArenaResource resource{arena};
  std::vector<std::string> expected;
  std::size_t chars = 0;
  for (int i = 0; i < 100; ++i) {
    expected.push_back(
        "a string too long for the small string buffer " + std::to_string(i));
    chars += expected.back().size();
  }
  std::pmr::vector<std::pmr::string> strings{&resource};
  strings.reserve(expected.size());
  const std::size_t used = arena.bytesUsed();
  for (const std::string& s : expected) {
    strings.emplace_back(s);
  }
  EXPECT_EQ(std::vector<std::string>(strings.begin(), strings.end()), expected);
  EXPECT_GE(arena.bytesUsed() - used, chars);
}

} // namespace

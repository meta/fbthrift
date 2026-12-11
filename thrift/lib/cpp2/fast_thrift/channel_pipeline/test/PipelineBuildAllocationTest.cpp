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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBuildShapes.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/ScopeGuard.h>
#include <folly/io/async/EventBase.h>
#include <folly/memory/MallctlHelper.h>
#include <folly/memory/Malloc.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

// Returns the sum of two arena counters after an epoch write refreshes them.
std::uint64_t getArenaCounterSum(
    const std::string& smallCounter, const std::string& largeCounter) {
  folly::mallctlWrite<std::uint64_t>("epoch", 1);
  std::uint64_t small = 0;
  std::uint64_t large = 0;
  folly::mallctlRead(smallCounter.c_str(), &small);
  folly::mallctlRead(largeCounter.c_str(), &large);
  return small + large;
}

// Returns how many heap allocations f makes. While f runs, the thread takes
// memory from a new jemalloc arena with no thread cache, so the arena's
// counters see every allocation. Nothing here allocates between the reads.
//
// f must free every allocation it makes. The thread gets its arena and cache
// back, also when f throws. The new arena is destroyed only if it holds no
// allocation; otherwise the test fails and the arena stays.
template <typename F>
std::uint64_t allocationsDuring(const F& f) {
  unsigned arena = 0;
  folly::mallctlRead("arenas.create", &arena);
  const std::string prefix = "stats.arenas." + std::to_string(arena);
  const std::string smallCount = prefix + ".small.nmalloc";
  const std::string largeCount = prefix + ".large.nmalloc";
  const std::string smallFrees = prefix + ".small.ndalloc";
  const std::string largeFrees = prefix + ".large.ndalloc";
  const std::string destroyArena =
      "arena." + std::to_string(arena) + ".destroy";

  unsigned previousArena = 0;
  folly::mallctlReadWrite("thread.arena", &previousArena, arena);
  bool previousCacheEnabled = false;
  folly::mallctlReadWrite(
      "thread.tcache.enabled", &previousCacheEnabled, false);
  SCOPE_EXIT {
    folly::mallctlWrite("thread.tcache.enabled", previousCacheEnabled);
    folly::mallctlWrite("thread.arena", previousArena);
    // A destroyed arena discards the blocks that it still holds, and a later
    // free of such a block would touch freed memory.
    if (getArenaCounterSum(smallFrees, largeFrees) ==
        getArenaCounterSum(smallCount, largeCount)) {
      folly::mallctlCall(destroyArena.c_str());
    } else {
      ADD_FAILURE() << "f left allocations in the counting arena";
    }
  };

  const std::uint64_t before = getArenaCounterSum(smallCount, largeCount);
  f();
  return getArenaCounterSum(smallCount, largeCount) - before;
}

// Each test builds and destroys its pipeline once before it counts, so that
// one-time allocations, such as a function-local static, stay out of the
// count. The counts come from a mode/opt run, and a change that moves a count
// updates its pin.
class PipelineBuildAllocationTest : public Test {
 protected:
  PipelineBuildAllocationTest() {
    // GTEST_SKIP() returns, and a constructor cannot return a value, so the
    // skip runs in a lambda. gtest runs no test body after a skip in the
    // constructor.
    [] {
      if (!folly::usingJEMalloc()) {
        GTEST_SKIP() << "The counts come from jemalloc's arena statistics.";
      }
    }();
  }

  template <typename F>
  std::uint64_t warmAllocationsDuring(const F& buildAndDestroy) {
    buildAndDestroy();
    return allocationsDuring(buildAndDestroy);
  }

  folly::EventBase evb_;
  StaticHeadHandler staticHead_;
  StaticTailHandler staticTail_;
  MockHeadHandler head_;
  MockTailHandler tail_;
  TestAllocator allocator_;
};

TEST_F(PipelineBuildAllocationTest, StaticErasedRunBuildAllocations) {
  const std::vector<std::function<detail::ErasedStaticHandler()>> factories =
      detail::build_shapes::makeForwardingFactories(8);

  const std::uint64_t allocations = warmAllocationsDuring([&] {
    auto pipeline = detail::build_shapes::buildErasedRun(
        evb_, staticHead_, staticTail_, allocator_, factories);
  });

  EXPECT_THAT(allocations, Eq(14u));
}

TEST_F(PipelineBuildAllocationTest, StaticThriftShapedBuildAllocations) {
  const std::vector<std::function<detail::ErasedStaticHandler()>> factories =
      detail::build_shapes::makeThriftShapeFactories();

  const std::uint64_t allocations = warmAllocationsDuring([&] {
    auto pipeline = detail::build_shapes::buildThriftShape(
        evb_, staticHead_, staticTail_, allocator_, factories);
  });

  EXPECT_THAT(allocations, Eq(11u));
}

TEST_F(PipelineBuildAllocationTest, DynamicArgumentHandlersBuildAllocations) {
  const std::uint64_t allocations = warmAllocationsDuring([&] {
    auto pipeline = detail::build_shapes::buildDynamicWithArguments(
        evb_, head_, tail_, allocator_, 2);
  });

  EXPECT_THAT(allocations, Eq(5u));
}

TEST_F(PipelineBuildAllocationTest, DynamicHeapStatesBuildAllocations) {
  const std::uint64_t allocations = warmAllocationsDuring([&] {
    auto pipeline = detail::build_shapes::buildDynamicWithHeapStates(
        evb_, head_, tail_, allocator_, 1);
  });

  EXPECT_THAT(allocations, Eq(19u));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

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

#include <thrift/lib/cpp2/pmr/SynchronizedMonotonicBufferResource.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory_resource>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/pmr/ArenaResource.h>

namespace apache::thrift::pmr::detail {

struct SynchronizedMonotonicBufferResourceTestPeer {
  static UpstreamForTesting upstream(std::pmr::memory_resource* resource) {
    return UpstreamForTesting{resource};
  }
};

} // namespace apache::thrift::pmr::detail

namespace {

using apache::thrift::pmr::isArenaResource;
using Resource = apache::thrift::pmr::SynchronizedMonotonicBufferResource;

apache::thrift::pmr::detail::UpstreamForTesting from(
    std::pmr::memory_resource* upstream) {
  return apache::thrift::pmr::detail::
      SynchronizedMonotonicBufferResourceTestPeer::upstream(upstream);
}

// A thread-safe upstream resource that checks every deallocation against its
// allocation.
class CheckingResource final : public std::pmr::memory_resource {
 public:
  ~CheckingResource() override { EXPECT_EQ(outstanding(), 0); }

  std::size_t allocations() const {
    std::lock_guard lock{mutex_};
    return allocations_;
  }

  std::size_t outstanding() const {
    std::lock_guard lock{mutex_};
    return blocks_.size();
  }

  bool owns(const void* p, std::size_t bytes) const {
    std::lock_guard lock{mutex_};
    const auto* begin = static_cast<const char*>(p);
    auto it = blocks_.upper_bound(begin);
    if (it == blocks_.begin()) {
      return false;
    }
    --it;
    return begin + bytes <= it->first + it->second;
  }

 private:
  void* do_allocate(std::size_t bytes, std::size_t alignment) override {
    std::lock_guard lock{mutex_};
    ++allocations_;
    void* p = std::pmr::new_delete_resource()->allocate(bytes, alignment);
    blocks_.emplace(static_cast<const char*>(p), bytes);
    return p;
  }

  void do_deallocate(
      void* p, std::size_t bytes, std::size_t alignment) override {
    {
      std::lock_guard lock{mutex_};
      auto it = blocks_.find(static_cast<const char*>(p));
      ASSERT_NE(it, blocks_.end()) << "deallocating an unknown block";
      EXPECT_EQ(it->second, bytes);
      blocks_.erase(it);
    }
    std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
  }

  bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }

  mutable std::mutex mutex_;
  std::map<const char*, std::size_t> blocks_;
  std::size_t allocations_ = 0;
};

struct Allocation {
  unsigned char* p;
  std::size_t bytes;
  unsigned char fill;
};

Allocation allocateAndFill(
    std::pmr::memory_resource& resource,
    std::size_t bytes,
    std::size_t alignment,
    unsigned char fill) {
  auto* p = static_cast<unsigned char*>(resource.allocate(bytes, alignment));
  std::memset(p, fill, bytes);
  return {p, bytes, fill};
}

void expectIntactAndDisjoint(std::vector<Allocation> allocations) {
  for (const Allocation& a : allocations) {
    EXPECT_TRUE(std::all_of(a.p, a.p + a.bytes, [&](unsigned char c) {
      return c == a.fill;
    }));
  }
  std::sort(
      allocations.begin(),
      allocations.end(),
      [](const Allocation& a, const Allocation& b) { return a.p < b.p; });
  for (std::size_t i = 1; i < allocations.size(); ++i) {
    EXPECT_LE(
        allocations[i - 1].p + allocations[i - 1].bytes, allocations[i].p);
  }
}

TEST(SynchronizedMonotonicBufferResourceTest, AlignedAndDisjoint) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  std::vector<Allocation> allocations;
  unsigned char fill = 0;
  for (std::size_t alignment = 1; alignment <= 4096; alignment *= 2) {
    for (std::size_t bytes : {1, 7, 24, 100, 3000}) {
      // Misaligns the next allocation.
      allocations.push_back(allocateAndFill(resource, 1, 1, ++fill));
      const Allocation a = allocateAndFill(resource, bytes, alignment, ++fill);
      EXPECT_EQ(reinterpret_cast<std::uintptr_t>(a.p) % alignment, 0);
      EXPECT_TRUE(upstream.owns(a.p, bytes));
      allocations.push_back(a);
    }
  }
  expectIntactAndDisjoint(allocations);
}

TEST(SynchronizedMonotonicBufferResourceTest, DeallocateDoesNothing) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  void* p = resource.allocate(64);
  resource.deallocate(p, 64);
  EXPECT_NE(resource.allocate(64), p);
  EXPECT_EQ(upstream.allocations(), 1);
  EXPECT_EQ(upstream.outstanding(), 1);
}

TEST(SynchronizedMonotonicBufferResourceTest, EqualOnlyToItself) {
  Resource a;
  Resource b;
  std::pmr::monotonic_buffer_resource monotonic;
  EXPECT_TRUE(a == a);
  EXPECT_FALSE(a == b);
  EXPECT_FALSE(a.is_equal(monotonic));
  EXPECT_FALSE(monotonic.is_equal(a));
}

TEST(SynchronizedMonotonicBufferResourceTest, IsAnArena) {
  Resource resource;
  EXPECT_TRUE(isArenaResource(resource));
  EXPECT_TRUE(isArenaResource(std::pmr::polymorphic_allocator<>{&resource}));
}

TEST(SynchronizedMonotonicBufferResourceTest, UsesTheDefaultResource) {
  CheckingResource upstream;
  alignas(std::max_align_t) std::byte buffer[64];
  std::pmr::memory_resource* previous =
      std::pmr::set_default_resource(&upstream);
  // As of construction, not of allocation.
  Resource plain;
  Resource sized{4096};
  Resource buffered{buffer, sizeof(buffer)};
  std::pmr::set_default_resource(previous);
  EXPECT_TRUE(upstream.owns(plain.allocate(64), 64));
  EXPECT_TRUE(upstream.owns(sized.allocate(64), 64));
  EXPECT_TRUE(upstream.owns(buffered.allocate(128), 128));
}

TEST(SynchronizedMonotonicBufferResourceTest, BufferComesFirst) {
  CheckingResource upstream;
  alignas(std::max_align_t) std::byte buffer[4096];
  Resource resource{buffer, sizeof(buffer), from(&upstream)};
  void* p = resource.allocate(64);
  EXPECT_TRUE(p >= buffer && p < buffer + sizeof(buffer));
  EXPECT_EQ(upstream.allocations(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, ReleaseReturnsEverything) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  for (std::size_t i = 0; i < 100; ++i) {
    (void)resource.allocate(1000);
  }
  EXPECT_GT(upstream.outstanding(), 0);
  resource.release();
  EXPECT_EQ(upstream.outstanding(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, ConcurrentAllocations) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  constexpr std::size_t kThreads = 16;
  std::vector<std::vector<Allocation>> allocations(kThreads);
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (std::size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (std::size_t i = 0; i < 1000; ++i) {
        allocations[t].push_back(allocateAndFill(
            resource, 1 + i * 7 % 300, 8, static_cast<unsigned char>(t + 1)));
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<Allocation> all;
  for (const auto& perThread : allocations) {
    all.insert(all.end(), perThread.begin(), perThread.end());
  }
  expectIntactAndDisjoint(all);
}

TEST(SynchronizedMonotonicBufferResourceTest, ContainersOnManyThreads) {
  Resource resource;
  std::pmr::vector<std::pmr::string> strings{&resource};
  std::mutex mutex;
  constexpr std::size_t kThreads = 16;
  constexpr std::size_t kStrings = 500;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (std::size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (std::size_t i = 0; i < kStrings; ++i) {
        std::pmr::string s{
            "a string too long for the small string buffer ", &resource};
        s += std::to_string(t * kStrings + i);
        std::lock_guard lock{mutex};
        strings.push_back(std::move(s));
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<std::string> expected;
  expected.reserve(kThreads * kStrings);
  for (std::size_t i = 0; i < kThreads * kStrings; ++i) {
    expected.push_back(
        "a string too long for the small string buffer " + std::to_string(i));
  }
  std::vector<std::string> actual(strings.begin(), strings.end());
  std::sort(expected.begin(), expected.end());
  std::sort(actual.begin(), actual.end());
  EXPECT_EQ(actual, expected);
}

} // namespace

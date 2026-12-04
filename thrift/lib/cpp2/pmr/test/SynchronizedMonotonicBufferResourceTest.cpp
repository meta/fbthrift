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
#include <latch>
#include <limits>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <new>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <folly/Portability.h>
#include <folly/memory/SanitizeAddress.h>
#include <folly/synchronization/Baton.h>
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

constexpr std::size_t kMaxAlign = alignof(std::max_align_t);

// A thread-safe upstream resource that checks every deallocation against its
// allocation.
class CheckingResource final : public std::pmr::memory_resource {
 public:
  explicit CheckingResource(
      std::pmr::memory_resource* upstream = std::pmr::new_delete_resource())
      : upstream_{upstream} {}

  ~CheckingResource() override { EXPECT_EQ(outstanding(), 0); }

  std::size_t allocations() const {
    std::lock_guard lock{mutex_};
    return sizes_.size();
  }

  std::vector<std::size_t> sizes() const {
    std::lock_guard lock{mutex_};
    return sizes_;
  }

  std::size_t outstanding() const {
    std::lock_guard lock{mutex_};
    return blocks_.size();
  }

  std::size_t outstandingBytes() const {
    std::lock_guard lock{mutex_};
    std::size_t bytes = 0;
    for (const auto& [_, block] : blocks_) {
      bytes += block.bytes;
    }
    return bytes;
  }

  bool owns(const void* p, std::size_t bytes) const {
    std::lock_guard lock{mutex_};
    const auto* begin = static_cast<const char*>(p);
    auto it = blocks_.upper_bound(begin);
    if (it == blocks_.begin()) {
      return false;
    }
    --it;
    return begin + bytes <= it->first + it->second.bytes;
  }

  // The nth allocation request from now throws std::bad_alloc.
  void failRequest(std::size_t n) {
    std::lock_guard lock{mutex_};
    failAt_ = sizes_.size() + n;
  }

 private:
  struct Block {
    std::size_t bytes;
    std::size_t alignment;
  };

  // ASAN reports allocation-size-too-big for larger requests instead of
  // throwing.
  static constexpr std::size_t kMaxRequest = std::size_t{1} << 40;

  void* do_allocate(std::size_t bytes, std::size_t alignment) override {
    std::lock_guard lock{mutex_};
    sizes_.push_back(bytes);
    if (sizes_.size() == failAt_ || bytes > kMaxRequest) {
      throw std::bad_alloc();
    }
    void* p = upstream_->allocate(bytes, alignment);
    blocks_.emplace(static_cast<const char*>(p), Block{bytes, alignment});
    return p;
  }

  void do_deallocate(
      void* p, std::size_t bytes, std::size_t alignment) override {
    {
      std::lock_guard lock{mutex_};
      auto it = blocks_.find(static_cast<const char*>(p));
      if (it == blocks_.end()) {
        ADD_FAILURE() << "deallocating an unknown block";
        return;
      }
      EXPECT_EQ(it->second.bytes, bytes);
      EXPECT_EQ(it->second.alignment, alignment);
      blocks_.erase(it);
    }
    upstream_->deallocate(p, bytes, alignment);
  }

  bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }

  std::pmr::memory_resource* const upstream_;
  mutable std::mutex mutex_;
  std::map<const char*, Block> blocks_;
  std::vector<std::size_t> sizes_;
  std::size_t failAt_ = 0;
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

std::size_t randomAlignment(std::mt19937& rng) {
  return std::size_t{1} << std::uniform_int_distribution<int>{0, 8}(rng);
}

// Allows for each block's footer and, in a thread's first block, the thread's
// position.
void expectBlocks(
    const std::vector<std::size_t>& requests,
    const std::vector<std::size_t>& payloads) {
  ASSERT_EQ(requests.size(), payloads.size());
  for (std::size_t i = 0; i < requests.size(); ++i) {
    EXPECT_GE(requests[i], payloads[i]) << i;
    EXPECT_LT(requests[i], payloads[i] + 128) << i;
  }
}

TEST(SynchronizedMonotonicBufferResourceTest, AlignedAndDisjoint) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  std::vector<Allocation> allocations;
  unsigned char fill = 0;
  for (std::size_t alignment = 1; alignment <= 65536; alignment *= 2) {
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

TEST(SynchronizedMonotonicBufferResourceTest, ZeroBytesGiveDistinctPointers) {
  Resource resource;
  void* a = resource.allocate(0, 1);
  void* b = resource.allocate(0, 1);
  EXPECT_NE(a, nullptr);
  EXPECT_NE(b, nullptr);
  EXPECT_NE(a, b);
}

TEST(SynchronizedMonotonicBufferResourceTest, DeallocateDoesNothing) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  void* p = resource.allocate(64);
  const std::size_t bytes = upstream.outstandingBytes();
  resource.deallocate(p, 64);
  EXPECT_NE(resource.allocate(64), p);
  EXPECT_EQ(upstream.allocations(), 1);
  EXPECT_EQ(upstream.outstandingBytes(), bytes);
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
  alignas(kMaxAlign) std::byte buffer[4096];
  Resource resource{buffer, sizeof(buffer), from(&upstream)};
  const auto inBuffer = [&](const void* p) {
    return p >= buffer && p < buffer + sizeof(buffer);
  };
  // The thread's position takes the start of the buffer.
  std::size_t inBufferCount = 0;
  void* p = nullptr;
  while (inBuffer(p = resource.allocate(64))) {
    ++inBufferCount;
    EXPECT_EQ(upstream.allocations(), 0);
  }
  EXPECT_EQ(inBufferCount, sizeof(buffer) / 64 - 1);
  EXPECT_TRUE(upstream.owns(p, 64));
  EXPECT_EQ(upstream.allocations(), 1);
}

TEST(SynchronizedMonotonicBufferResourceTest, BufferIsReusedAfterRelease) {
  CheckingResource upstream;
  alignas(kMaxAlign) std::byte buffer[1024];
  Resource resource{buffer, sizeof(buffer), from(&upstream)};
  void* first = resource.allocate(900);
  EXPECT_TRUE(first >= buffer && first < buffer + sizeof(buffer));
  (void)resource.allocate(900);
  EXPECT_EQ(upstream.outstanding(), 1);
  resource.release();
  EXPECT_EQ(upstream.outstanding(), 0);
  EXPECT_EQ(resource.allocate(900), first);
  EXPECT_EQ(upstream.outstanding(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, BufferGoesToOneThread) {
  CheckingResource upstream;
  alignas(kMaxAlign) std::byte buffer[4096];
  Resource resource{buffer, sizeof(buffer), from(&upstream)};
  void* mine = resource.allocate(64);
  EXPECT_TRUE(mine >= buffer && mine < buffer + sizeof(buffer));
  void* other = nullptr;
  std::thread{[&] { other = resource.allocate(64); }}.join();
  EXPECT_TRUE(upstream.owns(other, 64));
}

TEST(SynchronizedMonotonicBufferResourceTest, BlocksGrowUpToACap) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  constexpr std::size_t kTotal = std::size_t{16} << 20;
  for (std::size_t allocated = 0; allocated < kTotal; allocated += 16) {
    (void)resource.allocate(16);
  }
  const std::vector<std::size_t> sizes = upstream.sizes();
  // 1 KiB to 512 KiB, then 1 MiB blocks with room for 16 MiB.
  EXPECT_EQ(sizes.size(), 10 + 16);
  std::vector<std::size_t> payloads;
  for (std::size_t size = 1024; payloads.size() < sizes.size(); size *= 2) {
    payloads.push_back(std::min(size, std::size_t{1} << 20));
  }
  expectBlocks(sizes, payloads);
}

TEST(SynchronizedMonotonicBufferResourceTest, FirstBlockHoldsTheInitialSize) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  for (std::size_t allocated = 0; allocated < 1024; allocated += 16) {
    (void)resource.allocate(16);
  }
  EXPECT_EQ(upstream.allocations(), 1);
  (void)resource.allocate(16);
  EXPECT_EQ(upstream.allocations(), 2);
}

TEST(SynchronizedMonotonicBufferResourceTest, InitialSizeIsTheFirstBlock) {
  CheckingResource upstream;
  Resource resource{8192, from(&upstream)};
  (void)resource.allocate(8192);
  Resource capped{std::size_t{64} << 20, from(&upstream)};
  (void)capped.allocate(16);
  expectBlocks(upstream.sizes(), {8192, std::size_t{1} << 20});
}

TEST(SynchronizedMonotonicBufferResourceTest, BufferSetsTheNextBlockSize) {
  CheckingResource upstream;
  alignas(kMaxAlign) std::byte buffer[16384];
  Resource resource{buffer, sizeof(buffer), from(&upstream)};
  (void)resource.allocate(sizeof(buffer) - 1024);
  EXPECT_EQ(upstream.allocations(), 0);
  (void)resource.allocate(2048);
  expectBlocks(upstream.sizes(), {2 * sizeof(buffer)});
}

TEST(SynchronizedMonotonicBufferResourceTest, LargeRequestsKeepTheBlock) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  auto* first = static_cast<char*>(resource.allocate(16));
  void* large = resource.allocate(65536);
  // Can't fit in the 1 KiB block, whatever its address.
  void* overAligned = resource.allocate(2048, 8192);
  auto* next = static_cast<char*>(resource.allocate(16));
  EXPECT_EQ(next, first + 16);
  EXPECT_TRUE(upstream.owns(large, 65536));
  EXPECT_EQ(reinterpret_cast<std::uintptr_t>(overAligned) % 8192, 0);
  EXPECT_EQ(upstream.allocations(), 3);
  // Dedicated blocks also double the next block size.
  (void)resource.allocate(1024);
  EXPECT_EQ(upstream.allocations(), 4);
  expectBlocks({upstream.sizes().back()}, {8192});
}

TEST(SynchronizedMonotonicBufferResourceTest, ReleaseInvalidatesEveryThread) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  folly::Baton<> allocated;
  folly::Baton<> released;
  void* before = nullptr;
  void* after = nullptr;
  std::thread other{[&] {
    before = resource.allocate(64);
    allocated.post();
    released.wait();
    after = allocateAndFill(resource, 64, 16, 1).p;
  }};
  allocated.wait();
  (void)resource.allocate(65536);
  (void)resource.allocate(64);
  EXPECT_EQ(upstream.outstanding(), 3);
  resource.release();
  EXPECT_EQ(upstream.outstanding(), 0);
  void* mine = allocateAndFill(resource, 64, 16, 2).p;
  released.post();
  other.join();
  EXPECT_TRUE(upstream.owns(mine, 64));
  EXPECT_TRUE(upstream.owns(after, 64));
  EXPECT_NE(after, before);
  const std::vector<std::size_t> sizes = upstream.sizes();
  EXPECT_EQ(sizes.size(), 5);
  EXPECT_EQ(sizes[3], sizes[0]);
}

TEST(SynchronizedMonotonicBufferResourceTest, NewResourceAtTheSameAddress) {
  CheckingResource upstream;
  alignas(Resource) std::byte storage[sizeof(Resource)];
  auto* first = ::new (storage) Resource{from(&upstream)};
  folly::Baton<> allocated;
  folly::Baton<> replaced;
  void* p = nullptr;
  std::thread other{[&] {
    (void)first->allocate(64);
    allocated.post();
    replaced.wait();
    p = allocateAndFill(
            *std::launder(reinterpret_cast<Resource*>(storage)), 64, 16, 1)
            .p;
  }};
  allocated.wait();
  first->~Resource();
  EXPECT_EQ(upstream.outstanding(), 0);
  auto* second = ::new (storage) Resource{from(&upstream)};
  replaced.post();
  other.join();
  EXPECT_TRUE(upstream.owns(p, 64));
  second->~Resource();
}

TEST(SynchronizedMonotonicBufferResourceTest, ExitedThreadsLeaveTheirMemory) {
  CheckingResource upstream;
  auto resource = std::make_unique<Resource>(from(&upstream));
  constexpr std::size_t kThreads = 8;
  std::vector<std::vector<Allocation>> allocations(kThreads);
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (std::size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937 rng(t);
      for (std::size_t i = 0; i < 1000; ++i) {
        const std::size_t bytes =
            std::uniform_int_distribution<std::size_t>{1, 200}(rng);
        allocations[t].push_back(allocateAndFill(
            *resource,
            bytes,
            randomAlignment(rng),
            static_cast<unsigned char>(t + 1)));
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
  resource.reset();
  EXPECT_EQ(upstream.outstanding(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, ThreadsKeepTheirBlockEverywhere) {
  // The other threads put their positions ahead of this thread's in
  // resources[0].
  CheckingResource upstream;
  constexpr std::size_t kResources = 40;
  std::optional<Resource> resources[kResources];
  for (auto& resource : resources) {
    resource.emplace(from(&upstream));
  }
  char* previous[kResources];
  for (std::size_t i = 0; i < kResources; ++i) {
    previous[i] = static_cast<char*>(resources[i]->allocate(16));
  }
  std::vector<std::thread> others;
  others.reserve(3);
  for (int t = 0; t < 3; ++t) {
    others.emplace_back([&] { (void)resources[0]->allocate(16); });
  }
  for (auto& other : others) {
    other.join();
  }
  for (std::size_t round = 0; round < 10; ++round) {
    for (std::size_t i = 0; i < kResources; ++i) {
      auto* p = static_cast<char*>(resources[i]->allocate(16));
      EXPECT_EQ(p, previous[i] + 16);
      previous[i] = p;
    }
  }
  EXPECT_EQ(upstream.allocations(), kResources + 3);
}

TEST(SynchronizedMonotonicBufferResourceTest, MoreResourcesThanCacheSlots) {
  CheckingResource upstream;
  constexpr std::size_t kResources = 40;
  std::optional<Resource> resources[kResources];
  std::vector<Allocation> allocations[kResources];
  for (auto& resource : resources) {
    resource.emplace(from(&upstream));
  }
  for (std::size_t round = 0; round < 200; ++round) {
    if (round == 50) {
      for (std::size_t i : {1, 4, 35}) {
        resources[i].reset();
        allocations[i].clear();
        resources[i].emplace(from(&upstream));
      }
    }
    for (std::size_t i = 0; i < kResources; ++i) {
      allocations[i].push_back(allocateAndFill(
          *resources[i], 48, 8, static_cast<unsigned char>(i + 1)));
    }
  }
  std::vector<Allocation> all;
  for (const auto& perResource : allocations) {
    all.insert(all.end(), perResource.begin(), perResource.end());
  }
  expectIntactAndDisjoint(all);
  for (auto& resource : resources) {
    resource.reset();
  }
  EXPECT_EQ(upstream.outstanding(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, UpstreamIsAnotherResource) {
  CheckingResource upstream;
  Resource inner{from(&upstream)};
  Resource outer{from(&inner)};
  std::vector<Allocation> allocations;
  for (std::size_t i = 0; i < 500; ++i) {
    allocations.push_back(allocateAndFill(outer, 100, 8, 1));
    allocations.push_back(allocateAndFill(inner, 100, 8, 2));
  }
  expectIntactAndDisjoint(allocations);
  for (const Allocation& a : allocations) {
    EXPECT_TRUE(upstream.owns(a.p, a.bytes));
  }
}

TEST(SynchronizedMonotonicBufferResourceTest, UpstreamEvictsTheCaller) {
  // Every upstream request passes through 32 resources, more than the cache
  // holds.
  CheckingResource base;
  std::optional<Resource> chain[32];
  std::pmr::memory_resource* upstream = &base;
  for (auto& resource : chain) {
    upstream = &resource.emplace(from(upstream));
  }
  CheckingResource recorder{upstream};
  Resource outer{from(&recorder)};
  std::vector<Allocation> allocations;
  for (std::size_t allocated = 0; allocated < 65536; allocated += 16) {
    allocations.push_back(allocateAndFill(outer, 16, 16, 1));
  }
  expectIntactAndDisjoint(allocations);
  for (const Allocation& a : allocations) {
    EXPECT_TRUE(recorder.owns(a.p, a.bytes));
  }
  const std::vector<std::size_t> sizes = recorder.sizes();
  std::vector<std::size_t> doubling;
  for (std::size_t size = 1024; doubling.size() < sizes.size(); size *= 2) {
    doubling.push_back(size);
  }
  expectBlocks(sizes, doubling);
  // Each block's allocations are contiguous.
  std::size_t breaks = 0;
  for (std::size_t i = 1; i < allocations.size(); ++i) {
    breaks += allocations[i].p != allocations[i - 1].p + 16;
  }
  EXPECT_EQ(breaks, sizes.size() - 1);
}

TEST(SynchronizedMonotonicBufferResourceTest, UpstreamFailures) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  std::vector<Allocation> allocations;
  upstream.failRequest(3);
  std::size_t failures = 0;
  for (std::size_t i = 0; i < 1000; ++i) {
    try {
      allocations.push_back(allocateAndFill(
          resource, 100, 8, static_cast<unsigned char>(i % 251)));
    } catch (const std::bad_alloc&) {
      ++failures;
    }
  }
  EXPECT_EQ(failures, 1);

  expectIntactAndDisjoint(allocations);
  resource.release();
  EXPECT_EQ(upstream.outstanding(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, UpstreamFailureKeepsTheBlock) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  auto* first = static_cast<char*>(resource.allocate(16));
  upstream.failRequest(1);
  EXPECT_THROW((void)resource.allocate(65536), std::bad_alloc);
  EXPECT_EQ(resource.allocate(16), first + 16);
}

TEST(SynchronizedMonotonicBufferResourceTest, HugeRequestsThrowBadAlloc) {
  CheckingResource upstream;
  Resource resource{from(&upstream)};
  constexpr std::size_t kMax = std::numeric_limits<std::size_t>::max();
  for (std::size_t alignment : {1, 16, 64, 4096}) {
    for (std::size_t k = 0; k <= 64; ++k) {
      EXPECT_THROW(
          (void)resource.allocate(kMax - k, alignment), std::bad_alloc);
    }
    EXPECT_THROW((void)resource.allocate(kMax / 2, alignment), std::bad_alloc);
  }
  // Only the thread's first block, which the next allocation uses.
  EXPECT_EQ(upstream.outstanding(), 1);
  const std::size_t requests = upstream.allocations();
  EXPECT_NE(resource.allocate(16), nullptr);
  EXPECT_EQ(upstream.outstanding(), 1);
  EXPECT_EQ(upstream.allocations(), requests);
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
  for (const auto& s : strings) {
    EXPECT_EQ(s.get_allocator().resource(), &resource);
  }
}

TEST(SynchronizedMonotonicBufferResourceTest, PoisonsFreeMemory) {
  if (!folly::kIsSanitizeAddress) {
    GTEST_SKIP() << "ASAN only";
  }
  Resource resource;
  auto* p = static_cast<char*>(resource.allocate(24, 8));
  EXPECT_EQ(folly::asan_region_is_poisoned(p, 24), nullptr);
  EXPECT_TRUE(folly::asan_address_is_poisoned(p + 24));
  auto* q = static_cast<char*>(resource.allocate(24, 8));
  EXPECT_EQ(q, p + 24);
  EXPECT_EQ(folly::asan_region_is_poisoned(q, 24), nullptr);
}

TEST(SynchronizedMonotonicBufferResourceTest, UnpoisonsTheBufferForReuse) {
  if (!folly::kIsSanitizeAddress) {
    GTEST_SKIP() << "ASAN only";
  }
  alignas(kMaxAlign) std::byte buffer[1024];
  std::optional<Resource> resource{std::in_place, buffer, sizeof(buffer)};
  void* p = resource->allocate(512);
  // As a skipped container destructor may leave it.
  folly::asan_poison_memory_region(p, 512);
  resource->release();
  EXPECT_EQ(folly::asan_region_is_poisoned(buffer, sizeof(buffer)), nullptr);
  void* q = resource->allocate(512);
  EXPECT_EQ(q, p);
  std::memset(q, 0, 512);
  folly::asan_poison_memory_region(q, 512);
  resource.reset();
  EXPECT_EQ(folly::asan_region_is_poisoned(buffer, sizeof(buffer)), nullptr);
}

TEST(SynchronizedMonotonicBufferResourceTest, UnpoisonsBlocksForUpstream) {
  if (!folly::kIsSanitizeAddress) {
    GTEST_SKIP() << "ASAN only";
  }
  // A pool hands a returned block out again without going through malloc.
  std::pmr::unsynchronized_pool_resource pool;
  void* block = nullptr;
  std::size_t size = 0;
  {
    CheckingResource recorder{&pool};
    Resource resource{from(&recorder)};
    block = resource.allocate(16);
    ASSERT_EQ(recorder.sizes().size(), 1);
    size = recorder.sizes()[0];
  }
  auto* again = static_cast<std::byte*>(pool.allocate(size, kMaxAlign));
  ASSERT_TRUE(block >= again && block < again + size);
  std::memset(again, 0, size);
  pool.deallocate(again, size, kMaxAlign);
}

TEST(SynchronizedMonotonicBufferResourceTest, StressSharedResource) {
  CheckingResource upstream;
  // Fits any first allocation, so the claiming thread's first allocation is
  // in the buffer.
  constexpr std::size_t kBufferSize = 65536;
  const auto buffer = std::make_unique<std::byte[]>(kBufferSize);
  Resource resource{buffer.get(), kBufferSize, from(&upstream)};
  const auto inBuffer = [&](const void* p) {
    return p >= buffer.get() && p < buffer.get() + kBufferSize;
  };
  constexpr std::size_t kThreads = 64;
  for (std::size_t round = 0; round < 3; ++round) {
    std::vector<std::vector<Allocation>> allocations(kThreads);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    // So that the threads' first allocations race for the buffer.
    std::latch start{kThreads};
    for (std::size_t t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        std::mt19937 rng(round * kThreads + t);
        start.arrive_and_wait();
        for (std::size_t i = 0; i < 1000; ++i) {
          const std::size_t bytes = i % 100 == 0
              ? 8192
              : std::uniform_int_distribution<std::size_t>{1, 512}(rng);
          allocations[t].push_back(allocateAndFill(
              resource,
              bytes,
              randomAlignment(rng),
              static_cast<unsigned char>(t + 1)));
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
    std::size_t claimants = 0;
    for (const auto& perThread : allocations) {
      const bool claimed = inBuffer(perThread.front().p);
      claimants += claimed;
      for (const Allocation& a : perThread) {
        EXPECT_TRUE(inBuffer(a.p) ? claimed : upstream.owns(a.p, a.bytes));
      }
    }
    EXPECT_EQ(claimants, 1);
    resource.release();
    EXPECT_EQ(upstream.outstanding(), 0);
  }
}

TEST(SynchronizedMonotonicBufferResourceTest, StressPerCallResources) {
  CheckingResource upstream;
  constexpr std::size_t kThreads = 32;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (std::size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937 rng(t);
      for (std::size_t call = 0; call < 200; ++call) {
        Resource resource{from(&upstream)};
        std::vector<Allocation> allocations;
        for (std::size_t i = 0; i < 50; ++i) {
          const std::size_t bytes =
              std::uniform_int_distribution<std::size_t>{1, 2048}(rng);
          allocations.push_back(allocateAndFill(
              resource,
              bytes,
              randomAlignment(rng),
              static_cast<unsigned char>(call % 251)));
        }
        expectIntactAndDisjoint(std::move(allocations));
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(upstream.outstanding(), 0);
}

TEST(SynchronizedMonotonicBufferResourceTest, StressFanOutPerCall) {
  // A coroutine handler that fans out to several threads and finishes on
  // another.
  CheckingResource upstream;
  constexpr std::size_t kThreads = 4;
  for (std::size_t call = 0; call < 100; ++call) {
    auto resource = std::make_unique<Resource>(from(&upstream));
    std::vector<std::vector<Allocation>> allocations(kThreads);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (std::size_t t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        for (std::size_t i = 0; i < 100; ++i) {
          allocations[t].push_back(allocateAndFill(
              *resource,
              1 + i * 7 % 300,
              8,
              static_cast<unsigned char>(t + 1)));
        }
      });
    }
    for (auto& thread : threads) {
      thread.join();
    }
    std::thread{[&] {
      std::vector<Allocation> all;
      for (const auto& perThread : allocations) {
        all.insert(all.end(), perThread.begin(), perThread.end());
      }
      expectIntactAndDisjoint(all);
      resource.reset();
    }}.join();
  }
  EXPECT_EQ(upstream.outstanding(), 0);
}

} // namespace

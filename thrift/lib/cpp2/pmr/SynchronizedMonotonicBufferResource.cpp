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
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <type_traits>

#include <folly/CPortability.h>
#include <folly/Likely.h>
#include <folly/lang/Align.h>
#include <folly/lang/CheckedMath.h>
#include <folly/lang/Exception.h>
#include <folly/lang/SafeAssert.h>
#include <folly/memory/SanitizeAddress.h>

#if FOLLY_HAS_MEMORY_RESOURCE

namespace apache::thrift::pmr {

namespace detail {

constexpr std::size_t kChunkAlign = alignof(std::max_align_t);

// At the end of each upstream block, so the block's start keeps the upstream
// alignment.
struct alignas(kChunkAlign) MonotonicChunk {
  MonotonicChunk* next;
  void* base;
  std::size_t size;
  std::size_t alignment;
};

// Stored at the start of the thread's first block. Only that thread touches
// cur, end and nextSpan. Addresses are integers so that no address past a
// block is ever formed.
struct ThreadPosition {
  std::uintptr_t cur;
  std::uintptr_t end;
  std::size_t nextSpan;
  std::uint64_t thread;
  ThreadPosition* next;
};

} // namespace detail

namespace {

using detail::kChunkAlign;
using detail::MonotonicChunk;
using detail::ThreadPosition;

constexpr std::size_t kDefaultInitialSpan = 1024;
constexpr std::size_t kMinSpan = 64;
constexpr std::size_t kMaxSpan = std::size_t{1} << 20;

struct Slot {
  std::uint64_t id;
  ThreadPosition* position;
};

constexpr std::size_t kSlots = 4;

struct ThreadCache {
  // Most recently used first.
  Slot slots[kSlots];
  std::uint64_t nextId;
  std::uint64_t idLimit;
  // Never reused, unlike thread ids and the addresses of thread-locals.
  std::uint64_t thread;
};

// Access needs no guard, and thread exit has nothing to free: positions and
// blocks belong to their resource.
static_assert(std::is_trivially_destructible_v<ThreadCache>);
constinit thread_local ThreadCache tCache{};

// Ids are taken in blocks, so constructing a resource rarely does an atomic
// read-modify-write. 0 means no id.
constexpr std::uint64_t kIdBlockSize = 1024;
constinit std::atomic<std::uint64_t> gNextIdBlock{1};

std::uint64_t newId() noexcept {
  ThreadCache& cache = tCache;
  if (FOLLY_UNLIKELY(cache.nextId == cache.idLimit)) {
    cache.nextId =
        gNextIdBlock.fetch_add(kIdBlockSize, std::memory_order_relaxed);
    cache.idLimit = cache.nextId + kIdBlockSize;
  }
  return cache.nextId++;
}

std::uint64_t currentThread() noexcept {
  ThreadCache& cache = tCache;
  if (FOLLY_UNLIKELY(cache.thread == 0)) {
    cache.thread = newId();
  }
  return cache.thread;
}

std::size_t initialSpanFor(std::size_t initialSize) noexcept {
  return folly::align_ceil(
      std::clamp(initialSize, kMinSpan, kMaxSpan), kChunkAlign);
}

std::size_t grownSpan(std::size_t span) noexcept {
  return std::min(span * 2, kMaxSpan);
}

FOLLY_ALWAYS_INLINE void* bump(
    ThreadPosition& position,
    std::size_t bytes,
    std::size_t alignment) noexcept {
  const std::uintptr_t padding = (0 - position.cur) & (alignment - 1);
  const std::uintptr_t available = position.end - position.cur;
  if (FOLLY_LIKELY(padding <= available && bytes <= available - padding)) {
    const std::uintptr_t addr = position.cur + padding;
    position.cur = addr + bytes;
    // NOLINTNEXTLINE(performance-no-int-to-ptr): bounds are checked as integers
    void* p = reinterpret_cast<void*>(addr);
    folly::asan_unpoison_memory_region(p, bytes);
    return p;
  }
  return nullptr;
}

// Never touch an evicted slot's position: its resource may be destroyed.
void moveToFront(const Slot& slot) noexcept {
  auto& slots = tCache.slots;
  std::size_t i = 0;
  while (i < kSlots - 1 && slots[i].id != slot.id) {
    ++i;
  }
  for (; i > 0; --i) {
    slots[i] = slots[i - 1];
  }
  slots[0] = slot;
}

} // namespace

SynchronizedMonotonicBufferResource::SynchronizedMonotonicBufferResource(
    std::pmr::memory_resource* upstream) noexcept
    : id_{newId()}, upstream_{upstream}, initialSpan_{kDefaultInitialSpan} {}

SynchronizedMonotonicBufferResource::SynchronizedMonotonicBufferResource(
    std::size_t initialSize, std::pmr::memory_resource* upstream) noexcept
    : id_{newId()},
      upstream_{upstream},
      initialSpan_{initialSpanFor(initialSize)} {}

SynchronizedMonotonicBufferResource::SynchronizedMonotonicBufferResource(
    void* buffer,
    std::size_t bufferSize,
    std::pmr::memory_resource* upstream) noexcept
    : id_{newId()},
      upstream_{upstream},
      buffer_{bufferSize == 0 ? nullptr : buffer},
      bufferSize_{buffer == nullptr ? 0 : bufferSize},
      initialSpan_{kDefaultInitialSpan} {}

SynchronizedMonotonicBufferResource::~SynchronizedMonotonicBufferResource() {
  releaseChunks();
}

void SynchronizedMonotonicBufferResource::release() noexcept {
  releaseChunks();
  id_.store(newId(), std::memory_order_relaxed);
}

void* SynchronizedMonotonicBufferResource::do_allocate(
    std::size_t bytes, std::size_t alignment) {
  // Each allocation must be distinct, as with monotonic_buffer_resource.
  bytes = std::max<std::size_t>(bytes, 1);
  const Slot& slot = tCache.slots[0];
  if (FOLLY_LIKELY(slot.id == id_.load(std::memory_order_relaxed))) {
    assert(slot.position != nullptr);
    if (void* p = bump(*slot.position, bytes, alignment)) {
      return p;
    }
  }
  return allocateSlow(bytes, alignment);
}

FOLLY_NOINLINE void* SynchronizedMonotonicBufferResource::allocateSlow(
    std::size_t bytes, std::size_t alignment) {
  // The size of a new block's payload that guarantees a fit.
  std::size_t needed = 0;
  if (!folly::checked_add(
          &needed,
          bytes,
          alignment > kChunkAlign ? alignment - kChunkAlign : 0)) {
    folly::throw_exception<std::bad_alloc>();
  }

  // Points into this resource, not into tCache, which an upstream
  // SynchronizedMonotonicBufferResource may reorder below.
  ThreadPosition& position =
      threadPosition(id_.load(std::memory_order_relaxed));
  if (void* p = bump(position, bytes, alignment)) {
    return p;
  }

  if (claimBuffer(0)) {
    position.cur = reinterpret_cast<std::uintptr_t>(buffer_);
    position.end = position.cur + bufferSize_;
    // The next block is larger than the buffer, as in
    // monotonic_buffer_resource.
    position.nextSpan =
        std::max(position.nextSpan, grownSpan(initialSpanFor(bufferSize_)));
    if (void* p = bump(position, bytes, alignment)) {
      return p;
    }
  }

  const std::size_t span = position.nextSpan;
  if (needed > span) {
    void* p = newChunk(bytes, alignment)->base;
    folly::asan_unpoison_memory_region(p, bytes);
    position.nextSpan = grownSpan(span);
    return p;
  }
  MonotonicChunk* chunk = newChunk(span, kChunkAlign);
  position.cur = reinterpret_cast<std::uintptr_t>(chunk->base);
  position.end = reinterpret_cast<std::uintptr_t>(chunk);
  position.nextSpan = grownSpan(span);
  void* p = bump(position, bytes, alignment);
  FOLLY_SAFE_DCHECK(p != nullptr);
  return p;
}

ThreadPosition& SynchronizedMonotonicBufferResource::threadPosition(
    std::uint64_t id) {
  for (const Slot& slot : tCache.slots) {
    if (slot.id == id) {
      ThreadPosition* position = slot.position;
      assert(position != nullptr);
      moveToFront(Slot{id, position});
      return *position;
    }
  }
  const std::uint64_t thread = currentThread();
  ThreadPosition* position = positions_.load(std::memory_order_acquire);
  while (position != nullptr && position->thread != thread) {
    position = position->next;
  }
  if (position == nullptr) {
    position = &newThreadPosition(thread);
  }
  moveToFront(Slot{id, position});
  return *position;
}

ThreadPosition& SynchronizedMonotonicBufferResource::newThreadPosition(
    std::uint64_t thread) {
  void* where = nullptr;
  std::uintptr_t end = 0;
  std::size_t nextSpan = 0;
  if (claimBuffer(sizeof(ThreadPosition) + alignof(ThreadPosition) - 1)) {
    where = folly::align_ceil(buffer_, alignof(ThreadPosition));
    end = reinterpret_cast<std::uintptr_t>(buffer_) + bufferSize_;
    nextSpan = std::max(initialSpan_, grownSpan(initialSpanFor(bufferSize_)));
  } else {
    MonotonicChunk* chunk =
        newChunk(sizeof(ThreadPosition) + initialSpan_, kChunkAlign);
    where = chunk->base;
    end = reinterpret_cast<std::uintptr_t>(chunk);
    nextSpan = grownSpan(initialSpan_);
  }
  folly::asan_unpoison_memory_region(where, sizeof(ThreadPosition));
  auto* position = ::new (where) ThreadPosition{
      reinterpret_cast<std::uintptr_t>(where) + sizeof(ThreadPosition),
      end,
      nextSpan,
      thread,
      positions_.load(std::memory_order_relaxed)};
  while (!positions_.compare_exchange_weak(
      position->next,
      position,
      std::memory_order_release,
      std::memory_order_relaxed)) {
  }
  return *position;
}

bool SynchronizedMonotonicBufferResource::claimBuffer(
    std::size_t minSize) noexcept {
  if (buffer_ == nullptr || bufferSize_ < minSize ||
      bufferClaimed_.load(std::memory_order_relaxed) ||
      bufferClaimed_.exchange(true, std::memory_order_relaxed)) {
    return false;
  }
  folly::asan_poison_memory_region(buffer_, bufferSize_);
  return true;
}

MonotonicChunk* SynchronizedMonotonicBufferResource::newChunk(
    std::size_t payload, std::size_t alignment) {
  if (payload > std::numeric_limits<std::size_t>::max() - kChunkAlign -
          sizeof(MonotonicChunk)) {
    folly::throw_exception<std::bad_alloc>();
  }
  const std::size_t footer = folly::align_ceil(payload, kChunkAlign);
  const std::size_t size = footer + sizeof(MonotonicChunk);
  alignment = std::max(alignment, kChunkAlign);
  assert(upstream_ != nullptr);
  void* base = upstream_->allocate(size, alignment);
  char* end = static_cast<char*>(base) + footer;
  folly::asan_poison_memory_region(base, footer);
  folly::asan_unpoison_memory_region(end, sizeof(MonotonicChunk));
  auto* chunk = ::new (end) MonotonicChunk{nullptr, base, size, alignment};
  chunk->next = head_.load(std::memory_order_relaxed);
  while (!head_.compare_exchange_weak(
      chunk->next,
      chunk,
      std::memory_order_release,
      std::memory_order_relaxed)) {
  }
  return chunk;
}

void SynchronizedMonotonicBufferResource::releaseChunks() noexcept {
  positions_.store(nullptr, std::memory_order_relaxed);
  MonotonicChunk* chunk = head_.exchange(nullptr, std::memory_order_acquire);
  while (chunk != nullptr) {
    const MonotonicChunk footer = *chunk;
    // The upstream resource may hand the block out again without going
    // through malloc.
    folly::asan_unpoison_memory_region(footer.base, footer.size);
    assert(upstream_ != nullptr);
    assert(footer.base != nullptr);
    upstream_->deallocate(footer.base, footer.size, footer.alignment);
    chunk = footer.next;
  }
  if (buffer_ != nullptr) {
    folly::asan_unpoison_memory_region(buffer_, bufferSize_);
    bufferClaimed_.store(false, std::memory_order_relaxed);
  }
}

} // namespace apache::thrift::pmr

#endif // FOLLY_HAS_MEMORY_RESOURCE

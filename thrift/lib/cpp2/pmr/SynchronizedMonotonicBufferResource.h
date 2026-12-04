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

#pragma once

#include <thrift/lib/cpp2/pmr/ArenaResource.h>

#if FOLLY_HAS_MEMORY_RESOURCE

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory_resource>

namespace apache::thrift::pmr {

class SynchronizedMonotonicBufferResource;

namespace detail {

struct MonotonicChunk;
struct ThreadPosition;
struct SynchronizedMonotonicBufferResourceTestPeer;

// Only tests choose the upstream resource, which must be thread-safe.
class UpstreamForTesting {
  explicit UpstreamForTesting(std::pmr::memory_resource* resource) noexcept
      : resource_{resource} {}

  std::pmr::memory_resource* resource_;

  friend SynchronizedMonotonicBufferResource;
  friend SynchronizedMonotonicBufferResourceTestPeer;
};

} // namespace detail

/**
 * A monotonic arena that any number of threads may allocate from at once.
 * deallocate() does nothing; release() and the destructor free everything.
 * Thrift skips destroying @cpp.Arena values on it. Any thread may destroy it
 * once no thread allocates from it.
 *
 * Blocks come from std::pmr::get_default_resource() as of construction, which
 * must be thread-safe: whichever thread runs out of space calls it. Each
 * thread allocates from blocks of its own, so initialSize and block growth
 * apply per thread, and each thread can leave the unused tail of its current
 * block. Only the first thread to allocate uses the buffer passed to the
 * constructor.
 */
class SynchronizedMonotonicBufferResource final : public ArenaResource {
 public:
  SynchronizedMonotonicBufferResource() noexcept
      : SynchronizedMonotonicBufferResource(std::pmr::get_default_resource()) {}
  explicit SynchronizedMonotonicBufferResource(std::size_t initialSize) noexcept
      : SynchronizedMonotonicBufferResource(
            initialSize, std::pmr::get_default_resource()) {}
  SynchronizedMonotonicBufferResource(
      void* buffer, std::size_t bufferSize) noexcept
      : SynchronizedMonotonicBufferResource(
            buffer, bufferSize, std::pmr::get_default_resource()) {}

  explicit SynchronizedMonotonicBufferResource(
      detail::UpstreamForTesting upstream) noexcept
      : SynchronizedMonotonicBufferResource(upstream.resource_) {}
  SynchronizedMonotonicBufferResource(
      std::size_t initialSize, detail::UpstreamForTesting upstream) noexcept
      : SynchronizedMonotonicBufferResource(initialSize, upstream.resource_) {}
  SynchronizedMonotonicBufferResource(
      void* buffer,
      std::size_t bufferSize,
      detail::UpstreamForTesting upstream) noexcept
      : SynchronizedMonotonicBufferResource(
            buffer, bufferSize, upstream.resource_) {}

  SynchronizedMonotonicBufferResource(
      const SynchronizedMonotonicBufferResource&) = delete;
  SynchronizedMonotonicBufferResource& operator=(
      const SynchronizedMonotonicBufferResource&) = delete;
  SynchronizedMonotonicBufferResource(SynchronizedMonotonicBufferResource&&) =
      delete;
  SynchronizedMonotonicBufferResource& operator=(
      SynchronizedMonotonicBufferResource&&) = delete;

  ~SynchronizedMonotonicBufferResource() override;

  // No thread may allocate concurrently, and a thread that allocates
  // afterwards must synchronize with this call.
  void release() noexcept;

 private:
  explicit SynchronizedMonotonicBufferResource(
      std::pmr::memory_resource* upstream) noexcept;
  SynchronizedMonotonicBufferResource(
      std::size_t initialSize, std::pmr::memory_resource* upstream) noexcept;
  SynchronizedMonotonicBufferResource(
      void* buffer,
      std::size_t bufferSize,
      std::pmr::memory_resource* upstream) noexcept;

  void* do_allocate(std::size_t bytes, std::size_t alignment) override;
  void do_deallocate(void*, std::size_t, std::size_t) override {}
  bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }

  void* allocateSlow(std::size_t bytes, std::size_t alignment);
  detail::ThreadPosition& threadPosition(std::uint64_t id);
  detail::ThreadPosition& newThreadPosition(std::uint64_t thread);
  bool claimBuffer(std::size_t minSize) noexcept;
  detail::MonotonicChunk* newChunk(std::size_t payload, std::size_t alignment);
  void releaseChunks() noexcept;

  // Keys this resource in each thread's cache. Never reused and renewed by
  // release(), so a stale entry can't match after release() or for a new
  // resource at a destroyed one's address.
  std::atomic<std::uint64_t> id_;
  std::atomic<detail::MonotonicChunk*> head_{nullptr};
  // Push-only until release() or the destructor, so threads read it without
  // a lock.
  std::atomic<detail::ThreadPosition*> positions_{nullptr};
  std::atomic<bool> bufferClaimed_{false};
  std::pmr::memory_resource* const upstream_;
  void* const buffer_ = nullptr;
  const std::size_t bufferSize_ = 0;
  const std::size_t initialSpan_;
};

} // namespace apache::thrift::pmr

#endif // FOLLY_HAS_MEMORY_RESOURCE

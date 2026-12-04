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

#include <cstddef>
#include <memory_resource>
#include <mutex>

namespace apache::thrift::pmr {

class SynchronizedMonotonicBufferResource;

namespace detail {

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
 * Thrift skips destroying @cpp.Arena values on it. Blocks come from
 * std::pmr::get_default_resource() as of construction.
 */
class SynchronizedMonotonicBufferResource final : public ArenaResource {
 public:
  SynchronizedMonotonicBufferResource() = default;
  explicit SynchronizedMonotonicBufferResource(std::size_t initialSize)
      : resource_{initialSize} {}
  SynchronizedMonotonicBufferResource(void* buffer, std::size_t bufferSize)
      : resource_{buffer, bufferSize} {}

  explicit SynchronizedMonotonicBufferResource(
      detail::UpstreamForTesting upstream)
      : resource_{upstream.resource_} {}
  SynchronizedMonotonicBufferResource(
      std::size_t initialSize, detail::UpstreamForTesting upstream)
      : resource_{initialSize, upstream.resource_} {}
  SynchronizedMonotonicBufferResource(
      void* buffer, std::size_t bufferSize, detail::UpstreamForTesting upstream)
      : resource_{buffer, bufferSize, upstream.resource_} {}

  void release() {
    std::lock_guard lock{mutex_};
    resource_.release();
  }

 private:
  void* do_allocate(std::size_t bytes, std::size_t alignment) override {
    std::lock_guard lock{mutex_};
    return resource_.allocate(bytes, alignment);
  }
  void do_deallocate(void*, std::size_t, std::size_t) override {}
  bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }

  std::mutex mutex_;
  std::pmr::monotonic_buffer_resource resource_;
};

} // namespace apache::thrift::pmr

#endif // FOLLY_HAS_MEMORY_RESOURCE

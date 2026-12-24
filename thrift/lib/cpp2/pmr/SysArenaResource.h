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

#include <folly/lang/Align.h>
#include <folly/lang/CheckedMath.h>
#include <folly/lang/Exception.h>
#include <folly/memory/Arena.h>
#include <thrift/lib/cpp2/pmr/ArenaResource.h>

#if FOLLY_HAS_MEMORY_RESOURCE

#include <algorithm>
#include <cstddef>
#include <memory_resource>
#include <new>

namespace apache::thrift::pmr {

/**
 * Allocates from a folly::SysArena, so code that already allocates from one
 * can put @cpp.Arena values on the same arena, and Thrift skips destroying
 * them. Not thread-safe, like SysArena.
 */
class SysArenaResource final : public ArenaResource {
 public:
  explicit SysArenaResource(folly::SysArena& arena) noexcept : arena_{arena} {}

 private:
  void* do_allocate(std::size_t bytes, std::size_t alignment) override {
    // An arena without blocks returns null for 0 bytes.
    bytes = std::max<std::size_t>(bytes, 1);
    if (alignment <= folly::SysArena::kDefaultMaxAlign) {
      void* p = arena_.allocate(bytes);
      // An arena built with a smaller maxAlign can misalign p.
      if (folly::align_floor(p, alignment) == p) {
        return p;
      }
    }
    std::size_t padded;
    if (!folly::checked_add(&padded, bytes, alignment - 1)) {
      folly::throw_exception<std::bad_alloc>();
    }
    return folly::align_ceil(arena_.allocate(padded), alignment);
  }
  void do_deallocate(void*, std::size_t, std::size_t) override {}
  bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }

  folly::SysArena& arena_;
};

} // namespace apache::thrift::pmr

#endif // FOLLY_HAS_MEMORY_RESOURCE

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

#include <thrift/lib/cpp2/pmr/ArenaResource.h>

#if FOLLY_HAS_MEMORY_RESOURCE

#include <cstddef>
#include <new>
#include <typeinfo>

#include <folly/Indestructible.h>

namespace apache::thrift::pmr {

ArenaResource::~ArenaResource() = default;

namespace {
#ifdef __GLIBCXX__
class NewDeleteResource final : public std::pmr::memory_resource {
  // The plain ::operator new only aligns storage for objects that fit in it.
  static bool usePlainNew(std::size_t bytes, std::size_t alignment) {
    return alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__ && alignment <= bytes;
  }

  void* do_allocate(std::size_t bytes, std::size_t alignment) override {
    return usePlainNew(bytes, alignment)
        ? ::operator new(bytes)
        : ::operator new(bytes, std::align_val_t(alignment));
  }

  void do_deallocate(
      void* p, std::size_t bytes, std::size_t alignment) override {
    if (usePlainNew(bytes, alignment)) {
      ::operator delete(p, bytes);
    } else {
      ::operator delete(p, bytes, std::align_val_t(alignment));
    }
  }

  bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }
};
#endif
} // namespace

std::pmr::memory_resource* new_delete_resource() noexcept {
#ifdef __GLIBCXX__
  static folly::Indestructible<NewDeleteResource> resource;
  return resource.get();
#else
  return std::pmr::new_delete_resource();
#endif
}

bool detail::isArenaResourceSlow(
    const std::pmr::memory_resource& resource) noexcept {
  return typeid(resource) == typeid(std::pmr::monotonic_buffer_resource) ||
      (&resource != new_delete_resource() &&
       dynamic_cast<const ArenaResource*>(&resource) != nullptr);
}

} // namespace apache::thrift::pmr

#endif // FOLLY_HAS_MEMORY_RESOURCE

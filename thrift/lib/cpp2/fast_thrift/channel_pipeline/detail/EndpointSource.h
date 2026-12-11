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

#include <cstddef>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <typename Arg>
using StoredHandlerArg = std::decay_t<Arg>;

template <typename Arg>
StoredHandlerArg<Arg> storeHandlerArg(Arg&& arg) {
  return std::forward<Arg>(arg);
}

template <typename Arg>
decltype(auto) forwardStoredHandlerArg(StoredHandlerArg<Arg>& arg) {
  return std::move(arg);
}

/**
 * Describes how to construct and destroy a pipeline-owned endpoint (head/tail)
 * or allocator whose construction is deferred to build(). Mirrors
 * HandlerConstructionOps: the object is either placement-constructed into the
 * pipeline allocation (inline storage flavors) or heap-allocated (Large), and
 * destroyed with the matching operation.
 */
struct EndpointConstructionOps {
  std::size_t size;
  std::size_t alignment;
  void* (*constructInline)(void* storage, void* args);
  void* (*constructHeap)(void* args);
  void (*destroyInline)(void*) noexcept;
  void (*destroyHeap)(void*) noexcept;
};

/**
 * Source for a pipeline endpoint/allocator. Exactly one mode is active:
 *   - external (ops == nullptr): `external` is a non-owning object pointer set
 *     by setHead/setTail/setAllocator.
 *   - owned (ops != nullptr): the object is constructed at build() via `ops`,
 *     forwarding the decay-copied constructor arguments held in `args`.
 */
struct EndpointSource {
  void* external{nullptr};
  const EndpointConstructionOps* ops{nullptr};
  std::unique_ptr<void, void (*)(void*)> args{nullptr, nullptr};

  bool present() const noexcept {
    return ops != nullptr || external != nullptr;
  }
};

// Point an endpoint source at an externally-owned object. Overrides any prior
// owning configuration and drops its deferred arguments.
template <typename T>
void setExternalEndpoint(EndpointSource& src, T* obj) noexcept {
  src.external = static_cast<void*>(obj);
  src.ops = nullptr;
  src.args.reset();
}

// Configure an endpoint source to construct and own a T at build(). The
// constructor arguments are decay-copied into src.args now; the shared
// EndpointConstructionOps knows how to construct T inline or on the heap and
// how to destroy it. Used by both the dynamic and static pipeline builders.
template <typename T, typename... Args>
void prepareOwnedEndpoint(EndpointSource& src, Args&&... args) {
  static_assert(
      std::is_constructible_v<T, Args...>,
      "emplace*(): the endpoint/allocator type is not constructible from the "
      "given arguments");
  using ArgsTuple = std::tuple<StoredHandlerArg<Args>...>;

  src.external = nullptr;
  if constexpr (sizeof...(Args) != 0) {
    auto storedArgs = std::make_unique<ArgsTuple>(
        storeHandlerArg<Args>(std::forward<Args>(args))...);
    src.args = std::unique_ptr<void, void (*)(void*)>(
        storedArgs.release(),
        +[](void* p) { delete static_cast<ArgsTuple*>(p); });
  } else {
    src.args.reset();
  }

  static constexpr EndpointConstructionOps kOps{
      sizeof(T),
      alignof(T),
      [](void* storage, void* argsPtr) -> void* {
        if constexpr (sizeof...(Args) == 0) {
          (void)argsPtr;
          return std::construct_at(static_cast<T*>(storage));
        } else {
          auto& stored = *static_cast<ArgsTuple*>(argsPtr);
          return std::apply(
              [storage](auto&... a) {
                return std::construct_at(
                    static_cast<T*>(storage),
                    forwardStoredHandlerArg<Args>(a)...);
              },
              stored);
        }
      },
      [](void* argsPtr) -> void* {
        if constexpr (sizeof...(Args) == 0) {
          (void)argsPtr;
          return new T();
        } else {
          auto& stored = *static_cast<ArgsTuple*>(argsPtr);
          return std::apply(
              [](auto&... a) {
                return new T(forwardStoredHandlerArg<Args>(a)...);
              },
              stored);
        }
      },
      [](void* p) noexcept { std::destroy_at(static_cast<T*>(p)); },
      [](void* p) noexcept { delete static_cast<T*>(p); }};
  src.ops = &kOps;
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

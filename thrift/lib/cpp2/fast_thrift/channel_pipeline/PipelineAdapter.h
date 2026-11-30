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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>

#include <concepts>
#include <memory>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline {

// An adapter supplies continuation past one end of a pipeline. Backpressure
// means the message was accepted. An adapter that queues delivery returns
// acceptance, rather than the eventual result from the destination.
template <typename A>
concept ReadAdapter = requires(A& adapter, TypeErasedBox&& message) {
  { adapter.adaptRead(std::move(message)) } noexcept -> std::same_as<Result>;
};

template <typename A>
concept WriteAdapter = requires(A& adapter, TypeErasedBox&& message) {
  { adapter.adaptWrite(std::move(message)) } noexcept -> std::same_as<Result>;
};

namespace detail {

// Owned adapters are destroyed by the erased callback; borrowed objects are
// left untouched. Moving storage preserves the adapter's address.
class AdapterStorage {
 public:
  AdapterStorage() noexcept = default;
  AdapterStorage(const AdapterStorage&) = delete;
  AdapterStorage& operator=(const AdapterStorage&) = delete;

  AdapterStorage(AdapterStorage&& other) noexcept
      : object_(std::exchange(other.object_, nullptr)),
        invoke_(std::exchange(other.invoke_, nullptr)) {}

  AdapterStorage& operator=(AdapterStorage&& other) noexcept {
    AdapterStorage replacement(std::move(other));
    std::swap(object_, replacement.object_);
    std::swap(invoke_, replacement.invoke_);
    return *this;
  }

  ~AdapterStorage() {
    if (invoke_ != nullptr) {
      static_cast<void>(invoke_(object_, nullptr));
    }
  }

  explicit operator bool() const noexcept { return object_ != nullptr; }

  template <ReadAdapter A>
  static AdapterStorage forRead(A& adapter) noexcept {
    return AdapterStorage(std::addressof(adapter), invokeFor<A, true, false>());
  }

  template <ReadAdapter A>
  static AdapterStorage forRead(std::unique_ptr<A> adapter) noexcept {
    if (!adapter) {
      return {};
    }
    return AdapterStorage(adapter.release(), invokeFor<A, true, true>());
  }

  template <WriteAdapter A>
  static AdapterStorage forWrite(A& adapter) noexcept {
    return AdapterStorage(
        std::addressof(adapter), invokeFor<A, false, false>());
  }

  template <WriteAdapter A>
  static AdapterStorage forWrite(std::unique_ptr<A> adapter) noexcept {
    if (!adapter) {
      return {};
    }
    return AdapterStorage(adapter.release(), invokeFor<A, false, true>());
  }

  Result invoke(TypeErasedBox&& message) const noexcept {
    return invoke_ != nullptr ? invoke_(object_, &message) : Result::Error;
  }

 private:
  // A null message requests destruction; otherwise the callback continues it.
  using Invoke = Result (*)(const void*, TypeErasedBox*) noexcept;

  template <typename A, bool Read, bool Owned>
  static Invoke invokeFor() noexcept {
    return +[](const void* object, TypeErasedBox* message) noexcept {
      if (message == nullptr) {
        if constexpr (Owned) {
          delete static_cast<const A*>(object);
        }
        return Result::Error;
      }
      auto& adapter = *const_cast<A*>(static_cast<const A*>(object));
      if constexpr (Read) {
        return adapter.adaptRead(std::move(*message));
      } else {
        return adapter.adaptWrite(std::move(*message));
      }
    };
  }

  AdapterStorage(const void* object, Invoke invoke) noexcept
      : object_(object), invoke_(invoke) {}

  const void* object_{nullptr};
  Invoke invoke_{nullptr};
};

static_assert(sizeof(AdapterStorage) == 2 * sizeof(void*));

} // namespace detail
} // namespace apache::thrift::fast_thrift::channel_pipeline

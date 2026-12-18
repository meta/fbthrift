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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/common/IntrusivePtr.h>

#include <concepts>
#include <memory>
#include <type_traits>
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

// Adapters may declare SubscribedEvents and implement the endpoint-style
// on<E>() or on<E>(payload). Each attached pipeline delivers its own events;
// the adapter chooses which pipeline to publish into through a bound publisher.
// Optional context-free hooks are handlerAdded/handlerRemoved,
// onPipelineActive/onPipelineInactive, onReadReady/onWriteReady, and
// onException. A duplex binding of one object receives events and lifecycle
// once per pipeline. Adapters do not forward events automatically.
namespace detail {

// A type with a count base, also an ambiguous or an inaccessible one. The
// borrowing binds refuse it, because a borrowing storage holds no reference.
// Only a RefCountedObject among such types binds, through an IntrusivePtr.
template <typename A>
concept HasCountBase =
    std::is_base_of_v<fast_thrift::detail::RefCountTag, std::remove_cv_t<A>>;

// Adapter operations are shared per type, and moving storage preserves the
// adapter's address.
//
// A counted adapter is a RefCountedObject, and a storage holds it only as its
// owner. Its count holds one reference for each storage or IntrusivePtr that
// owns it, and the last reference destroys the adapter.
class AdapterStorage {
 public:
  AdapterStorage() noexcept = default;
  AdapterStorage(const AdapterStorage&) = delete;
  AdapterStorage& operator=(const AdapterStorage&) = delete;

  AdapterStorage(AdapterStorage&& other) noexcept
      : object_(std::exchange(other.object_, nullptr)),
        ops_(std::exchange(other.ops_, nullptr)) {}

  AdapterStorage& operator=(AdapterStorage&& other) noexcept {
    AdapterStorage replacement(std::move(other));
    std::swap(object_, replacement.object_);
    std::swap(ops_, replacement.ops_);
    return *this;
  }

  ~AdapterStorage() {
    if (ops_ != nullptr && ops_->destroy != nullptr) {
      ops_->destroy(object_);
    }
  }

  explicit operator bool() const noexcept { return object_ != nullptr; }

  template <ReadAdapter A>
    requires(!HasCountBase<A>)
  static AdapterStorage forRead(A& adapter) noexcept {
    return AdapterStorage(std::addressof(adapter), &opsFor<A, true, false>());
  }

  template <ReadAdapter A>
    requires RefCountedObject<A>
  static AdapterStorage forRead(IntrusivePtr<A> adapter) noexcept {
    return owned<A, true>(std::move(adapter));
  }

  template <WriteAdapter A>
    requires(!HasCountBase<A>)
  static AdapterStorage forWrite(A& adapter) noexcept {
    return AdapterStorage(std::addressof(adapter), &opsFor<A, false, false>());
  }

  template <WriteAdapter A>
    requires RefCountedObject<A>
  static AdapterStorage forWrite(IntrusivePtr<A> adapter) noexcept {
    return owned<A, false>(std::move(adapter));
  }

  bool sameObject(const AdapterStorage& other) const noexcept {
    return object_ != nullptr && object_ == other.object_;
  }

  Result invoke(TypeErasedBox&& message) const noexcept {
    return ops_ != nullptr ? ops_->invoke(object_, std::move(message))
                           : Result::Error;
  }

  void fireEvent(EventKey key, const void* payload) const noexcept {
    if (ops_ != nullptr && ops_->fireEvent != nullptr) {
      ops_->fireEvent(object_, key, payload);
    }
  }

  void handlerAdded() const noexcept { notify<&Ops::added>(); }
  void handlerRemoved() const noexcept { notify<&Ops::removed>(); }
  void onPipelineActive() const noexcept { notify<&Ops::active>(); }
  void onPipelineInactive() const noexcept { notify<&Ops::inactive>(); }
  void onReadReady() const noexcept { notify<&Ops::readReady>(); }
  void onWriteReady() const noexcept { notify<&Ops::writeReady>(); }

  void onException(folly::exception_wrapper&& exception) const noexcept {
    if (ops_ != nullptr && ops_->onException != nullptr) {
      ops_->onException(object_, std::move(exception));
    }
  }

 private:
  using Hook = void (*)(const void*) noexcept;

  struct Ops {
    Result (*invoke)(const void*, TypeErasedBox&&) noexcept;

    // Set only for a storage that owns the adapter: ends its reference.
    void (*destroy)(const void*) noexcept;
    void (*fireEvent)(const void*, EventKey, const void*) noexcept;
    void (*onException)(const void*, folly::exception_wrapper&&) noexcept;
    Hook added;
    Hook removed;
    Hook active;
    Hook inactive;
    Hook readReady;
    Hook writeReady;
  };

  template <Hook Ops::* Member>
  void notify() const noexcept {
    if (ops_ != nullptr) {
      if (auto hook = ops_->*Member) {
        hook(object_);
      }
    }
  }

  // Takes over the reference that `adapter` holds, and returns a storage that
  // owns the adapter, or an empty storage for a null IntrusivePtr.
  template <typename A, bool Read>
  static AdapterStorage owned(IntrusivePtr<A> adapter) noexcept {
    A* const object = adapter.detach();
    if (object == nullptr) {
      return {};
    }
    return AdapterStorage(object, &opsFor<A, Read, true>());
  }

  // Returns the adapter with the type A, and the constness, that its bind
  // passed; the storage itself keeps only a const pointer.
  template <typename A>
  static A& get(const void* object) noexcept {
    return *const_cast<A*>(static_cast<const A*>(object));
  }

  template <typename A, PipelineEvent... Evs>
  static void dispatchEvents(
      const void* object,
      EventKey key,
      const void* payload,
      Events<Evs...> events) noexcept {
    forEventKey(events, key, [object, payload]<PipelineEvent E>() noexcept {
      deliverEvent<E>(get<A>(object), payload);
    });
  }

  template <typename A, bool Read, bool Owned>
  static const Ops& opsFor() noexcept {
    static constexpr Ops ops = [] {
      Ops result{
          .invoke =
              +[](const void* object, TypeErasedBox&& message) noexcept {
                if constexpr (Read) {
                  return get<A>(object).adaptRead(std::move(message));
                } else {
                  return get<A>(object).adaptWrite(std::move(message));
                }
              },
          .destroy = nullptr,
          .fireEvent = nullptr,
          .onException = nullptr,
          .added = nullptr,
          .removed = nullptr,
          .active = nullptr,
          .inactive = nullptr,
          .readReady = nullptr,
          .writeReady = nullptr,
      };
      if constexpr (Owned) {
        result.destroy = +[](const void* object) noexcept {
          IntrusivePtr<A>::adopt(&get<A>(object));
        };
      }
      if constexpr (requires { typename A::SubscribedEvents; }) {
        static_assert(EndpointTypeEventSubscriber<A>);
        result.fireEvent = +[](const void* object,
                               EventKey key,
                               const void* payload) noexcept {
          dispatchEvents<A>(
              object, key, payload, typename A::SubscribedEvents{});
        };
      }
      if constexpr (requires { typename A::PublishedEvents; }) {
        static_assert(kIsEventSet<typename A::PublishedEvents>);
      }
      if constexpr (requires { &A::handlerAdded; }) {
        static_assert(requires(A& adapter) {
          { adapter.handlerAdded() } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires { &A::handlerRemoved; }) {
        static_assert(requires(A& adapter) {
          { adapter.handlerRemoved() } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires { &A::onPipelineActive; }) {
        static_assert(requires(A& adapter) {
          { adapter.onPipelineActive() } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires { &A::onPipelineInactive; }) {
        static_assert(requires(A& adapter) {
          { adapter.onPipelineInactive() } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires { &A::onReadReady; }) {
        static_assert(requires(A& adapter) {
          { adapter.onReadReady() } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires { &A::onWriteReady; }) {
        static_assert(requires(A& adapter) {
          { adapter.onWriteReady() } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires(A& adapter) { adapter.handlerAdded(); }) {
        result.added =
            +[](const void* object) noexcept { get<A>(object).handlerAdded(); };
      }
      if constexpr (requires(A& adapter) { adapter.handlerRemoved(); }) {
        result.removed = +[](const void* object) noexcept {
          get<A>(object).handlerRemoved();
        };
      }
      if constexpr (requires(A& adapter) { adapter.onPipelineActive(); }) {
        result.active = +[](const void* object) noexcept {
          get<A>(object).onPipelineActive();
        };
      }
      if constexpr (requires(A& adapter) { adapter.onPipelineInactive(); }) {
        result.inactive = +[](const void* object) noexcept {
          get<A>(object).onPipelineInactive();
        };
      }
      if constexpr (requires(A& adapter) { adapter.onReadReady(); }) {
        result.readReady =
            +[](const void* object) noexcept { get<A>(object).onReadReady(); };
      }
      if constexpr (requires(A& adapter) { adapter.onWriteReady(); }) {
        result.writeReady =
            +[](const void* object) noexcept { get<A>(object).onWriteReady(); };
      }
      if constexpr (requires { &A::onException; }) {
        static_assert(requires(A& adapter, folly::exception_wrapper&& e) {
          { adapter.onException(std::move(e)) } noexcept -> std::same_as<void>;
        });
      }
      if constexpr (requires(A& adapter, folly::exception_wrapper&& e) {
                      adapter.onException(std::move(e));
                    }) {
        result.onException =
            +[](const void* object, folly::exception_wrapper&& e) noexcept {
              get<A>(object).onException(std::move(e));
            };
      }
      return result;
    }();
    return ops;
  }

  AdapterStorage(const void* object, const Ops* ops) noexcept
      : object_(object), ops_(ops) {}

  const void* object_{nullptr};
  const Ops* ops_{nullptr};
};

static_assert(sizeof(AdapterStorage) == 2 * sizeof(void*));

} // namespace detail
} // namespace apache::thrift::fast_thrift::channel_pipeline

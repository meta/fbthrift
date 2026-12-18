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

#include <glog/logging.h>
#include <folly/CPortability.h>
#include <folly/ExceptionWrapper.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineFwd.h>

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline {
class PipelineOwner;
class PipelineGuard;

template <typename EventSet>
class PipelineEventPublisherRef;

namespace detail {

template <typename P>
using NativePipelineDomainType =
    std::remove_reference_t<decltype(std::declval<P&>().executionDomain())>;

template <typename P, typename D>
concept NativePipelineDomain = ExecutionDomain<D> &&
    std::same_as<D, std::remove_cvref_t<D>> && requires(P& pipeline) {
      { pipeline.executionDomain() } noexcept -> std::same_as<D&>;
    };

struct FusedDispatchHotState {
  uint32_t depth{0};
  bool hasDeferred{false};
};

// Thread-local dispatch epoch protecting fused unguarded pipeline hops against
// reentrant destruction without dirtying per-connection guardCount_ lines.
class FusedDispatchEpoch {
 public:
  struct DeferredTask {
    void* obj;
    void (*fn)(void*) noexcept;
  };

  static bool active() noexcept { return hot_.depth != 0; }

  static void defer(void* obj, void (*fn)(void*) noexcept) noexcept {
    hot_.hasDeferred = true;
    queue().push_back(DeferredTask{obj, fn});
  }

  template <typename T>
  static void deferDelete(std::unique_ptr<T> ptr) noexcept {
    if (!ptr) {
      return;
    }
    if (active()) [[unlikely]] {
      defer(
          ptr.release(), +[](void* p) noexcept { delete static_cast<T*>(p); });
      return;
    }
    ptr.reset();
  }

  static void enter() noexcept { ++hot_.depth; }

  static void exit() noexcept {
    if (--hot_.depth == 0 && hot_.hasDeferred) [[unlikely]] {
      drainDeferred();
    }
  }

 private:
  static std::vector<DeferredTask>& queue() noexcept {
    static thread_local std::vector<DeferredTask> q;
    return q;
  }

  FOLLY_NOINLINE static void drainDeferred() noexcept {
    auto& q = queue();
    while (!q.empty()) {
      hot_.hasDeferred = false;
      auto tasks = std::move(q);
      q.clear();
      for (const auto& task : tasks) {
        task.fn(task.obj);
      }
    }
    hot_.hasDeferred = false;
  }

  static inline thread_local FusedDispatchHotState hot_{};
};

struct FusedCloseNode {
  void (*invalidate)(FusedCloseNode*) noexcept {nullptr};
  FusedCloseNode* next{nullptr};
};

// Cold thread-local intrusive close-link registry indexed by pipeline pointer.
// Keeps StaticPipelineImpl's byte layout completely unchanged (0 bytes added)
// and incurs zero lookups for unfused pipelines.
class FusedCloseRegistry {
 public:
  static void registerLink(const void* target, FusedCloseNode* node) noexcept {
    DCHECK(target != nullptr);
    DCHECK(node != nullptr);
    DCHECK(node->invalidate != nullptr);
    auto& reg = instance();
    auto& head = reg.getOrInsert(target);
    node->next = head;
    head = node;
  }

  static void unregisterLink(
      const void* target, FusedCloseNode* node) noexcept {
    if (target == nullptr || node->invalidate == nullptr) {
      return;
    }
    auto& reg = instance();
    if (auto* slot = reg.findSlot(target)) {
      FusedCloseNode** cur = &slot->head;
      while (*cur != nullptr) {
        if (*cur == node) {
          *cur = node->next;
          break;
        }
        cur = &(*cur)->next;
      }
      if (slot->head == nullptr) {
        reg.eraseSlot(slot);
      }
    }
    node->next = nullptr;
    node->invalidate = nullptr;
  }

  static void relink(
      const void* target,
      FusedCloseNode* oldNode,
      FusedCloseNode* newNode) noexcept {
    if (target == nullptr || oldNode->invalidate == nullptr) {
      newNode->next = nullptr;
      newNode->invalidate = nullptr;
      return;
    }
    auto& reg = instance();
    if (auto* slot = reg.findSlot(target)) {
      FusedCloseNode** cur = &slot->head;
      while (*cur != nullptr) {
        if (*cur == oldNode) {
          *cur = newNode;
          break;
        }
        cur = &(*cur)->next;
      }
    }
    newNode->invalidate = std::exchange(oldNode->invalidate, nullptr);
    newNode->next = std::exchange(oldNode->next, nullptr);
  }

  static void invalidateAll(const void* target) noexcept {
    auto& reg = instance();
    auto* slot = reg.findSlot(target);
    if (slot == nullptr) {
      return;
    }
    FusedCloseNode* cur = slot->head;
    reg.eraseSlot(slot);
    while (cur != nullptr) {
      FusedCloseNode* next = cur->next;
      auto* inv = cur->invalidate;
      cur->next = nullptr;
      cur->invalidate = nullptr;
      if (inv != nullptr) {
        inv(cur);
      }
      cur = next;
    }
  }

 private:
  struct Slot {
    const void* key{nullptr};
    FusedCloseNode* head{nullptr};
  };

  static const void* tombstone() noexcept {
    return reinterpret_cast<const void*>(uintptr_t{1});
  }

  static std::size_t hashPtr(const void* p) noexcept {
    auto v = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(p));
    v ^= v >> 33;
    v *= 0xff51afd7ed558ccdULL;
    v ^= v >> 33;
    return static_cast<std::size_t>(v);
  }

  static FusedCloseRegistry& instance() noexcept {
    static thread_local FusedCloseRegistry reg;
    return reg;
  }

  void rehash(std::size_t newCap) noexcept {
    std::vector<Slot> next(newCap);
    const std::size_t mask = newCap - 1;
    std::size_t live = 0;
    for (const auto& s : slots_) {
      if (s.key == nullptr || s.key == tombstone()) {
        continue;
      }
      std::size_t idx = hashPtr(s.key) & mask;
      while (next[idx].key != nullptr) {
        idx = (idx + 1) & mask;
      }
      next[idx] = s;
      ++live;
    }
    slots_ = std::move(next);
    size_ = live;
    occupied_ = live;
  }

  Slot* findSlot(const void* key) noexcept {
    if (slots_.empty()) {
      return nullptr;
    }
    const std::size_t mask = slots_.size() - 1;
    std::size_t idx = hashPtr(key) & mask;
    while (true) {
      auto& s = slots_[idx];
      if (s.key == nullptr) {
        return nullptr;
      }
      if (s.key == key) {
        return &s;
      }
      idx = (idx + 1) & mask;
    }
  }

  FusedCloseNode*& getOrInsert(const void* key) noexcept {
    if (slots_.empty()) {
      rehash(64);
    } else if ((occupied_ + 1) * 10 >= slots_.size() * 7) {
      const std::size_t targetCap =
          (size_ * 2 >= slots_.size()) ? slots_.size() * 2 : slots_.size();
      rehash(targetCap);
    }
    const std::size_t mask = slots_.size() - 1;
    std::size_t idx = hashPtr(key) & mask;
    Slot* firstTomb = nullptr;
    while (true) {
      auto& s = slots_[idx];
      if (s.key == nullptr) {
        Slot* dst = firstTomb != nullptr ? firstTomb : &s;
        if (dst == &s) {
          ++occupied_;
        }
        dst->key = key;
        dst->head = nullptr;
        ++size_;
        return dst->head;
      }
      if (s.key == key) {
        return s.head;
      }
      if (s.key == tombstone() && firstTomb == nullptr) {
        firstTomb = &s;
      }
      idx = (idx + 1) & mask;
    }
  }

  void eraseSlot(Slot* slot) noexcept {
    slot->key = tombstone();
    slot->head = nullptr;
    if (size_ > 0) {
      --size_;
    }
  }

  std::vector<Slot> slots_;
  std::size_t size_{0};
  std::size_t occupied_{0};
};

} // namespace detail

class FusedDispatchScope {
 public:
  FusedDispatchScope() noexcept { detail::FusedDispatchEpoch::enter(); }
  ~FusedDispatchScope() noexcept { detail::FusedDispatchEpoch::exit(); }

  FusedDispatchScope(const FusedDispatchScope&) = delete;
  FusedDispatchScope& operator=(const FusedDispatchScope&) = delete;
  FusedDispatchScope(FusedDispatchScope&&) = delete;
  FusedDispatchScope& operator=(FusedDispatchScope&&) = delete;
};

template <typename P, typename D = void>
concept PipelineRefTarget =
    (std::same_as<P, PipelineImpl> ||
     detail::NativePipelineDomain<P, detail::NativePipelineDomainType<P>>) &&
    (std::same_as<D, void> || detail::NativePipelineDomain<P, D> ||
     (std::same_as<P, PipelineImpl> && ExecutionDomain<D>)) &&
    requires(
        P& pipeline,
        TypeErasedBox&& message,
        folly::exception_wrapper&& exception,
        EventKey eventKey,
        BoundEventRoute route,
        const void* payload) {
      typename P::Guard;
      {
        pipeline.fireRead(std::move(message))
      } noexcept -> std::same_as<Result>;
      {
        pipeline.fireWrite(std::move(message))
      } noexcept -> std::same_as<Result>;
      {
        pipeline.fireException(std::move(exception))
      } noexcept -> std::same_as<void>;
      { pipeline.activate() } noexcept -> std::same_as<void>;
      { pipeline.deactivate() } noexcept -> std::same_as<void>;
      { pipeline.close() } noexcept -> std::same_as<void>;
      { pipeline.onReadReady() } noexcept -> std::same_as<void>;
      { pipeline.onWriteReady() } noexcept -> std::same_as<void>;
      {
        pipeline.bindEvent(eventKey)
      } noexcept -> std::same_as<BoundEventRoute>;
      {
        pipeline.fireBoundEvent(route, payload)
      } noexcept -> std::same_as<void>;
    };

/**
 * Non-owning reference to a pipeline. A default-constructed or reset reference
 * is empty; callers must check it before invoking any other operation.
 */
class PipelineRef {
 public:
  PipelineRef() noexcept = default;

  template <PipelineRefTarget P>
  explicit PipelineRef(P& pipeline) noexcept
      : instance_(std::addressof(pipeline)), ops_(&opsFor<P>()) {}

  explicit operator bool() const noexcept { return instance_ != nullptr; }
  friend bool operator==(PipelineRef, PipelineRef) noexcept = default;

  friend bool operator==(PipelineRef pipeline, std::nullptr_t) noexcept {
    return !pipeline;
  }
  friend bool operator==(std::nullptr_t, PipelineRef pipeline) noexcept {
    return !pipeline;
  }

  void reset() noexcept {
    instance_ = nullptr;
    ops_ = nullptr;
  }

  Result fireRead(TypeErasedBox&& message) const noexcept {
    return ops_->fireRead(instance_, std::move(message));
  }

  Result fireWrite(TypeErasedBox&& message) const noexcept {
    return ops_->fireWrite(instance_, std::move(message));
  }

  // Binds a borrowed adapter to the read side, or with adaptWrite() to the
  // write side, and returns whether it is bound. The pipeline must be inactive,
  // have no live guard, and have adapter support.
  //
  // A rejected bind keeps the old binding, unless the pipeline is not inactive
  // when the old adapter's handlerRemoved() returns. Then the side stays empty.
  //
  // The adapter must outlive every call into it, also under a guard after
  // owner release. This bind refuses every type with a count base.
  template <ReadAdapter A>
    requires(!requires {
      typename A::ExecutionDomainType;
    } && !detail::HasCountBase<A>)
  bool adaptRead(A& adapter) const noexcept {
    return ops_->adaptRead(instance_, detail::AdapterStorage::forRead(adapter));
  }

  // Binds an owned adapter to the read side, or with adaptWrite() to the write
  // side, and returns whether it is bound. The rules of adaptRead(A&) on the
  // pipeline state and on a rejected bind apply. A null pointer is rejected.
  //
  // The side holds one reference until a later bind takes the adapter off the
  // side, or until the pipeline is destroyed. A rejection ends the pointer's
  // reference. So does an accepted bind of the object that the side holds at
  // the same address, also as another type such as a base: it returns true,
  // and the side keeps its own reference.
  template <ReadAdapter A>
    requires(!requires {
      typename A::ExecutionDomainType;
    } && RefCountedObject<A>)
  bool adaptRead(IntrusivePtr<A> adapter) const noexcept {
    return ops_->adaptRead(
        instance_, detail::AdapterStorage::forRead(std::move(adapter)));
  }

  template <WriteAdapter A>
    requires(!requires {
      typename A::ExecutionDomainType;
    } && !detail::HasCountBase<A>)
  bool adaptWrite(A& adapter) const noexcept {
    return ops_->adaptWrite(
        instance_, detail::AdapterStorage::forWrite(adapter));
  }

  template <WriteAdapter A>
    requires(!requires {
      typename A::ExecutionDomainType;
    } && RefCountedObject<A>)
  bool adaptWrite(IntrusivePtr<A> adapter) const noexcept {
    return ops_->adaptWrite(
        instance_, detail::AdapterStorage::forWrite(std::move(adapter)));
  }

  void fireException(folly::exception_wrapper&& exception) const noexcept {
    ops_->fireException(instance_, std::move(exception));
  }

  void activate() const noexcept { ops_->activate(instance_); }
  void deactivate() const noexcept { ops_->deactivate(instance_); }
  void close() const noexcept { ops_->close(instance_); }
  void onReadReady() const noexcept { ops_->onReadReady(instance_); }
  void onWriteReady() const noexcept { ops_->onWriteReady(instance_); }

  // Fails with CHECK when the target has no allocation capability.
  BytesPtr allocate(std::size_t size) const noexcept {
    return ops_->allocate(instance_, size);
  }

  bool inRunningDomainThread() const noexcept {
    return ops_->inRunningDomainThread(instance_);
  }

  // The pipeline owns the domain. A mismatched domain type fails with CHECK.
  template <ExecutionDomain D>
  D& executionDomain() const noexcept {
    return *static_cast<D*>(ops_->executionDomain(instance_, typeid(D)));
  }

  PipelineGuard guard() const noexcept;

  template <typename EventSet>
    requires kIsEventSet<EventSet>
  PipelineEventPublisherRef<EventSet> bindEvents() const noexcept;

 private:
  struct Ops {
    Result (*fireRead)(void*, TypeErasedBox&&) noexcept;
    Result (*fireWrite)(void*, TypeErasedBox&&) noexcept;
    Result (*fireReadFused)(void*, TypeErasedBox&&) noexcept;
    Result (*fireWriteFused)(void*, TypeErasedBox&&) noexcept;
    void (*fireBoundEventFused)(void*, BoundEventRoute, const void*) noexcept;
    bool (*registerCloseLink)(void*, detail::FusedCloseNode*) noexcept;
    bool (*adaptRead)(void*, detail::AdapterStorage) noexcept;
    bool (*adaptWrite)(void*, detail::AdapterStorage) noexcept;
    void (*fireException)(void*, folly::exception_wrapper&&) noexcept;
    void (*activate)(void*) noexcept;
    void (*deactivate)(void*) noexcept;
    void (*close)(void*) noexcept;
    void (*onReadReady)(void*) noexcept;
    void (*onWriteReady)(void*) noexcept;
    BytesPtr (*allocate)(void*, std::size_t) noexcept;
    void* (*executionDomain)(void*, const std::type_info&) noexcept;
    void* (*tryExecutionDomain)(void*, const std::type_info&) noexcept;
    bool (*sameDomain)(
        void*,
        void*,
        void* (*)(void*, const std::type_info&) noexcept) noexcept;
    bool (*inRunningDomainThread)(void*) noexcept;
    BoundEventRoute (*bindEvent)(void*, EventKey) noexcept;
    void (*fireBoundEvent)(void*, BoundEventRoute, const void*) noexcept;
    void (*constructGuard)(void*, void*) noexcept;
    void (*moveGuard)(void*, void*) noexcept;
    void (*destroyGuard)(void*) noexcept;
  };

  BoundEventRoute bindEvent(EventKey key) const noexcept {
    return ops_->bindEvent(instance_, key);
  }

  void fireBoundEvent(
      BoundEventRoute route, const void* payload) const noexcept {
    ops_->fireBoundEvent(instance_, route, payload);
  }

  void* instance_{nullptr};
  const Ops* ops_{nullptr};

  friend class PipelineGuard;
  friend class PipelineOwner;
  friend class PipelineFusor;
  template <typename>
  friend class PipelineEventPublisherRef;

  template <PipelineRefTarget P>
  static const Ops& opsFor() noexcept {
    using Guard = typename P::Guard;
    static_assert(sizeof(Guard) <= sizeof(void*));
    static_assert(alignof(Guard) <= alignof(void*));
    constexpr bool kFuseable = requires(
        P& pipeline,
        TypeErasedBox&& message,
        BoundEventRoute route,
        const void* payload,
        detail::FusedCloseNode* node) {
      {
        pipeline.fireReadFused(std::move(message))
      } noexcept -> std::same_as<Result>;
      {
        pipeline.fireWriteFused(std::move(message))
      } noexcept -> std::same_as<Result>;
      {
        pipeline.fireBoundEventFused(route, payload)
      } noexcept -> std::same_as<void>;
      { pipeline.registerCloseLink(node) } noexcept -> std::same_as<bool>;
    };
    static const Ops ops{
        .fireRead =
            +[](void* p, TypeErasedBox&& message) noexcept {
              return static_cast<P*>(p)->fireRead(std::move(message));
            },
        .fireWrite =
            +[](void* p, TypeErasedBox&& message) noexcept {
              return static_cast<P*>(p)->fireWrite(std::move(message));
            },
        .fireReadFused = []() noexcept -> Result (*)(
                                           void*, TypeErasedBox&&) noexcept {
          if constexpr (kFuseable) {
            return +[](void* p, TypeErasedBox&& message) noexcept {
              return static_cast<P*>(p)->fireReadFused(std::move(message));
            };
          } else {
            return nullptr;
          }
        }(),
        .fireWriteFused = []() noexcept -> Result (*)(
                                            void*, TypeErasedBox&&) noexcept {
          if constexpr (kFuseable) {
            return +[](void* p, TypeErasedBox&& message) noexcept {
              return static_cast<P*>(p)->fireWriteFused(std::move(message));
            };
          } else {
            return nullptr;
          }
        }(),
        .fireBoundEventFused = []() noexcept
            -> void (*)(void*, BoundEventRoute, const void*) noexcept {
          if constexpr (kFuseable) {
            return +[](void* p,
                       BoundEventRoute route,
                       const void* payload) noexcept {
              static_cast<P*>(p)->fireBoundEventFused(route, payload);
            };
          } else {
            return nullptr;
          }
        }(),
        .registerCloseLink =
            []() noexcept -> bool (*)(void*, detail::FusedCloseNode*) noexcept {
          if constexpr (kFuseable) {
            return +[](void* p, detail::FusedCloseNode* node) noexcept {
              return static_cast<P*>(p)->registerCloseLink(node);
            };
          } else {
            return nullptr;
          }
        }(),
        .adaptRead =
            +[](void* p, detail::AdapterStorage adapter) noexcept {
              if constexpr (requires(P& pipeline) {
                              {
                                pipeline.bindReadAdapter(std::move(adapter))
                              } noexcept -> std::same_as<bool>;
                            }) {
                return static_cast<P*>(p)->bindReadAdapter(std::move(adapter));
              }
              return false;
            },
        .adaptWrite =
            +[](void* p, detail::AdapterStorage adapter) noexcept {
              if constexpr (requires(P& pipeline) {
                              {
                                pipeline.bindWriteAdapter(std::move(adapter))
                              } noexcept -> std::same_as<bool>;
                            }) {
                return static_cast<P*>(p)->bindWriteAdapter(std::move(adapter));
              }
              return false;
            },
        .fireException =
            +[](void* p, folly::exception_wrapper&& exception) noexcept {
              static_cast<P*>(p)->fireException(std::move(exception));
            },
        .activate = +[](void* p) noexcept { static_cast<P*>(p)->activate(); },
        .deactivate =
            +[](void* p) noexcept { static_cast<P*>(p)->deactivate(); },
        .close = +[](void* p) noexcept { static_cast<P*>(p)->close(); },
        .onReadReady =
            +[](void* p) noexcept { static_cast<P*>(p)->onReadReady(); },
        .onWriteReady =
            +[](void* p) noexcept { static_cast<P*>(p)->onWriteReady(); },
        .allocate =
            +[](void* p, std::size_t size) noexcept {
              if constexpr (requires(P& pipeline) {
                              {
                                pipeline.allocate(size)
                              } noexcept -> std::same_as<BytesPtr>;
                            }) {
                return static_cast<P*>(p)->allocate(size);
              } else {
                CHECK(false) << "pipeline has no allocation capability";
                return BytesPtr{};
              }
            },
        .executionDomain =
            +[](void* p, const std::type_info& type) noexcept -> void* {
          auto& pipeline = *static_cast<P*>(p);
          if constexpr (std::same_as<P, PipelineImpl>) {
            return pipeline.contextExecutionDomain(type);
          } else {
            using Domain = detail::NativePipelineDomainType<P>;
            CHECK(type == typeid(Domain))
                << "Requested execution domain type does not match pipeline";
            return std::addressof(pipeline.executionDomain());
          }
        },
        .tryExecutionDomain =
            +[](void* p, const std::type_info& type) noexcept -> void* {
          if constexpr (std::same_as<P, PipelineImpl>) {
            (void)p;
            (void)type;
            return nullptr;
          } else {
            using Domain = detail::NativePipelineDomainType<P>;
            return type == typeid(Domain)
                ? std::addressof(static_cast<P*>(p)->executionDomain())
                : nullptr;
          }
        },
        .sameDomain =
            +[](void* lhs,
                void* rhs,
                void* (*rhsTryDomain)(
                    void*, const std::type_info&) noexcept) noexcept -> bool {
          if constexpr (std::same_as<P, PipelineImpl>) {
            (void)lhs;
            (void)rhs;
            (void)rhsTryDomain;
            return false;
          } else {
            using Domain = detail::NativePipelineDomainType<P>;
            const void* rhsDomain = rhsTryDomain(rhs, typeid(Domain));
            return rhsDomain != nullptr &&
                std::as_const(static_cast<P*>(lhs)->executionDomain()) ==
                *static_cast<const Domain*>(rhsDomain);
          }
        },
        .inRunningDomainThread =
            +[](void* p) noexcept {
              auto& pipeline = *static_cast<P*>(p);
              if constexpr (std::same_as<P, PipelineImpl>) {
                return std::as_const(pipeline).inRunningDomainThread();
              } else {
                return std::as_const(pipeline.executionDomain())
                    .inRunningDomainThread();
              }
            },
        .bindEvent =
            +[](void* p, EventKey key) noexcept {
              return static_cast<P*>(p)->bindEvent(key);
            },
        .fireBoundEvent =
            +[](void* p, BoundEventRoute route, const void* payload) noexcept {
              static_cast<P*>(p)->fireBoundEvent(route, payload);
            },
        .constructGuard =
            +[](void* storage, void* p) noexcept {
              std::construct_at(
                  static_cast<Guard*>(storage), static_cast<P*>(p));
            },
        .moveGuard =
            +[](void* to, void* from) noexcept {
              auto* source = static_cast<Guard*>(from);
              std::construct_at(static_cast<Guard*>(to), std::move(*source));
              std::destroy_at(source);
            },
        .destroyGuard =
            +[](void* storage) noexcept {
              std::destroy_at(static_cast<Guard*>(storage));
            },
    };
    return ops;
  }
};

class PipelineOwner {
 public:
  PipelineOwner() noexcept = default;
  PipelineOwner(const PipelineOwner&) = delete;
  PipelineOwner& operator=(const PipelineOwner&) = delete;

  template <PipelineRefTarget P, typename Deleter>
    requires std::is_empty_v<Deleter> && std::default_initializable<Deleter>
  explicit PipelineOwner(std::unique_ptr<P, Deleter> pipeline) noexcept {
    if (auto* instance = pipeline.release()) {
      pipeline_ = PipelineRef(*instance);
      destroy_ = +[](void* p) noexcept { Deleter{}(static_cast<P*>(p)); };
    }
  }

  template <PipelineRefTarget P, typename Deleter>
    requires std::is_empty_v<Deleter> && std::default_initializable<Deleter>
  PipelineOwner& operator=(std::unique_ptr<P, Deleter> pipeline) noexcept {
    PipelineOwner replacement(std::move(pipeline));
    *this = std::move(replacement);
    return *this;
  }

  PipelineOwner(PipelineOwner&& other) noexcept
      : pipeline_(std::exchange(other.pipeline_, {})),
        destroy_(std::exchange(other.destroy_, nullptr)) {}

  PipelineOwner& operator=(PipelineOwner&& other) noexcept {
    if (this != &other) {
      reset();
      pipeline_ = std::exchange(other.pipeline_, {});
      destroy_ = std::exchange(other.destroy_, nullptr);
    }
    return *this;
  }

  ~PipelineOwner() { reset(); }

  explicit operator bool() const noexcept {
    return static_cast<bool>(pipeline_);
  }

  const PipelineRef* operator->() const noexcept { return &pipeline_; }
  PipelineRef get() const noexcept { return pipeline_; }
  PipelineRef ref() const noexcept { return pipeline_; }

  void reset() noexcept {
    auto pipeline = std::exchange(pipeline_, {});
    auto* destroy = std::exchange(destroy_, nullptr);
    if (destroy != nullptr) {
      destroy(pipeline.instance_);
    }
  }

 private:
  PipelineRef pipeline_;
  void (*destroy_)(void*) noexcept {nullptr};
};

static_assert(sizeof(PipelineOwner) == 3 * sizeof(void*));

class PipelineGuard {
 public:
  PipelineGuard() noexcept = default;
  PipelineGuard(const PipelineGuard&) = delete;
  PipelineGuard& operator=(const PipelineGuard&) = delete;

  PipelineGuard(PipelineGuard&& other) noexcept
      : ops_(std::exchange(other.ops_, nullptr)) {
    if (ops_ != nullptr) {
      ops_->moveGuard(&storage_, &other.storage_);
    }
  }

  PipelineGuard& operator=(PipelineGuard&& other) noexcept {
    if (this != &other) {
      reset();
      ops_ = std::exchange(other.ops_, nullptr);
      if (ops_ != nullptr) {
        ops_->moveGuard(&storage_, &other.storage_);
      }
    }
    return *this;
  }

  ~PipelineGuard() { reset(); }

  explicit operator bool() const noexcept { return ops_ != nullptr; }

  void reset() noexcept {
    const auto* ops = std::exchange(ops_, nullptr);
    if (ops != nullptr) {
      ops->destroyGuard(&storage_);
    }
  }

 private:
  explicit PipelineGuard(const PipelineRef& pipeline) noexcept
      : ops_(pipeline.ops_) {
    if (ops_ != nullptr) {
      ops_->constructGuard(&storage_, pipeline.instance_);
    }
  }

  alignas(void*) std::byte storage_[sizeof(void*)]{};
  const PipelineRef::Ops* ops_{nullptr};

  friend class PipelineRef;
};

inline PipelineGuard PipelineRef::guard() const noexcept {
  return PipelineGuard(*this);
}

template <PipelineEvent... Evs>
class PipelineEventPublisherRef<Events<Evs...>> {
 public:
  PipelineEventPublisherRef() noexcept = default;

  template <PipelineEvent E>
    requires(
        (std::same_as<E, Evs> || ...) && std::is_void_v<typename E::Payload>)
  void fire() const noexcept {
    pipeline_.fireBoundEvent(
        routes_[Events<Evs...>::template index<E>], nullptr);
  }

  template <PipelineEvent E>
    requires(
        (std::same_as<E, Evs> || ...) && (!std::is_void_v<typename E::Payload>))
  void fire(const typename E::Payload& payload) const noexcept {
    pipeline_.fireBoundEvent(
        routes_[Events<Evs...>::template index<E>], &payload);
  }

 private:
  explicit PipelineEventPublisherRef(PipelineRef pipeline) noexcept
      : pipeline_(pipeline), routes_{pipeline.bindEvent(eventKey<Evs>())...} {}

  PipelineRef pipeline_;
  std::array<BoundEventRoute, sizeof...(Evs)> routes_{};

  friend class PipelineRef;
};

template <typename EventSet>
  requires kIsEventSet<EventSet>
PipelineEventPublisherRef<EventSet> PipelineRef::bindEvents() const noexcept {
  return PipelineEventPublisherRef<EventSet>{*this};
}

static_assert(sizeof(PipelineGuard) == 2 * sizeof(void*));
static_assert(sizeof(PipelineRef) == 2 * sizeof(void*));

namespace detail {

struct FusedHotPair {
  using FireFn = Result (*)(void*, TypeErasedBox&&) noexcept;
  void* instance{nullptr};
  FireFn fn{nullptr};
};

} // namespace detail

// Direct type-erased inbound dispatch link negotiated through PipelineRef::Ops.
// Hot fields (instance, fn) sit at offset 0..15 with no Ops* indirection. When
// fused, target's close() swaps fn to closedRead via the cold close registry
// and skips per-hop isClosed() checks and per-pipeline guardCount_ RFO writes.
class FusedReadLink : private detail::FusedHotPair,
                      private detail::FusedCloseNode {
 public:
  using FireFn = detail::FusedHotPair::FireFn;

  FusedReadLink() noexcept : detail::FusedHotPair{nullptr, &closedRead} {}
  ~FusedReadLink() { reset(); }

  FusedReadLink(const FusedReadLink&) = delete;
  FusedReadLink& operator=(const FusedReadLink&) = delete;

  FusedReadLink(FusedReadLink&& other) noexcept
      : detail::FusedHotPair{
            std::exchange(other.instance, nullptr),
            std::exchange(other.fn, &closedRead)} {
    detail::FusedCloseRegistry::relink(
        instance,
        static_cast<detail::FusedCloseNode*>(&other),
        static_cast<detail::FusedCloseNode*>(this));
  }

  FusedReadLink& operator=(FusedReadLink&& other) noexcept {
    if (this != &other) {
      reset();
      instance = std::exchange(other.instance, nullptr);
      fn = std::exchange(other.fn, &closedRead);
      detail::FusedCloseRegistry::relink(
          instance,
          static_cast<detail::FusedCloseNode*>(&other),
          static_cast<detail::FusedCloseNode*>(this));
    }
    return *this;
  }

  explicit operator bool() const noexcept { return instance != nullptr; }
  bool isFused() const noexcept { return this->invalidate != nullptr; }

  Result fire(TypeErasedBox&& message) const noexcept {
    FusedDispatchScope scope;
    return fn(instance, std::move(message));
  }

  // Caller guarantees an enclosing FusedDispatchScope is active on this thread.
  Result fireWithinScope(TypeErasedBox&& message) const noexcept {
    DCHECK(!isFused() || detail::FusedDispatchEpoch::active());
    return fn(instance, std::move(message));
  }

  void reset() noexcept {
    detail::FusedCloseRegistry::unregisterLink(
        instance, static_cast<detail::FusedCloseNode*>(this));
    instance = nullptr;
    fn = &closedRead;
  }

 private:
  friend class PipelineFusor;

  static Result closedRead(void*, TypeErasedBox&&) noexcept {
    return Result::Error;
  }

  static void invalidateNode(detail::FusedCloseNode* node) noexcept {
    auto* self = static_cast<FusedReadLink*>(node);
    self->instance = nullptr;
    self->fn = &closedRead;
  }
};

static_assert(sizeof(FusedReadLink) == 4 * sizeof(void*));

// Direct type-erased outbound dispatch link negotiated through
// PipelineRef::Ops.
class FusedWriteLink : private detail::FusedHotPair,
                       private detail::FusedCloseNode {
 public:
  using FireFn = detail::FusedHotPair::FireFn;

  FusedWriteLink() noexcept : detail::FusedHotPair{nullptr, &closedWrite} {}
  ~FusedWriteLink() { reset(); }

  FusedWriteLink(const FusedWriteLink&) = delete;
  FusedWriteLink& operator=(const FusedWriteLink&) = delete;

  FusedWriteLink(FusedWriteLink&& other) noexcept
      : detail::FusedHotPair{
            std::exchange(other.instance, nullptr),
            std::exchange(other.fn, &closedWrite)} {
    detail::FusedCloseRegistry::relink(
        instance,
        static_cast<detail::FusedCloseNode*>(&other),
        static_cast<detail::FusedCloseNode*>(this));
  }

  FusedWriteLink& operator=(FusedWriteLink&& other) noexcept {
    if (this != &other) {
      reset();
      instance = std::exchange(other.instance, nullptr);
      fn = std::exchange(other.fn, &closedWrite);
      detail::FusedCloseRegistry::relink(
          instance,
          static_cast<detail::FusedCloseNode*>(&other),
          static_cast<detail::FusedCloseNode*>(this));
    }
    return *this;
  }

  explicit operator bool() const noexcept { return instance != nullptr; }
  bool isFused() const noexcept { return this->invalidate != nullptr; }

  Result fire(TypeErasedBox&& message) const noexcept {
    FusedDispatchScope scope;
    return fn(instance, std::move(message));
  }

  Result fireWithinScope(TypeErasedBox&& message) const noexcept {
    DCHECK(!isFused() || detail::FusedDispatchEpoch::active());
    return fn(instance, std::move(message));
  }

  void reset() noexcept {
    detail::FusedCloseRegistry::unregisterLink(
        instance, static_cast<detail::FusedCloseNode*>(this));
    instance = nullptr;
    fn = &closedWrite;
  }

 private:
  friend class PipelineFusor;

  static Result closedWrite(void*, TypeErasedBox&&) noexcept {
    return Result::Error;
  }

  static void invalidateNode(detail::FusedCloseNode* node) noexcept {
    auto* self = static_cast<FusedWriteLink*>(node);
    self->instance = nullptr;
    self->fn = &closedWrite;
  }
};

static_assert(sizeof(FusedWriteLink) == 4 * sizeof(void*));

namespace detail {

struct FusedEventHotTriple {
  using FireEventFn = void (*)(void*, BoundEventRoute, const void*) noexcept;
  void* instance{nullptr};
  FireEventFn fn{nullptr};
  BoundEventRoute route{};
};

} // namespace detail

// Direct type-erased bound event publisher link negotiated via
// PipelineRef::Ops.
template <PipelineEvent Event>
class FusedEventLink : private detail::FusedEventHotTriple,
                       private detail::FusedCloseNode {
 public:
  FusedEventLink() noexcept
      : detail::FusedEventHotTriple{nullptr, &closedEvent, {}} {}
  ~FusedEventLink() { reset(); }

  FusedEventLink(const FusedEventLink&) = delete;
  FusedEventLink& operator=(const FusedEventLink&) = delete;

  FusedEventLink(FusedEventLink&& other) noexcept
      : detail::FusedEventHotTriple{
            std::exchange(other.instance, nullptr),
            std::exchange(other.fn, &closedEvent),
            std::exchange(other.route, {})} {
    detail::FusedCloseRegistry::relink(
        instance,
        static_cast<detail::FusedCloseNode*>(&other),
        static_cast<detail::FusedCloseNode*>(this));
  }

  FusedEventLink& operator=(FusedEventLink&& other) noexcept {
    if (this != &other) {
      reset();
      instance = std::exchange(other.instance, nullptr);
      fn = std::exchange(other.fn, &closedEvent);
      route = std::exchange(other.route, {});
      detail::FusedCloseRegistry::relink(
          instance,
          static_cast<detail::FusedCloseNode*>(&other),
          static_cast<detail::FusedCloseNode*>(this));
    }
    return *this;
  }

  explicit operator bool() const noexcept { return instance != nullptr; }
  bool isFused() const noexcept { return this->invalidate != nullptr; }

  void fire() const noexcept
    requires std::is_void_v<typename Event::Payload>
  {
    FusedDispatchScope scope;
    fn(instance, route, nullptr);
  }

  void fire(const typename Event::Payload& payload) const noexcept
    requires(!std::is_void_v<typename Event::Payload>)
  {
    FusedDispatchScope scope;
    fn(instance, route, &payload);
  }

  void fireWithinScope() const noexcept
    requires std::is_void_v<typename Event::Payload>
  {
    DCHECK(!isFused() || detail::FusedDispatchEpoch::active());
    fn(instance, route, nullptr);
  }

  void fireWithinScope(const typename Event::Payload& payload) const noexcept
    requires(!std::is_void_v<typename Event::Payload>)
  {
    DCHECK(!isFused() || detail::FusedDispatchEpoch::active());
    fn(instance, route, &payload);
  }

  void reset() noexcept {
    detail::FusedCloseRegistry::unregisterLink(
        instance, static_cast<detail::FusedCloseNode*>(this));
    instance = nullptr;
    fn = &closedEvent;
    route = {};
  }

 private:
  friend class PipelineFusor;

  static void closedEvent(void*, BoundEventRoute, const void*) noexcept {}

  static void invalidateNode(detail::FusedCloseNode* node) noexcept {
    auto* self = static_cast<FusedEventLink*>(node);
    self->instance = nullptr;
    self->fn = &closedEvent;
    self->route = {};
  }
};

// Negotiates direct fused dispatch across type-erased PipelineRef boundaries.
class PipelineFusor {
 public:
  static bool canFuseSameDomain(
      PipelineRef upstream, PipelineRef downstream) noexcept {
    if (!upstream || !downstream) {
      return false;
    }
    return upstream.ops_->sameDomain(
        upstream.instance_,
        downstream.instance_,
        downstream.ops_->tryExecutionDomain);
  }

  static FusedReadLink fuseRead(PipelineRef target) noexcept {
    FusedReadLink link;
    if (!target) {
      return link;
    }
    if (target.ops_->fireReadFused != nullptr &&
        target.ops_->registerCloseLink != nullptr) {
      link.invalidate = &FusedReadLink::invalidateNode;
      if (target.ops_->registerCloseLink(
              target.instance_, static_cast<detail::FusedCloseNode*>(&link))) {
        link.instance = target.instance_;
        link.fn = target.ops_->fireReadFused;
      } else {
        link.invalidate = nullptr;
      }
      return link;
    }
    link.instance = target.instance_;
    link.fn = target.ops_->fireRead;
    return link;
  }

  static FusedReadLink fuseRead(
      PipelineRef upstream, PipelineRef downstream) noexcept {
    if (canFuseSameDomain(upstream, downstream)) {
      return fuseRead(downstream);
    }
    FusedReadLink link;
    if (downstream) {
      link.instance = downstream.instance_;
      link.fn = downstream.ops_->fireRead;
    }
    return link;
  }

  static FusedWriteLink fuseWrite(PipelineRef target) noexcept {
    FusedWriteLink link;
    if (!target) {
      return link;
    }
    if (target.ops_->fireWriteFused != nullptr &&
        target.ops_->registerCloseLink != nullptr) {
      link.invalidate = &FusedWriteLink::invalidateNode;
      if (target.ops_->registerCloseLink(
              target.instance_, static_cast<detail::FusedCloseNode*>(&link))) {
        link.instance = target.instance_;
        link.fn = target.ops_->fireWriteFused;
      } else {
        link.invalidate = nullptr;
      }
      return link;
    }
    link.instance = target.instance_;
    link.fn = target.ops_->fireWrite;
    return link;
  }

  static FusedWriteLink fuseWrite(
      PipelineRef upstream, PipelineRef downstream) noexcept {
    if (canFuseSameDomain(upstream, downstream)) {
      return fuseWrite(downstream);
    }
    FusedWriteLink link;
    if (downstream) {
      link.instance = downstream.instance_;
      link.fn = downstream.ops_->fireWrite;
    }
    return link;
  }

  template <PipelineEvent Event>
  static FusedEventLink<Event> fuseEvent(PipelineRef target) noexcept {
    FusedEventLink<Event> link;
    if (!target) {
      return link;
    }
    const BoundEventRoute bound = target.bindEvent(eventKey<Event>());
    if (target.ops_->fireBoundEventFused != nullptr &&
        target.ops_->registerCloseLink != nullptr) {
      link.invalidate = &FusedEventLink<Event>::invalidateNode;
      if (target.ops_->registerCloseLink(
              target.instance_, static_cast<detail::FusedCloseNode*>(&link))) {
        link.instance = target.instance_;
        link.fn = target.ops_->fireBoundEventFused;
        link.route = bound;
      } else {
        link.invalidate = nullptr;
      }
      return link;
    }
    link.instance = target.instance_;
    link.fn = target.ops_->fireBoundEvent;
    link.route = bound;
    return link;
  }

  template <PipelineEvent Event>
  static FusedEventLink<Event> fuseEvent(
      PipelineRef upstream, PipelineRef downstream) noexcept {
    if (canFuseSameDomain(upstream, downstream)) {
      return fuseEvent<Event>(downstream);
    }
    FusedEventLink<Event> link;
    if (downstream) {
      link.instance = downstream.instance_;
      link.fn = downstream.ops_->fireBoundEvent;
      link.route = downstream.bindEvent(eventKey<Event>());
    }
    return link;
  }
};

} // namespace apache::thrift::fast_thrift::channel_pipeline

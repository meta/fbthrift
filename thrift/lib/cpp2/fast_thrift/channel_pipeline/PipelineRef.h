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
#include <folly/ExceptionWrapper.h>
#include <folly/Executor.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineAdapter.h>

#include <array>
#include <concepts>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <typeinfo>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline {
class PipelineImpl;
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

} // namespace detail

template <typename P, typename D = EvbExecutionDomain>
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

  template <typename P>
    requires PipelineRefTarget<P, void>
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

  // Registration requires an inactive, unguarded pipeline with adapter
  // support. Rejection leaves the binding intact. The adapter must outlive
  // every invocation, including dispatch while a guard retains the pipeline
  // after owner release. Guards do not retain external adapters.
  template <ReadAdapter A>
    requires(!requires { typename A::ExecutionDomainType; })
  bool adaptRead(A& adapter) const noexcept {
    return ops_->adaptRead(instance_, detail::AdapterStorage::forRead(adapter));
  }

  // Owning overloads keep adapters alive through guarded destruction and
  // handler teardown. Rejection (including a null pointer) preserves the
  // binding and destroys the candidate.
  template <ReadAdapter A>
    requires(!requires { typename A::ExecutionDomainType; })
  bool adaptRead(std::unique_ptr<A> adapter) const noexcept {
    return ops_->adaptRead(
        instance_, detail::AdapterStorage::forRead(std::move(adapter)));
  }

  template <WriteAdapter A>
    requires(!requires { typename A::ExecutionDomainType; })
  bool adaptWrite(A& adapter) const noexcept {
    return ops_->adaptWrite(
        instance_, detail::AdapterStorage::forWrite(adapter));
  }

  template <WriteAdapter A>
    requires(!requires { typename A::ExecutionDomainType; })
  bool adaptWrite(std::unique_ptr<A> adapter) const noexcept {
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

  // Null when the target's execution domain has no EventBase.
  folly::EventBase* eventBase() const noexcept {
    return ops_->eventBase(instance_);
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
    bool (*inRunningDomainThread)(void*) noexcept;
    folly::EventBase* (*eventBase)(void*) noexcept;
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
  template <typename>
  friend class PipelineEventPublisherRef;

  template <typename P>
    requires PipelineRefTarget<P, void>
  static const Ops& opsFor() noexcept {
    using Guard = typename P::Guard;
    static_assert(sizeof(Guard) <= sizeof(void*));
    static_assert(alignof(Guard) <= alignof(void*));
    static const Ops ops{
        .fireRead =
            +[](void* p, TypeErasedBox&& message) noexcept {
              return static_cast<P*>(p)->fireRead(std::move(message));
            },
        .fireWrite =
            +[](void* p, TypeErasedBox&& message) noexcept {
              return static_cast<P*>(p)->fireWrite(std::move(message));
            },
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
        .eventBase = +[](void* p) noexcept -> folly::EventBase* {
          auto& pipeline = *static_cast<P*>(p);
          if constexpr (std::same_as<P, PipelineImpl>) {
            return pipeline.eventBase();
          } else if constexpr (detail::NativePipelineDomain<
                                   P,
                                   EvbExecutionDomain>) {
            return pipeline.executionDomain().getExecutor();
          } else {
            return nullptr;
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

  template <typename P, typename Deleter>
    requires PipelineRefTarget<P, void> && std::is_empty_v<Deleter> &&
      std::default_initializable<Deleter>
  explicit PipelineOwner(std::unique_ptr<P, Deleter> pipeline) noexcept {
    if (auto* instance = pipeline.release()) {
      pipeline_ = PipelineRef(*instance);
      destroy_ = +[](void* p) noexcept { Deleter{}(static_cast<P*>(p)); };
    }
  }

  template <typename P, typename Deleter>
    requires PipelineRefTarget<P, void> && std::is_empty_v<Deleter> &&
      std::default_initializable<Deleter>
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

} // namespace apache::thrift::fast_thrift::channel_pipeline

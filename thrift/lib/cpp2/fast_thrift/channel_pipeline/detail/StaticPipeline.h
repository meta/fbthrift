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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EndpointAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/EndpointSource.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedRun.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticSegment.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ReadyPass.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ReadyWaiters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticEvents.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandlerSpec.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandlerStorage.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticPipelineResources.h>

#include <glog/logging.h>
#include <folly/CPortability.h>
#include <folly/CppAttributes.h>
#include <folly/Function.h>
#include <folly/Utility.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <
    typename HeadHandler,
    typename TailHandler,
    typename Allocator,
    typename StateTuple,
    typename StaticHandlerConfig,
    typename Policy = StaticPipelinePolicy<>,
    typename... Specs>
class StaticPipelineImpl final {
  using D = typename Policy::ExecutionDomainType;

 public:
  using Self = StaticPipelineImpl;
  static constexpr bool kUniformHandlers = Policy::uniformHandlers;
  static constexpr bool kHasHeadEndpoint =
      !kUniformHandlers && !std::same_as<HeadHandler, NoStaticPipelineEndpoint>;
  static constexpr bool kHasTailEndpoint =
      !kUniformHandlers && !std::same_as<TailHandler, NoStaticPipelineEndpoint>;
  using Resources = std::conditional_t<
      kUniformHandlers,
      typename Policy::Resources,
      StaticPipelineEndpointResources<
          HeadHandler,
          TailHandler,
          Allocator,
          StateTuple,
          Policy>>;
  static_assert(
      std::is_same_v<
          decltype(Resources::bindings_),
          StaticPipelineBinding<Policy::enableBinding>>,
      "the resources must bind adapters exactly when Policy::enableBinding is "
      "true");
  using Readiness =
      std::conditional_t<kUniformHandlers, IntrusiveReadyWaiters, ReadyWaiters>;
  using ExecutionDomainType = typename Resources::ExecutionDomainType;
  static constexpr std::size_t kHandlerCount = sizeof...(Specs);
  static constexpr bool kHasStaticHandlers =
      ErasedRun<StaticHandlerConfig>::kHasStaticHandlers;
  static_assert(
      !kUniformHandlers || (kHandlerCount > 0 && !kHasStaticHandlers));
  static constexpr bool kHasStaticSegments =
      ErasedRun<StaticHandlerConfig>::kHasStaticSegments;
  static constexpr bool kHasErasedHandlers =
      ErasedRun<StaticHandlerConfig>::kHasErasedHandlers;
  static constexpr std::size_t kStaticHandlerIndex =
      ErasedRun<StaticHandlerConfig>::kStaticHandlerIndex;
  static_assert(!kHasStaticHandlers || kStaticHandlerIndex <= kHandlerCount);
  using EndpointContext =
      StaticContext<Self, D, kHandlerCount, 0, StateTuple, /*IsEndpoint=*/true>;

  class Guard {
   public:
    explicit Guard(Self* pipeline) noexcept : pipeline_(pipeline) {
      if (pipeline_ != nullptr) {
        ++pipeline_->guardCount_;
      }
    }
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    Guard(Guard&& other) noexcept
        : pipeline_(std::exchange(other.pipeline_, nullptr)) {}
    Guard& operator=(Guard&&) = delete;
    ~Guard() {
      if (pipeline_ != nullptr && --pipeline_->guardCount_ == 0 &&
          pipeline_->destroyPending_) {
        if (detail::FusedDispatchEpoch::active()) [[unlikely]] {
          pipeline_->scheduleDeferredDestroy();
        } else {
          pipeline_->destroyNow();
        }
      }
    }

   private:
    Self* pipeline_;
  };

  struct Deleter {
    void operator()(Self* pipeline) const noexcept {
      if (pipeline != nullptr) {
        pipeline->destroy();
      }
    }
  };
  using Ptr = std::unique_ptr<Self, Deleter>;

  template <typename FactoryTuple>
  StaticPipelineImpl(
      D domain,
      EndpointSource headSource,
      EndpointSource tailSource,
      EndpointSource allocatorSource,
      StateTuple&& state,
      FactoryTuple& factories,
      std::vector<ErasedStaticHandler>&& staticHandlers,
      std::vector<ErasedStaticSegment>&& staticSegments)
    requires(!kUniformHandlers &&
             ValidEndpointPair<
                 HeadHandler,
                 TailHandler,
                 EndpointContext,
                 /*AllowTailContextOnAdded=*/true>)
      : resources_(
            std::move(domain),
            headSource,
            tailSource,
            allocatorSource,
            std::move(state)),
        handlers_(this, factories),
        staticHandlers_(std::move(staticHandlers)),
        staticSegments_(std::move(staticSegments)),
        endpointContext_(this) {
    // Construct any pipeline-owned endpoints in place; external components keep
    // the raw pointer set above.
    if constexpr (Policy::ownHead) {
      if (headSource.ops) {
        resources_.headHandler_ = resources_.ownedHead_.construct(headSource);
      }
    } else {
      CHECK(headSource.ops == nullptr)
          << "static pipeline head ownership is disabled";
    }
    if constexpr (Policy::ownTail) {
      if (tailSource.ops) {
        resources_.tailHandler_ = resources_.ownedTail_.construct(tailSource);
      }
    } else {
      CHECK(tailSource.ops == nullptr)
          << "static pipeline tail ownership is disabled";
    }
    if constexpr (Policy::ownAllocator) {
      if (allocatorSource.ops) {
        resources_.allocator_ =
            resources_.ownedAllocator_.construct(allocatorSource);
      }
    } else {
      CHECK(allocatorSource.ops == nullptr)
          << "static pipeline allocator ownership is disabled";
    }
    erasedRun().bindStaticHandlerContexts(this);
  }

  template <typename FactoryTuple>
  StaticPipelineImpl(Resources resources, FactoryTuple& factories)
    requires(kUniformHandlers)
      : resources_(std::move(resources)),
        handlers_(this, factories),
        staticHandlers_({}),
        staticSegments_({}),
        endpointContext_(this) {}

  StaticPipelineImpl(const StaticPipelineImpl&) = delete;
  StaticPipelineImpl& operator=(const StaticPipelineImpl&) = delete;
  StaticPipelineImpl(StaticPipelineImpl&&) = delete;
  StaticPipelineImpl& operator=(StaticPipelineImpl&&) = delete;

  void finishBuild() noexcept { callHandlerAdded(); }

  void activate() noexcept {
    Guard guard(this);
    if (state_ != State::Inactive) {
      return;
    }
    state_ = State::Active;
    notifyWriteAdapter<&AdapterStorage::onPipelineActive>();
    if (state_ != State::Active) {
      return;
    }
    if constexpr (kHasHeadEndpoint) {
      resources_.headHandler_->onPipelineActive();
    }
    handlers_.template activate<kHasStaticHandlers, kStaticHandlerIndex>(
        [this] { erasedRun().activateStaticHandlers(); });
    if constexpr (kHasTailEndpoint) {
      resources_.tailHandler_->onPipelineActive();
    }
    if (state_ == State::Active) {
      notifyReadAdapter<&AdapterStorage::onPipelineActive>();
    }
  }

  void deactivate() noexcept {
    Guard guard(this);
    deactivateImpl(State::Inactive);
  }

  Result fireRead(TypeErasedBox&& msg) noexcept {
    if (isClosed()) [[unlikely]] {
      return Result::Error;
    }
    Guard guard(this);
    return fireReadFrom<0>(std::move(msg));
  }

  Result fireWrite(TypeErasedBox&& msg) noexcept {
    if (isClosed()) [[unlikely]] {
      return Result::Error;
    }
    Guard guard(this);
    return fireWriteFrom<kHandlerCount>(std::move(msg));
  }

  // Unguarded hot entry points invoked through FusedReadLink / FusedWriteLink.
  // Callers hold FusedDispatchScope (preventing synchronous delete on reentrant
  // close) and close() swaps fused links to closedFn before teardown.
  Result fireReadFused(TypeErasedBox&& msg) noexcept {
    return fireReadFrom<0>(std::move(msg));
  }

  Result fireWriteFused(TypeErasedBox&& msg) noexcept {
    return fireWriteFrom<kHandlerCount>(std::move(msg));
  }

  bool registerCloseLink(detail::FusedCloseNode* node) noexcept {
    if (isClosed()) [[unlikely]] {
      return false;
    }
    hasFusedCloseLinks_ = true;
    detail::FusedCloseRegistry::registerLink(this, node);
    return true;
  }

  void fireException(folly::exception_wrapper&& e) noexcept {
    if (isClosed()) [[unlikely]] {
      return;
    }
    Guard guard(this);
    fireExceptionFrom<0>(std::move(e));
  }

  template <std::size_t Index>
  Result fireReadFrom(TypeErasedBox&& msg) noexcept {
    if constexpr (kHasStaticHandlers && Index == kStaticHandlerIndex) {
      if constexpr (kHasStaticSegments) {
        return staticSegments_.segments().front().onReadFirst(std::move(msg));
      } else {
        if (staticHandlers_.allReadSteps()) [[likely]] {
          return erasedRun().fireReadStaticSteps(*this, std::move(msg));
        }
        return erasedRun().fireReadFromStaticHandlerSlow(
            *this, 0, std::move(msg));
      }
    } else {
      return fireReadTypedAt<Index>(std::move(msg));
    }
  }

  template <std::size_t Index>
  Result fireReadTypedAt(TypeErasedBox&& msg) noexcept {
    if constexpr (Index == kHandlerCount) {
      if constexpr (!kHasTailEndpoint) {
        return invokeAdapter<true>(std::move(msg));
      } else {
        return resources_.tailHandler_->onRead(
            endpointContext_, std::move(msg));
      }
    } else {
      auto& slot = handlerAt<Index>();
      using H = typename std::remove_reference_t<decltype(slot)>::Handler;
      using Context = typename std::remove_reference_t<decltype(slot)>::Context;
      if constexpr (kHandlesRead<H, Context>) {
        return slot.handler().onRead(slot.context(), std::move(msg));
      } else {
        return fireReadFrom<Index + 1>(std::move(msg));
      }
    }
  }

  template <std::size_t Count>
  Result fireWriteFrom(TypeErasedBox&& msg) noexcept {
    if constexpr (kHasStaticHandlers && Count == kStaticHandlerIndex) {
      if constexpr (kHasStaticSegments) {
        return staticSegments_.segments().back().onWriteLast(std::move(msg));
      } else {
        if (staticHandlers_.allWriteSteps()) [[likely]] {
          staticHandlers_.runWriteSteps(msg);
          return fireWriteTypedAt<kStaticHandlerIndex>(std::move(msg));
        }
        return erasedRun().fireWriteFromStaticHandlerSlow(
            *this, erasedRun().staticHandlerCount(), std::move(msg));
      }
    } else {
      return fireWriteTypedAt<Count>(std::move(msg));
    }
  }

  template <std::size_t Count>
  Result fireWriteTypedAt(TypeErasedBox&& msg) noexcept {
    if constexpr (Count == 0) {
      if constexpr (!kHasHeadEndpoint) {
        return invokeAdapter<false>(std::move(msg));
      } else {
        return resources_.headHandler_->onWrite(
            endpointContext_, std::move(msg));
      }
    } else {
      auto& slot = handlerAt<Count - 1>();
      using H = typename std::remove_reference_t<decltype(slot)>::Handler;
      using Context = typename std::remove_reference_t<decltype(slot)>::Context;
      if constexpr (kHandlesWrite<H, Context>) {
        return slot.handler().onWrite(slot.context(), std::move(msg));
      } else {
        return fireWriteFrom<Count - 1>(std::move(msg));
      }
    }
  }

  template <std::size_t Index>
  void fireExceptionFrom(folly::exception_wrapper&& e) noexcept {
    if constexpr (kHasStaticHandlers && Index == kStaticHandlerIndex) {
      if constexpr (kHasStaticSegments) {
        staticSegments_.segments().front().onExceptionFirst(std::move(e));
      } else {
        erasedRun().fireExceptionFromStaticHandler(*this, 0, std::move(e));
      }
    } else {
      fireExceptionTypedAt<Index>(std::move(e));
    }
  }

  template <std::size_t Index>
  void fireExceptionTypedAt(folly::exception_wrapper&& e) noexcept {
    if constexpr (Index == kHandlerCount) {
      if constexpr (kHasTailEndpoint) {
        resources_.tailHandler_->onException(std::move(e));
      } else {
        resources_.bindings_.onExceptionPastTail(std::move(e));
      }
    } else {
      auto& slot = handlerAt<Index>();
      using H = typename std::remove_reference_t<decltype(slot)>::Handler;
      using Context = typename std::remove_reference_t<decltype(slot)>::Context;
      if constexpr (kHandlesException<H, Context>) {
        slot.handler().onException(slot.context(), std::move(e));
      } else {
        fireExceptionFrom<Index + 1>(std::move(e));
      }
    }
  }

  template <std::size_t Index>
  std::size_t contextHandlerIndex() const noexcept {
    return erasedRun().template logicalHandlerIndex<Index>();
  }

  template <std::size_t Index>
  void deactivateFromContext() noexcept {
    if constexpr (kHasStaticHandlers && Index < kStaticHandlerIndex) {
      deactivateTypedHandlers<Index + 1>();
    } else {
      deactivateFrom<Index + 1>();
    }
  }

  template <std::size_t Count>
  void deactivateFrom() noexcept {
    handlers_
        .template deactivate<Count, kHasStaticHandlers, kStaticHandlerIndex>(
            [this] {
              erasedRun().deactivateStaticHandlersFrom(
                  erasedRun().staticHandlerCount());
            });
  }

  Result sendRead(HandlerId id, TypeErasedBox&& msg) noexcept {
    Guard guard(this);
    if (auto index = erasedRun().findStaticHandler(id)) {
      return erasedRun().staticOnRead(*index, std::move(msg));
    }
    return sendReadAt<0>(id, std::move(msg));
  }
  Result sendWrite(HandlerId id, TypeErasedBox&& msg) noexcept {
    Guard guard(this);
    if (auto index = erasedRun().findStaticHandler(id)) {
      return erasedRun().staticOnWrite(*index, std::move(msg));
    }
    return sendWriteAt<0>(id, std::move(msg));
  }
  void sendException(HandlerId id, folly::exception_wrapper&& e) noexcept {
    Guard guard(this);
    if (auto index = erasedRun().findStaticHandler(id)) {
      erasedRun().staticOnException(*index, std::move(e));
      return;
    }
    sendExceptionAt<0>(id, std::move(e));
  }

  void close() noexcept {
    if (isClosed()) {
      return;
    }
    Guard guard(this);
    const bool wasActive = state_ == State::Active;
    state_ = State::Closing;
    invalidateFusedCloseLinks();
    if (wasActive || kUniformHandlers) {
      notifyReadAdapter<&AdapterStorage::onPipelineInactive>();
      if constexpr (kHasTailEndpoint) {
        resources_.tailHandler_->onPipelineInactive();
      }
      deactivateFrom<kHandlerCount>();
      if constexpr (kHasHeadEndpoint) {
        resources_.headHandler_->onPipelineInactive();
      }
      notifyWriteAdapter<&AdapterStorage::onPipelineInactive>();
    }
    state_ = State::Closed;
    writeReadyWaiters_.clear();
    readReadyWaiters_.clear();
    callHandlerRemovedImpl();
  }

  FOLLY_ALWAYS_INLINE bool isClosed() const noexcept {
    return state_ == State::Closing || state_ == State::Closed;
  }
  std::size_t handlerCount() const noexcept {
    return kHandlerCount + erasedRun().staticHandlerCount();
  }
  bool hasPendingWriteReady() const noexcept {
    return !writeReadyWaiters_.empty();
  }
  bool hasPendingReadReady() const noexcept {
    return !readReadyWaiters_.empty();
  }

  ExecutionDomainType& executionDomain() noexcept
    requires(!kUniformHandlers)
  {
    return resources_.domain_;
  }
  const ExecutionDomainType& executionDomain() const noexcept
    requires(!kUniformHandlers)
  {
    return resources_.domain_;
  }

  BytesPtr allocate(std::size_t size) noexcept
    requires(
        !kUniformHandlers ||
        requires(Resources& r) { r.allocator_.allocate(size); })
  {
    if constexpr (kUniformHandlers) {
      return resources_.allocator_.allocate(size);
    } else {
      return resources_.allocator_->allocate(size);
    }
  }
  BytesPtr copyBuffer(const void* data, std::size_t size) noexcept
    requires(
        !kUniformHandlers ||
        requires(Resources& r) { r.allocator_.copyBuffer(data, size); })
  {
    if constexpr (kUniformHandlers) {
      return resources_.allocator_.copyBuffer(data, size);
    } else {
      return resources_.allocator_->copyBuffer(data, size);
    }
  }

  template <typename T>
    requires(StaticTupleTypeCount<StateTuple, T>::value == 1)
  T& state() noexcept {
    return std::get<T>(resources_.stateStorage_);
  }
  template <typename T>
    requires(StaticTupleTypeCount<StateTuple, T>::value == 1)
  const T& state() const noexcept {
    return std::get<T>(resources_.stateStorage_);
  }

  decltype(auto) taskState() noexcept
    requires(kUniformHandlers)
  {
    return (resources_.taskState_);
  }
  decltype(auto) taskState() const noexcept
    requires(kUniformHandlers)
  {
    return (resources_.taskState_);
  }
  decltype(auto) executionDomain() noexcept
    requires(kUniformHandlers)
  {
    return (resources_.executionDomain_);
  }
  decltype(auto) executionDomain() const noexcept
    requires(kUniformHandlers)
  {
    return (resources_.executionDomain_);
  }

  template <HandlerId Id>
  auto* context(HandlerTag<Id>) noexcept {
    constexpr auto index = handlerIndex<Id, 0>();
    static_assert(index < kHandlerCount, "handler ID is not in this pipeline");
    return &handlerAt<index>().context();
  }

  template <HandlerId Id>
  decltype(auto) handler(HandlerTag<Id>) noexcept {
    constexpr auto index = handlerIndex<Id, 0>();
    static_assert(index < kHandlerCount, "handler ID is not in this pipeline");
    return handlerAt<index>().handler();
  }

  template <typename EventSet>
    requires kIsEventSet<EventSet>
  auto bindEvents() noexcept {
    return StaticEventPublisherHandle<Self, EventSet>{*this};
  }

  BoundEventRoute bindEvent(EventKey key) noexcept {
    if constexpr (
        !Policy::enableBinding && kHasStaticHandlers && !kHasStaticSegments) {
      return bindStaticEventRoute(key);
    }
    return BoundEventRoute{key};
  }

  void fireBoundEventFused(
      BoundEventRoute route, const void* payload) noexcept {
    if constexpr (
        !Policy::enableBinding && kHasStaticHandlers && !kHasStaticSegments) {
      using BoundEventSlot =
          typename ErasedStaticHandlerStorage<true>::BoundEventSlot;
      const auto* slot = static_cast<const BoundEventSlot*>(route.value);
      if (slot == nullptr) [[unlikely]] {
        return;
      }
      if (slot->single.fn != nullptr) [[likely]] {
        slot->single.fn(slot->single.owner, payload);
        return;
      }
      fireBoundEventMulti(*slot, payload);
      return;
    }
    const auto key = static_cast<EventKey>(route.value);
    dispatchEvent(
        key,
        payload,
        [key, payload](auto& endpoint) noexcept {
          deliverEndpointEventByKey(endpoint, key, payload);
        },
        [key, payload](auto& slot) noexcept {
          deliverHandlerEventByKey(slot, key, payload);
        });
  }

  void fireBoundEvent(BoundEventRoute route, const void* payload) noexcept {
    if constexpr (
        !Policy::enableBinding && kHasStaticHandlers && !kHasStaticSegments) {
      using BoundEventSlot =
          typename ErasedStaticHandlerStorage<true>::BoundEventSlot;
      const auto* slot = static_cast<const BoundEventSlot*>(route.value);
      if (slot == nullptr || isClosed()) [[unlikely]] {
        return;
      }
      Guard guard(this);
      if (slot->single.fn != nullptr) [[likely]] {
        slot->single.fn(slot->single.owner, payload);
        return;
      }
      fireBoundEventMulti(*slot, payload);
      return;
    }
    fireEventByKey(static_cast<EventKey>(route.value), payload);
  }

  void fireEventByKey(EventKey key, const void* payload) noexcept {
    if (isClosed()) {
      return;
    }
    Guard guard(this);
    dispatchEvent(
        key,
        payload,
        [key, payload](auto& endpoint) noexcept {
          deliverEndpointEventByKey(endpoint, key, payload);
        },
        [key, payload](auto& slot) noexcept {
          deliverHandlerEventByKey(slot, key, payload);
        });
  }
  template <PipelineEvent E>
    requires std::is_void_v<typename E::Payload>
  void fireEvent() noexcept {
    fireEventImpl<E>(nullptr);
  }
  template <PipelineEvent E>
    requires(!std::is_void_v<typename E::Payload>)
  void fireEvent(const typename E::Payload& payload) noexcept {
    fireEventImpl<E>(&payload);
  }

  template <
      std::size_t PublisherIndex,
      PipelineEvent E,
      std::size_t RouteIndex,
      typename... Args>
  void firePublishedEvent(Args&&... args) noexcept {
    using Slot = std::remove_reference_t<decltype(handlerAt<PublisherIndex>())>;
    using PublishedEvents = typename Slot::Handler::PublishedEvents;
    static_assert(kStaticEventSetContains<PublishedEvents, E>);
    static_assert(RouteIndex == PublishedEvents::template index<E>);
    fireEvent<E>(std::forward<Args>(args)...);
  }

  template <std::size_t Index>
  void awaitWriteReady() noexcept {
    if (!isClosed()) {
      if constexpr (Index == kHandlerCount) {
        if constexpr (kHeadHandlesWriteReady) {
          writeReadyWaiters_.arm(handlerCount());
        }
      } else {
        handlers_.template awaitReady<true, Index>(
            writeReadyWaiters_,
            erasedRun().template logicalHandlerIndex<Index>());
      }
    }
  }
  template <std::size_t Index>
  void cancelAwaitWriteReady() noexcept {
    if constexpr (Index == kHandlerCount) {
      if constexpr (kHeadHandlesWriteReady) {
        writeReadyWaiters_.cancel(handlerCount());
      }
    } else {
      handlers_.template cancelReady<true, Index>(
          writeReadyWaiters_,
          erasedRun().template logicalHandlerIndex<Index>());
    }
  }
  template <std::size_t Index>
  bool isAwaitingWriteReady() const noexcept {
    if constexpr (Index == kHandlerCount) {
      return kHeadHandlesWriteReady &&
          writeReadyWaiters_.isArmed(handlerCount());
    } else {
      return handlers_.template isAwaitingReady<true, Index>(
          writeReadyWaiters_,
          erasedRun().template logicalHandlerIndex<Index>());
    }
  }
  // The head endpoint never waits for read ready.
  template <std::size_t Index>
  void awaitReadReady() noexcept {
    if constexpr (Index < kHandlerCount) {
      if (!isClosed()) {
        handlers_.template awaitReady<false, Index>(
            readReadyWaiters_,
            erasedRun().template logicalHandlerIndex<Index>());
      }
    }
  }
  template <std::size_t Index>
  void cancelAwaitReadReady() noexcept {
    if constexpr (Index < kHandlerCount) {
      handlers_.template cancelReady<false, Index>(
          readReadyWaiters_, erasedRun().template logicalHandlerIndex<Index>());
    }
  }
  template <std::size_t Index>
  bool isAwaitingReadReady() const noexcept {
    if constexpr (Index < kHandlerCount) {
      return handlers_.template isAwaitingReady<false, Index>(
          readReadyWaiters_, erasedRun().template logicalHandlerIndex<Index>());
    } else {
      return false;
    }
  }

  // Whether the head endpoint currently owns write backpressure. Same contract
  // as PipelineImpl::isHeadWriteBackpressured().
  bool isHeadWriteBackpressured() const noexcept {
    return writeReadyWaiters_.isArmed(handlerCount());
  }

  // Wakes the head endpoint, then each waiting handler from the head toward
  // the tail, then the tail. The pass ends early, without the tail, when the
  // head endpoint waits again or the pipeline closes.
  //
  // Each handler wakes at most once per pass. A handler that arms behind the
  // walk, also in its own callback, waits for the next pass. So a handler that
  // waits for a state of its own must start a pass itself when that state
  // clears.
  //
  // While the pipeline is open, a call made during a pass runs as one more pass
  // after it, unless the pass ended early.
  void onWriteReady() noexcept {
    Guard guard(this);
    if (!isClosed()) {
      writeReadyPass_.run(
          [this]() -> bool {
            if constexpr (kUniformHandlers) {
              writeReadyWaiters_.notify(
                  [this](std::size_t index) {
                    dispatchWriteReadyTarget(index);
                  },
                  [this] { return isClosed(); });
              if (!isClosed()) {
                notifyReadAdapter<&AdapterStorage::onWriteReady>();
              }
              return true;
            } else {
              // Write capacity originates at the head endpoint. Let it consume
              // the edge before upstream handlers retry so they observe the
              // updated transport state.
              const bool finished = runWritePass(
                  writeReadyWaiters_,
                  handlerCount(),
                  [this] { return isClosed(); },
                  [this] { dispatchHeadWriteReady(); },
                  [this](std::size_t index) {
                    dispatchWriteReadyTarget(index);
                  });
              if (finished) {
                if constexpr (kHasTailEndpoint) {
                  resources_.tailHandler_->onWriteReady();
                }
                notifyReadAdapter<&AdapterStorage::onWriteReady>();
              }
              return finished;
            }
          },
          [this] { return isClosed(); });
    }
  }

  void onReadReady() noexcept {
    Guard guard(this);
    if (!isClosed()) {
      readReadyPass_.run(
          [this]() -> bool {
            if constexpr (kUniformHandlers) {
              readReadyWaiters_.notify(
                  [this](std::size_t index) { dispatchReadReadyTarget(index); },
                  [this] { return isClosed(); });
              if (!isClosed()) {
                resources_.bindings_.onReadReady();
              }
            } else {
              runReadPass(
                  readReadyWaiters_,
                  handlerCount(),
                  [this] { return isClosed(); },
                  [this](std::size_t index) {
                    dispatchReadReadyTarget(index);
                  });
              if (!isClosed()) {
                if constexpr (kHasHeadEndpoint) {
                  resources_.headHandler_->onReadReady();
                }
                resources_.bindings_.onReadReady();
              }
            }
            return true;
          },
          [this] { return isClosed(); });
    }
  }

  // === Pipeline composition (binding) ===

  // Binds a borrowed adapter to the read side, or with adaptWrite() to the
  // write side, and returns whether it is bound. The pipeline must be built
  // from PipelineSpec or withBinding(), and the rules of
  // PipelineRef::adaptRead(A&) apply.
  template <ReadAdapter A>
    requires(
        Policy::enableBinding && HandlerDomainCompatible<A, EndpointContext> &&
        !HasCountBase<A>)
  bool adaptRead(A& adapter) noexcept {
    return bindReadAdapter(detail::AdapterStorage::forRead(adapter));
  }

  // Binds an owned adapter to the read side, or with adaptWrite() to the write
  // side, and returns whether it is bound, with the rules of
  // PipelineRef::adaptRead() and adaptRead(Ptr).
  template <ReadAdapter A>
    requires(
        Policy::enableBinding && HandlerDomainCompatible<A, EndpointContext> &&
        RefCountedObject<A>)
  bool adaptRead(channel_pipeline::Ptr<A> adapter) noexcept {
    return bindReadAdapter(detail::AdapterStorage::forRead(std::move(adapter)));
  }

  template <WriteAdapter A>
    requires(
        Policy::enableBinding && HandlerDomainCompatible<A, EndpointContext> &&
        !HasCountBase<A>)
  bool adaptWrite(A& adapter) noexcept {
    return bindWriteAdapter(detail::AdapterStorage::forWrite(adapter));
  }

  template <WriteAdapter A>
    requires(
        Policy::enableBinding && HandlerDomainCompatible<A, EndpointContext> &&
        RefCountedObject<A>)
  bool adaptWrite(channel_pipeline::Ptr<A> adapter) noexcept {
    return bindWriteAdapter(
        detail::AdapterStorage::forWrite(std::move(adapter)));
  }

 private:
  friend class channel_pipeline::PipelineRef;
  friend class ErasedRun<StaticHandlerConfig>;

  bool bindReadAdapter(detail::AdapterStorage adapter) noexcept {
    return bindAdapter<true>(std::move(adapter));
  }

  bool bindWriteAdapter(detail::AdapterStorage adapter) noexcept {
    return bindAdapter<false>(std::move(adapter));
  }

  template <bool Read>
  bool bindAdapter(AdapterStorage adapter) noexcept {
    if constexpr (!Policy::enableBinding) {
      return false;
    } else {
      if (!adapter || state_ != State::Inactive || guardCount_ != 0) {
        return false;
      }
      Guard guard(this);
      return resources_.bindings_.template bind<Read>(
          std::move(adapter), [this] { return state_ == State::Inactive; });
    }
  }

  template <auto Hook>
  void notifyReadAdapter() noexcept {
    resources_.bindings_.template notifyRead<Hook>();
  }

  template <auto Hook>
  void notifyWriteAdapter() noexcept {
    resources_.bindings_.template notifyWrite<Hook>();
  }

  void fireReadAdapterEvent(EventKey key, const void* payload) noexcept {
    resources_.bindings_.fireReadEvent(key, payload);
  }

  void fireWriteAdapterEvent(EventKey key, const void* payload) noexcept {
    resources_.bindings_.fireWriteEvent(key, payload);
  }

 public:
  // Terminal dispatch for propagation past the tail/head endpoint — where the
  // endpoint context's fireRead/fireWrite land. Unadapted directions return
  // Error.
  Result forwardReadPastTail(TypeErasedBox&& msg) noexcept {
    return invokeAdapter<true>(std::move(msg));
  }
  Result forwardWritePastHead(TypeErasedBox&& msg) noexcept {
    return invokeAdapter<false>(std::move(msg));
  }

 private:
  enum class State : std::uint8_t { Inactive, Active, Closing, Closed };

  ~StaticPipelineImpl() {
    invalidateFusedCloseLinks();
    if (state_ != State::Closed) {
      deactivateImpl(State::Closing);
      state_ = State::Closed;
      writeReadyWaiters_.clear();
      readReadyWaiters_.clear();
      callHandlerRemovedImpl();
    }
  }

  void deactivateImpl(State nextState) noexcept {
    if (state_ != State::Active) {
      return;
    }
    state_ = nextState;
    notifyReadAdapter<&AdapterStorage::onPipelineInactive>();
    if constexpr (kHasTailEndpoint) {
      resources_.tailHandler_->onPipelineInactive();
    }
    deactivateFrom<kHandlerCount>();
    if constexpr (kHasHeadEndpoint) {
      resources_.headHandler_->onPipelineInactive();
    }
    notifyWriteAdapter<&AdapterStorage::onPipelineInactive>();
  }

  template <bool Read>
  Result invokeAdapter(TypeErasedBox&& msg) noexcept {
    if constexpr (!Policy::enableBinding) {
      return Result::Error;
    } else {
      if (isClosed()) {
        return Result::Error;
      }
      Guard guard(this);
      return resources_.bindings_.template invoke<Read>(std::move(msg));
    }
  }

  void invalidateFusedCloseLinks() noexcept {
    if (hasFusedCloseLinks_) [[unlikely]] {
      hasFusedCloseLinks_ = false;
      detail::FusedCloseRegistry::invalidateAll(this);
    }
  }

  void scheduleDeferredDestroy() noexcept {
    if (deferredDestroyScheduled_) {
      return;
    }
    deferredDestroyScheduled_ = true;
    detail::FusedDispatchEpoch::defer(
        this, +[](void* p) noexcept {
          auto* self = static_cast<Self*>(p);
          self->deferredDestroyScheduled_ = false;
          if (self->guardCount_ == 0 && self->destroyPending_) {
            self->destroyNow();
          }
        });
  }

  void destroy() noexcept {
    invalidateFusedCloseLinks();
    if (guardCount_ != 0) {
      destroyPending_ = true;
      return;
    }
    if (detail::FusedDispatchEpoch::active()) [[unlikely]] {
      destroyPending_ = true;
      scheduleDeferredDestroy();
      return;
    }
    destroyNow();
  }
  FOLLY_NOINLINE void destroyNow() noexcept { delete this; }

  template <std::size_t Index>
  decltype(auto) handlerAt() noexcept {
    return handlers_.template get<Index>();
  }
  template <std::size_t Index>
  decltype(auto) handlerAt() const noexcept {
    return handlers_.template get<Index>();
  }

  template <std::size_t Index>
  Result sendReadAt(HandlerId id, TypeErasedBox&& msg) noexcept {
    if constexpr (Index == kHandlerCount) {
      return Result::Error;
    } else {
      using Spec = std::tuple_element_t<Index, std::tuple<Specs...>>;
      if (id == Spec::id) {
        return fireReadTypedAt<Index>(std::move(msg));
      }
      return sendReadAt<Index + 1>(id, std::move(msg));
    }
  }
  template <std::size_t Index>
  Result sendWriteAt(HandlerId id, TypeErasedBox&& msg) noexcept {
    if constexpr (Index == kHandlerCount) {
      return Result::Error;
    } else {
      using Spec = std::tuple_element_t<Index, std::tuple<Specs...>>;
      if (id == Spec::id) {
        return fireWriteTypedAt<Index + 1>(std::move(msg));
      }
      return sendWriteAt<Index + 1>(id, std::move(msg));
    }
  }
  template <std::size_t Index>
  void sendExceptionAt(HandlerId id, folly::exception_wrapper&& e) noexcept {
    if constexpr (Index < kHandlerCount) {
      using Spec = std::tuple_element_t<Index, std::tuple<Specs...>>;
      if (id == Spec::id) {
        fireExceptionTypedAt<Index>(std::move(e));
        return;
      }
      sendExceptionAt<Index + 1>(id, std::move(e));
    }
  }

  // Calls onPipelineInactive() of the typed handlers from the one at Count - 1
  // to the head. Unlike deactivateFrom<Count>(), it never deactivates the
  // erased run, also when Count is the run's position.
  template <std::size_t Count>
  void deactivateTypedHandlers() noexcept {
    handlers_.template deactivate<Count, false, 0>([] {});
  }

  void callHandlerAdded() noexcept {
    Guard guard(this);
    if constexpr (kHasHeadEndpoint) {
      resources_.headHandler_->handlerAdded();
    }
    handlers_
        .template callHandlerAdded<kHasStaticHandlers, kStaticHandlerIndex>(
            [this] { erasedRun().callStaticHandlersAdded(); });
    if constexpr (kHasTailEndpoint) {
      if constexpr (EndpointHandlerAddedWithContext<
                        TailHandler,
                        EndpointContext>) {
        resources_.tailHandler_->handlerAdded(endpointContext_);
      } else {
        resources_.tailHandler_->handlerAdded();
      }
    }
  }
  void callHandlerRemovedImpl() noexcept {
    notifyReadAdapter<&AdapterStorage::handlerRemoved>();
    if constexpr (kHasTailEndpoint) {
      resources_.tailHandler_->handlerRemoved();
    }
    handlers_
        .template callHandlerRemoved<kHasStaticHandlers, kStaticHandlerIndex>(
            [this] { erasedRun().callStaticHandlersRemoved(); });
    if constexpr (kHasHeadEndpoint) {
      resources_.headHandler_->handlerRemoved();
    }
    notifyWriteAdapter<&AdapterStorage::handlerRemoved>();
  }

  // The head endpoint may wait for write ready only if it has onWriteReady().
  static constexpr bool kHeadHandlesWriteReady = !kUniformHandlers &&
      requires(HeadHandler& h, EndpointContext& ctx) { h.onWriteReady(ctx); };

  void dispatchHeadWriteReady() noexcept {
    if constexpr (kHeadHandlesWriteReady) {
      resources_.headHandler_->onWriteReady(endpointContext_);
    }
  }

  void dispatchWriteReadyTarget(std::size_t target) noexcept {
    if (erasedRun().isStaticHandlerIndex(target)) {
      // awaitStaticWriteReady() arms only a handler with a write-ready
      // callback, so the woken handler has one.
      DCHECK(erasedRun().staticHandlesWriteReady(target - kStaticHandlerIndex));
      erasedRun().staticOnWriteReady(target - kStaticHandlerIndex);
    } else {
      handlers_.template wakeReady<true>(
          target, kStaticHandlerIndex, erasedRun().staticHandlerCount());
    }
  }
  void dispatchReadReadyTarget(std::size_t target) noexcept {
    if (erasedRun().isStaticHandlerIndex(target)) {
      // awaitStaticReadReady() arms only a handler with a read-ready callback,
      // so the woken handler has one.
      DCHECK(erasedRun().staticHandlesReadReady(target - kStaticHandlerIndex));
      erasedRun().staticOnReadReady(target - kStaticHandlerIndex);
    } else {
      handlers_.template wakeReady<false>(
          target, kStaticHandlerIndex, erasedRun().staticHandlerCount());
    }
  }

  template <PipelineEvent E>
  void fireEventImpl(const void* payload) noexcept {
    if (isClosed()) {
      return;
    }
    Guard guard(this);
    dispatchEvent(
        eventKey<E>(),
        payload,
        [payload](auto& endpoint) noexcept {
          deliverEndpointEvent<E>(endpoint, payload);
        },
        [payload](auto& slot) noexcept {
          deliverHandlerEvent<E>(slot, payload);
        });
  }

  template <typename DispatchEndpoint, typename DispatchHandler>
  void dispatchEvent(
      EventKey key,
      const void* payload,
      DispatchEndpoint dispatchEndpoint,
      DispatchHandler dispatchHandler) noexcept {
    fireReadAdapterEvent(key, payload);
    if (isClosed()) {
      return;
    }

    visitInEventOrder<Policy::eventOrder, kHandlerCount, kStaticHandlerIndex>(
        EventVisitors{
            .visitHead =
                [&]() noexcept {
                  if constexpr (kHasHeadEndpoint) {
                    dispatchEndpoint(*resources_.headHandler_);
                  }
                },
            .visitHandler =
                [&]<std::size_t Index>() noexcept {
                  dispatchHandler(handlerAt<Index>());
                },
            .visitRun =
                [&]() noexcept {
                  if constexpr (kHasStaticHandlers) {
                    erasedRun()
                        .template dispatchStaticHandlerEvents<
                            Policy::eventOrder>(key, payload);
                  }
                },
            .visitTail =
                [&]() noexcept {
                  if constexpr (kHasTailEndpoint) {
                    dispatchEndpoint(*resources_.tailHandler_);
                  }
                },
        });

    if (!isClosed()) {
      fireWriteAdapterEvent(key, payload);
    }
  }

  template <typename H, typename TargetVec>
  static void collectEndpointEventTargets(
      H& endpoint, EventKey key, TargetVec& out) noexcept {
    if constexpr (requires { typename H::SubscribedEvents; }) {
      forEventKey(
          typename H::SubscribedEvents{},
          key,
          [&endpoint, &out]<PipelineEvent E>() noexcept {
            out.push_back(
                typename TargetVec::value_type{
                    &endpoint, +[](void* p, const void* payload) noexcept {
                      deliverEndpointEvent<E>(*static_cast<H*>(p), payload);
                    }});
          });
    }
  }

  template <typename Slot, typename TargetVec>
  static void collectHandlerEventTargets(
      Slot& slot, EventKey key, TargetVec& out) noexcept {
    using H = typename Slot::Handler;
    if constexpr (requires { typename H::SubscribedEvents; }) {
      forEventKey(
          typename H::SubscribedEvents{},
          key,
          [&slot, &out]<PipelineEvent E>() noexcept {
            out.push_back(
                typename TargetVec::value_type{
                    &slot, +[](void* p, const void* payload) noexcept {
                      deliverHandlerEvent<E>(*static_cast<Slot*>(p), payload);
                    }});
          });
    }
  }

  FOLLY_NOINLINE BoundEventRoute bindStaticEventRoute(EventKey key) noexcept
    requires(
        !Policy::enableBinding && kHasStaticHandlers && !kHasStaticSegments)
  {
    if (const auto* existing = staticHandlers_.findBoundEvent(key)) {
      return BoundEventRoute{existing};
    }
    using Target = typename ErasedStaticHandlerStorage<true>::BoundEventTarget;
    std::vector<Target> targets;
    visitInEventOrder<Policy::eventOrder, kHandlerCount, kStaticHandlerIndex>(
        EventVisitors{
            .visitHead =
                [&]() noexcept {
                  if constexpr (kHasHeadEndpoint) {
                    collectEndpointEventTargets(
                        *resources_.headHandler_, key, targets);
                  }
                },
            .visitHandler =
                [&]<std::size_t Index>() noexcept {
                  collectHandlerEventTargets(handlerAt<Index>(), key, targets);
                },
            .visitRun =
                [&]() noexcept {
                  if constexpr (Policy::eventOrder == EventOrder::HeadToTail) {
                    for (std::size_t i = 0; i < staticHandlers_.size(); ++i) {
                      if (auto fn = staticHandlers_[i].resolveEvent(key)) {
                        targets.push_back(
                            Target{staticHandlers_[i].owner(), fn});
                      }
                    }
                  } else {
                    for (std::size_t i = staticHandlers_.size(); i != 0; --i) {
                      if (auto fn = staticHandlers_[i - 1].resolveEvent(key)) {
                        targets.push_back(
                            Target{staticHandlers_[i - 1].owner(), fn});
                      }
                    }
                  }
                },
            .visitTail =
                [&]() noexcept {
                  if constexpr (kHasTailEndpoint) {
                    collectEndpointEventTargets(
                        *resources_.tailHandler_, key, targets);
                  }
                },
        });
    return BoundEventRoute{
        staticHandlers_.addBoundEvent(key, std::move(targets))};
  }

  FOLLY_NOINLINE static void fireBoundEventMulti(
      const typename ErasedStaticHandlerStorage<true>::BoundEventSlot& slot,
      const void* payload) noexcept {
    for (const auto& target : slot.multi) {
      target.fn(target.owner, payload);
    }
  }

  ErasedRun<StaticHandlerConfig> erasedRun() noexcept {
    return ErasedRun<StaticHandlerConfig>(staticHandlers_, staticSegments_);
  }

  // Safe while callers use only the const queries, which only read the
  // storages; a copy such as `auto run = erasedRun();` is a mutable run.
  const ErasedRun<StaticHandlerConfig> erasedRun() const noexcept {
    return const_cast<Self*>(this)->erasedRun();
  }

  void awaitStaticWriteReady(std::size_t index) noexcept {
    if (!isClosed() && erasedRun().staticHandlesWriteReady(index)) {
      writeReadyWaiters_.arm(kStaticHandlerIndex + index);
    }
  }
  void cancelStaticWriteReady(std::size_t index) noexcept {
    if (erasedRun().staticHandlesWriteReady(index)) {
      writeReadyWaiters_.cancel(kStaticHandlerIndex + index);
    }
  }
  bool isAwaitingStaticWriteReady(std::size_t index) const noexcept {
    // Safe: only reads, but the segment lookup returns a mutable segment.
    return const_cast<Self*>(this)->erasedRun().staticHandlesWriteReady(
               index) &&
        writeReadyWaiters_.isArmed(kStaticHandlerIndex + index);
  }
  void awaitStaticReadReady(std::size_t index) noexcept {
    if (!isClosed() && erasedRun().staticHandlesReadReady(index)) {
      readReadyWaiters_.arm(kStaticHandlerIndex + index);
    }
  }
  void cancelStaticReadReady(std::size_t index) noexcept {
    if (erasedRun().staticHandlesReadReady(index)) {
      readReadyWaiters_.cancel(kStaticHandlerIndex + index);
    }
  }
  bool isAwaitingStaticReadReady(std::size_t index) const noexcept {
    // Safe: only reads, but the segment lookup returns a mutable segment.
    return const_cast<Self*>(this)->erasedRun().staticHandlesReadReady(index) &&
        readReadyWaiters_.isArmed(kStaticHandlerIndex + index);
  }

  template <HandlerId Id, std::size_t Index>
  static consteval std::size_t handlerIndex() {
    if constexpr (Index == kHandlerCount) {
      return kHandlerCount;
    } else {
      using Spec = std::tuple_element_t<Index, std::tuple<Specs...>>;
      if constexpr (Spec::id == Id) {
        return Index;
      } else {
        return handlerIndex<Id, Index + 1>();
      }
    }
  }

  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] Resources resources_;
  // Hot dispatch state immediately after Resources (still in Cache Line 0 for
  // borrowed-resource pipelines and packed into Resources' tail padding when
  // Resources carries over-aligned endpoints/state).
  State state_{State::Inactive};
  ReadyPassState writeReadyPass_;
  ReadyPassState readReadyPass_;
  bool destroyPending_ : 1 {false};
  bool hasFusedCloseLinks_ : 1 {false};
  bool deferredDestroyScheduled_ : 1 {false};
  std::size_t guardCount_{0};

  StaticHandlerStorage<Self, D, StateTuple, Specs...> handlers_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] ErasedStaticHandlerStorage<
      kHasErasedHandlers> staticHandlers_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] ErasedStaticSegmentStorage<
      kHasStaticSegments> staticSegments_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] std::conditional_t<
      kUniformHandlers,
      NoStaticPipelineEndpointContext,
      EndpointContext> endpointContext_;
  // The write set has one more index, handlerCount(), for the head endpoint.
  Readiness writeReadyWaiters_;
  Readiness readReadyWaiters_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

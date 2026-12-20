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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticContext.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandlerSpec.h>

#include <concepts>
#include <cstddef>
#include <tuple>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

// Holds the typed handlers in pipeline order as nested bases: each level holds
// one handler with its context, then the levels of the later handlers.
//
// A level takes the strictest alignment of its own handler and the later ones,
// so a later handler with a stricter alignment can add padding after each
// handler before it.
template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple,
    typename... Specs>
class StaticHandlerSlots;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple>
class StaticHandlerSlots<Pipeline, Domain, Index, StateTuple> {
 public:
  template <typename FactoryTuple>
  StaticHandlerSlots(Pipeline*, FactoryTuple&) noexcept {}
};

template <typename H, typename Context>
concept StaticHandlerLifecycle = HandlerLifecycle<H, Context>;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple,
    typename Spec>
using StaticHandlerSlot = StaticHandler<
    typename Spec::template Handler<
        StaticContext<Pipeline, Domain, Index, Spec::id, StateTuple>>,
    Spec::id,
    Pipeline,
    Domain,
    Index,
    StateTuple>;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple,
    typename Spec,
    typename... Rest>
class StaticHandlerSlots<Pipeline, Domain, Index, StateTuple, Spec, Rest...>
    : public StaticHandlerSlot<Pipeline, Domain, Index, StateTuple, Spec>,
      public StaticHandlerSlots<
          Pipeline,
          Domain,
          Index + 1,
          StateTuple,
          Rest...> {
  using Slot = StaticHandlerSlot<Pipeline, Domain, Index, StateTuple, Spec>;
  using H = typename Slot::Handler;
  using Context = typename Slot::Context;
  using Tail =
      StaticHandlerSlots<Pipeline, Domain, Index + 1, StateTuple, Rest...>;

  static_assert(StaticHandlerLifecycle<H, Context>);
  static_assert(
      StaticHandlerForDirection<Spec::direction, H, Context>,
      "static pipeline handler does not satisfy its declared direction");

 public:
  template <typename FactoryTuple>
  StaticHandlerSlots(Pipeline* pipeline, FactoryTuple& factories)
      : Slot(pipeline, std::move(std::get<Index>(factories))),
        Tail(pipeline, factories) {
    checkReadyCallbacks<H, Context>();
  }
};

// A walk calls onPipelineActive() of H if the pipeline has uniform handlers
// and H has that callback, or if H declares it noexcept with a void return
// type.
template <typename Pipeline, typename H, typename Context>
concept StaticActiveCallback =
    (Pipeline::kUniformHandlers && requires(H& handler, Context& context) {
      handler.onPipelineActive(context);
    }) || requires(H& handler, Context& context) {
      { handler.onPipelineActive(context) } noexcept -> std::same_as<void>;
    };

// A walk calls onPipelineInactive() of H under the same rule.
template <typename Pipeline, typename H, typename Context>
concept StaticInactiveCallback =
    (Pipeline::kUniformHandlers && requires(H& handler, Context& context) {
      handler.onPipelineInactive(context);
    }) || requires(H& handler, Context& context) {
      { handler.onPipelineInactive(context) } noexcept -> std::same_as<void>;
    };

/**
 * Stores the typed handlers of a static pipeline in pipeline order, each with
 * its context. A typed handler is one whose type the pipeline knows at compile
 * time. The pipeline stores its erased handlers elsewhere.
 */
template <
    typename Pipeline,
    typename Domain,
    typename StateTuple,
    typename... Specs>
class StaticHandlerStorage
    : private StaticHandlerSlots<Pipeline, Domain, 0, StateTuple, Specs...> {
  using Slots = StaticHandlerSlots<Pipeline, Domain, 0, StateTuple, Specs...>;

  template <std::size_t Target>
  using SlotAt = StaticHandlerSlot<
      Pipeline,
      Domain,
      Target,
      StateTuple,
      std::tuple_element_t<Target, std::tuple<Specs...>>>;

  static constexpr std::size_t kEnd = sizeof...(Specs);

 public:
  template <typename FactoryTuple>
  StaticHandlerStorage(Pipeline* pipeline, FactoryTuple& factories)
      : Slots(pipeline, factories) {}

  template <std::size_t Target>
  decltype(auto) get() noexcept {
    return static_cast<SlotAt<Target>&>(*this);
  }

  template <std::size_t Target>
  decltype(auto) get() const noexcept {
    return static_cast<const SlotAt<Target>&>(*this);
  }

  // Returns whether the handler at Target may wait for write ready, if Write,
  // or for read ready: it needs onWriteReady() or onReadReady(), whatever its
  // direction. A uniform pipeline decides by the ready hook instead.
  template <bool Write, std::size_t Target>
  static constexpr bool handlesReady() noexcept {
    using H = typename SlotAt<Target>::Handler;
    using Context = typename SlotAt<Target>::Context;
    if constexpr (Write) {
      return WriteReadyHandler<H, Context>;
    } else {
      return ReadReadyHandler<H, Context>;
    }
  }

  // Makes the handler at Target wait for write ready, if Write, or read ready
  // in waiters: by its ready hook in a uniform pipeline, and otherwise at
  // logicalIndex. Does nothing if the handler cannot wait in that direction.
  template <bool Write, std::size_t Target, typename Waiters>
  void awaitReady(Waiters& waiters, std::size_t logicalIndex) noexcept {
    if constexpr (Pipeline::kUniformHandlers) {
      if (StaticReadyHook* hook = readyHook<Write, Target>()) {
        waiters.arm(*hook);
      }
    } else if constexpr (handlesReady<Write, Target>()) {
      waiters.arm(logicalIndex);
    }
  }

  // Ends the wait that awaitReady() with the same arguments started.
  template <bool Write, std::size_t Target, typename Waiters>
  void cancelReady(Waiters& waiters, std::size_t logicalIndex) noexcept {
    if constexpr (Pipeline::kUniformHandlers) {
      if (StaticReadyHook* hook = readyHook<Write, Target>()) {
        waiters.cancel(*hook);
      }
    } else if constexpr (handlesReady<Write, Target>()) {
      waiters.cancel(logicalIndex);
    }
  }

  // Returns whether the handler at Target waits as awaitReady() with the same
  // arguments makes it wait.
  template <bool Write, std::size_t Target, typename Waiters>
  bool isAwaitingReady(
      const Waiters& waiters, std::size_t logicalIndex) const noexcept {
    if constexpr (Pipeline::kUniformHandlers) {
      // Safe: the hook lookup only reads, but it returns a mutable hook.
      StaticReadyHook* hook = const_cast<StaticHandlerStorage*>(this)
                                  ->template readyHook<Write, Target>();
      return hook != nullptr && waiters.isArmed(*hook);
    } else {
      return handlesReady<Write, Target>() && waiters.isArmed(logicalIndex);
    }
  }

  // Calls onWriteReady(), if Write, or onReadReady() of the handler whose
  // logical index is target, if it has that callback. A handler at or after
  // runIndex has a logical index runSize higher than its position.
  template <bool Write>
  void wakeReady(
      std::size_t target, std::size_t runIndex, std::size_t runSize) noexcept {
    // Each step returns whether it found target, so the walk stops there.
    [&]<std::size_t... Position>(std::index_sequence<Position...>) {
      static_cast<void>(([&] {
        if (target != (Position >= runIndex ? Position + runSize : Position)) {
          return false;
        }
        if constexpr (Write && wakesOn<true, Position>()) {
          get<Position>().handler().onWriteReady(get<Position>().context());
        } else if constexpr (!Write && wakesOn<false, Position>()) {
          get<Position>().handler().onReadReady(get<Position>().context());
        }
        return true;
      }() || ...));
    }(std::make_index_sequence<sizeof...(Specs)>{});
  }

  // Calls onPipelineActive() of the handlers from head to tail, and hook() as
  // callHookAt() says.
  //
  // It calls no further handler and no hook once stopped() returns true. From
  // then on, stopped() must return true on every call.
  template <bool HasHook, std::size_t HookIndex, typename Hook>
  void activate(const auto& stopped, const Hook& hook) noexcept {
    walkForward<HasHook, HookIndex>(
        stopped, hook, []<typename Slot>(Slot& slot) {
          if constexpr (StaticActiveCallback<
                            Pipeline,
                            typename Slot::Handler,
                            typename Slot::Context>) {
            slot.handler().onPipelineActive(slot.context());
          }
        });
  }

  // Calls onPipelineInactive() of the handlers from the one at Count - 1 to
  // the head, and hook() as callHookAt() says if HookIndex is at most Count.
  // Count must be at most the position after the last handler; a larger Count
  // does not build.
  //
  // It calls no further handler and no hook once stopped() returns true. From
  // then on, stopped() must return true on every call.
  template <
      std::size_t Count,
      bool HasHook,
      std::size_t HookIndex,
      typename Hook>
  void deactivate(const auto& stopped, const Hook& hook) noexcept {
    walkBackward<Count, HasHook, HookIndex>(
        stopped, hook, []<typename Slot>(Slot& slot) {
          if constexpr (StaticInactiveCallback<
                            Pipeline,
                            typename Slot::Handler,
                            typename Slot::Context>) {
            slot.handler().onPipelineInactive(slot.context());
          }
        });
  }

  // Calls handlerAdded() of the handlers from head to tail, and hook() as
  // callHookAt() says.
  //
  // It calls no further handler and no hook once stopped() returns true. From
  // then on, stopped() must return true on every call.
  template <bool HasHook, std::size_t HookIndex, typename Hook>
  void callHandlerAdded(const auto& stopped, const Hook& hook) noexcept {
    walkForward<HasHook, HookIndex>(stopped, hook, [](auto& slot) {
      slot.handler().handlerAdded(slot.context());
    });
  }

  // Calls handlerRemoved() of the handlers from tail to head, and hook() as
  // callHookAt() says.
  template <bool HasHook, std::size_t HookIndex, typename Hook>
  void callHandlerRemoved(const Hook& hook) noexcept {
    walkBackward<kEnd, HasHook, HookIndex>(
        [] { return false; },
        hook,
        [](auto& slot) { slot.handler().handlerRemoved(slot.context()); });
  }

 private:
  // Calls hook() if HasHook is true, Position is HookIndex and stopped()
  // returns false. Each walk calls it at each position that it reaches, so the
  // hook falls between the handlers at HookIndex - 1 and HookIndex.
  //
  // HookIndex must be at most the position after the last handler. A larger
  // HookIndex matches no position, so no walk calls hook().
  template <
      bool HasHook,
      std::size_t HookIndex,
      std::size_t Position,
      typename Hook>
  static void callHookAt(const auto& stopped, const Hook& hook) noexcept {
    if constexpr (HasHook && HookIndex == Position) {
      if (!stopped()) {
        hook();
      }
    }
  }

  // Calls call() on each handler from head to tail, and hook() once at
  // position HookIndex, until stopped() returns true.
  template <bool HasHook, std::size_t HookIndex, typename Hook, typename Call>
  void walkForward(
      const auto& stopped, const Hook& hook, const Call& call) noexcept {
    [&]<std::size_t... I>(std::index_sequence<I...>) {
      (void)((callHookAt<HasHook, HookIndex, I>(stopped, hook),
              !stopped() && (call(get<I>()), true)) &&
             ...);
    }(std::make_index_sequence<sizeof...(Specs)>{});
    callHookAt<HasHook, HookIndex, kEnd>(stopped, hook);
  }

  // Calls call() on each handler from the one at Count - 1 to the head, and
  // hook() once at position HookIndex if HookIndex is at most Count, until
  // stopped() returns true.
  template <
      std::size_t Count,
      bool HasHook,
      std::size_t HookIndex,
      typename Hook,
      typename Call>
  void walkBackward(
      const auto& stopped, const Hook& hook, const Call& call) noexcept {
    static_assert(
        Count <= kEnd, "deactivate() starts past the last typed handler");
    callHookAt<HasHook, HookIndex, Count>(stopped, hook);
    [&]<std::size_t... I>(std::index_sequence<I...>) {
      (void)((!stopped() && (call(get<Count - 1 - I>()), true) &&
              (callHookAt<HasHook, HookIndex, Count - 1 - I>(stopped, hook),
               true)) &&
             ...);
    }(std::make_index_sequence<Count>{});
  }

  template <bool Write, std::size_t Target>
  StaticReadyHook* readyHook() noexcept {
    if constexpr (Write) {
      return get<Target>().writeReadyHook();
    } else {
      return get<Target>().readReadyHook();
    }
  }

  // Returns whether a wake calls the onWriteReady(), if Write, or the
  // onReadReady() of the handler at Position. In a uniform pipeline that holds
  // whenever the handler has the callback, and otherwise when the handler may
  // wait in that direction.
  template <bool Write, std::size_t Position>
  static constexpr bool wakesOn() noexcept {
    using H = typename SlotAt<Position>::Handler;
    using Context = typename SlotAt<Position>::Context;
    if constexpr (Pipeline::kUniformHandlers && Write) {
      return requires(H& handler, Context& context) {
        handler.onWriteReady(context);
      };
    } else if constexpr (Pipeline::kUniformHandlers) {
      return requires(H& handler, Context& context) {
        handler.onReadReady(context);
      };
    } else {
      return handlesReady<Write, Position>();
    }
  }
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

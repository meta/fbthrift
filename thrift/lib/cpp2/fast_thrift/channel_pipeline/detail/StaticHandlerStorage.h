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

  // Calls onPipelineActive() of the handlers from head to tail, and hook() as
  // callHookAt() says.
  template <bool HasHook, std::size_t HookIndex, typename Hook>
  void activate(const Hook& hook) noexcept {
    walkForward<HasHook, HookIndex>(hook, []<typename Slot>(Slot& slot) {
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
  template <
      std::size_t Count,
      bool HasHook,
      std::size_t HookIndex,
      typename Hook>
  void deactivate(const Hook& hook) noexcept {
    walkBackward<Count, HasHook, HookIndex>(
        hook, []<typename Slot>(Slot& slot) {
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
  template <bool HasHook, std::size_t HookIndex, typename Hook>
  void callHandlerAdded(const Hook& hook) noexcept {
    walkForward<HasHook, HookIndex>(
        hook, [](auto& slot) { slot.handler().handlerAdded(slot.context()); });
  }

  // Calls handlerRemoved() of the handlers from tail to head, and hook() as
  // callHookAt() says.
  template <bool HasHook, std::size_t HookIndex, typename Hook>
  void callHandlerRemoved(const Hook& hook) noexcept {
    walkBackward<kEnd, HasHook, HookIndex>(hook, [](auto& slot) {
      slot.handler().handlerRemoved(slot.context());
    });
  }

 private:
  // Calls hook() if HasHook is true and Position is HookIndex. Each walk calls
  // it at each position that it reaches, so the hook falls between the
  // handlers at HookIndex - 1 and HookIndex.
  //
  // HookIndex must be at most the position after the last handler. A larger
  // HookIndex matches no position, so no walk calls hook().
  template <
      bool HasHook,
      std::size_t HookIndex,
      std::size_t Position,
      typename Hook>
  static void callHookAt(const Hook& hook) noexcept {
    if constexpr (HasHook && HookIndex == Position) {
      hook();
    }
  }

  // Calls call() on each handler from head to tail, and hook() once at
  // position HookIndex.
  template <bool HasHook, std::size_t HookIndex, typename Hook, typename Call>
  void walkForward(const Hook& hook, const Call& call) noexcept {
    [&]<std::size_t... I>(std::index_sequence<I...>) {
      ((callHookAt<HasHook, HookIndex, I>(hook), call(get<I>())), ...);
    }(std::make_index_sequence<sizeof...(Specs)>{});
    callHookAt<HasHook, HookIndex, kEnd>(hook);
  }

  // Calls call() on each handler from the one at Count - 1 to the head, and
  // hook() once at position HookIndex if HookIndex is at most Count.
  template <
      std::size_t Count,
      bool HasHook,
      std::size_t HookIndex,
      typename Hook,
      typename Call>
  void walkBackward(const Hook& hook, const Call& call) noexcept {
    static_assert(
        Count <= kEnd, "deactivate() starts past the last typed handler");
    callHookAt<HasHook, HookIndex, Count>(hook);
    [&]<std::size_t... I>(std::index_sequence<I...>) {
      ((call(get<Count - 1 - I>()),
        callHookAt<HasHook, HookIndex, Count - 1 - I>(hook)),
       ...);
    }(std::make_index_sequence<Count>{});
  }
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

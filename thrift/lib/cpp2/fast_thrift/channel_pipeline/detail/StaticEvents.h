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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>

#include <concepts>
#include <cstddef>
#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <typename EventSet, typename E>
inline constexpr bool kStaticEventSetContains = false;

template <PipelineEvent E, PipelineEvent... Evs>
inline constexpr bool kStaticEventSetContains<Events<Evs...>, E> =
    (std::same_as<E, Evs> || ...);

template <typename Pipeline, typename EventSet>
class StaticEventPublisherHandle;

template <typename Pipeline, PipelineEvent... Evs>
class StaticEventPublisherHandle<Pipeline, Events<Evs...>> {
 public:
  explicit StaticEventPublisherHandle(Pipeline& pipeline) noexcept
      : pipeline_(&pipeline) {}

  template <PipelineEvent E>
    requires(
        (std::same_as<E, Evs> || ...) && std::is_void_v<typename E::Payload>)
  void fire() const noexcept {
    pipeline_->template fireEvent<E>();
  }

  template <PipelineEvent E>
    requires(
        (std::same_as<E, Evs> || ...) && (!std::is_void_v<typename E::Payload>))
  void fire(const typename E::Payload& payload) const noexcept {
    pipeline_->template fireEvent<E>(payload);
  }

 private:
  Pipeline* pipeline_;
};

// Calls handler.on<E>(payload) if `handler` subscribes to event E, and does
// nothing otherwise. `handler` is the head or tail end of the pipeline. For
// an event without a payload, it calls handler.on<E>().
template <PipelineEvent E, typename H>
void deliverEndpointEvent(H& handler, const void* payload) noexcept {
  if constexpr (requires { typename H::SubscribedEvents; }) {
    if constexpr (kStaticEventSetContains<typename H::SubscribedEvents, E>) {
      static_assert(EndpointTypeEventSubscriber<H>);
      deliverEvent<E>(handler, payload);
    }
  }
}

// Calls on<E>(context, payload) on the typed handler in `slot` if that
// handler subscribes to event E, and does nothing otherwise. `slot` holds
// the handler and its context. For an event without a payload, it calls
// on<E>(context).
template <PipelineEvent E, typename Slot>
void deliverHandlerEvent(Slot& slot, const void* payload) noexcept {
  using H = typename Slot::Handler;
  if constexpr (requires { typename H::SubscribedEvents; }) {
    if constexpr (kStaticEventSetContains<typename H::SubscribedEvents, E>) {
      static_assert(TypeEventSubscriber<H, typename Slot::Context>);
      deliverEvent<E>(slot.handler(), payload, slot.context());
    }
  }
}

// Same as deliverEndpointEvent, for an event known only by its run-time
// `key`: passes `payload` to `handler` if `handler` subscribes to the event
// with that key, and does nothing otherwise.
template <typename H>
void deliverEndpointEventByKey(
    H& handler, EventKey key, const void* payload) noexcept {
  if constexpr (requires { typename H::SubscribedEvents; }) {
    forEventKey(
        typename H::SubscribedEvents{},
        key,
        [&handler, payload]<PipelineEvent E>() noexcept {
          deliverEndpointEvent<E>(handler, payload);
        });
  }
}

// Same as deliverHandlerEvent, for an event known only by its run-time
// `key`: passes `payload` to the typed handler in `slot` if it subscribes to
// the event with that key, and does nothing otherwise.
template <typename Slot>
void deliverHandlerEventByKey(
    Slot& slot, EventKey key, const void* payload) noexcept {
  using H = typename Slot::Handler;
  if constexpr (requires { typename H::SubscribedEvents; }) {
    forEventKey(
        typename H::SubscribedEvents{},
        key,
        [&slot, payload]<PipelineEvent E>() noexcept {
          deliverHandlerEvent<E>(slot, payload);
        });
  }
}

// The visitors of one event, named at the call of visitInEventOrder.
template <
    typename VisitHead,
    typename VisitHandler,
    typename VisitRun,
    typename VisitTail>
struct EventVisitors {
  VisitHead visitHead;
  VisitHandler visitHandler;
  VisitRun visitRun;
  VisitTail visitTail;
};

// Calls the visitors for one event in the pipeline's event order. Example:
// three typed handlers H0, H1 and H2, and erased handlers, whose types the
// pipeline does not know at compile time. The erased handlers always sit
// together; here they sit between H0 and H1, so RunIndex = 1:
//
//   HeadToTail:  head -> H0 -> [erased] -> H1 -> H2 -> tail
//   TailToHead:  tail -> H2 -> H1 -> [erased] -> H0 -> head
//
// visitHead and visitTail visit the ends, visitHandler<I> visits the typed
// handler HI, and visitRun visits all erased handlers in one call. With
// RunIndex == HandlerCount the erased handlers sit after the last typed
// handler. A RunIndex above HandlerCount never calls visitRun.
//
// visitHead and visitTail run once per event, also when the pipeline has no
// such end, and so does visitRun when RunIndex <= HandlerCount, also when
// there are no erased handlers. So each visitor checks for its own target.
template <
    EventOrder Order,
    std::size_t HandlerCount,
    std::size_t RunIndex,
    typename VisitHead,
    typename VisitHandler,
    typename VisitRun,
    typename VisitTail>
void visitInEventOrder(
    EventVisitors<VisitHead, VisitHandler, VisitRun, VisitTail>
        visitors) noexcept {
  constexpr bool headToTail = Order == EventOrder::HeadToTail;
  if constexpr (headToTail) {
    visitors.visitHead();
  } else {
    visitors.visitTail();
  }

  const auto visit = [&]<std::size_t HandlerIndex>() noexcept {
    // Tail to head reaches the run after typed handler RunIndex, so it
    // visits the run just before typed handler RunIndex - 1.
    constexpr auto boundary = headToTail ? HandlerIndex : HandlerIndex + 1;
    if constexpr (boundary == RunIndex) {
      visitors.visitRun();
    }
    visitors.visitHandler.template operator()<HandlerIndex>();
  };
  [&]<std::size_t... Index>(std::index_sequence<Index...>) noexcept {
    (visit.template operator()<headToTail ? Index : HandlerCount - 1 - Index>(),
     ...);
  }(std::make_index_sequence<HandlerCount>{});
  if constexpr (RunIndex == (headToTail ? HandlerCount : 0)) {
    visitors.visitRun();
  }

  if constexpr (headToTail) {
    visitors.visitTail();
  } else {
    visitors.visitHead();
  }
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

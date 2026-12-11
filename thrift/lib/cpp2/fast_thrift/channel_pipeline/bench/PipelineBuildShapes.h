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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineStorage.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>

#include <folly/io/async/EventBase.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <utility>
#include <vector>

/**
 * Four build shapes modeled on production pipelines. The build rows of
 * pipeline_benchmark time them, and PipelineBuildAllocationTest counts their
 * heap allocations, so both read the same builds. The endpoint types are
 * template parameters, because the rows and the test use different endpoints.
 */
namespace apache::thrift::fast_thrift::channel_pipeline::detail::build_shapes {

// Forwards every read, write and exception to the next handler. Its lifecycle
// and ready callbacks do nothing.
struct ForwardingHandler {
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
};

// A forwarding handler that takes one constructor argument.
struct ArgumentHandler : ForwardingHandler {
  explicit ArgumentHandler(std::uint64_t initial) noexcept : value(initial) {}

  std::uint64_t value;
};

template <int N>
struct KeyEvent : EventTag<> {};

// Takes a constructor argument and subscribes to one event key.
template <int N>
struct KeySubscriber : ArgumentHandler {
  using ArgumentHandler::ArgumentHandler;
  using SubscribedEvents = Events<KeyEvent<N>>;

  template <typename E, typename Context>
    requires std::same_as<E, KeyEvent<N>>
  void on(Context&) noexcept {
    ++value;
  }
};

template <int N>
struct CountState {
  std::uint64_t value{0};
};

HANDLER_TAG(build_shape_1);
HANDLER_TAG(build_shape_2);
HANDLER_TAG(build_shape_3);
HANDLER_TAG(build_shape_4);
HANDLER_TAG(build_shape_5);

template <typename H, typename... Args>
std::function<ErasedStaticHandler()> factoryOf(HandlerId id, Args... args) {
  return [id, args...] { return makeErasedStaticHandler<H>(id, args...); };
}

// Calls each factory into a list reserved for exactly that many handles, as
// the server's connection factory does.
inline std::vector<ErasedStaticHandler> makeHandles(
    const std::vector<std::function<ErasedStaticHandler()>>& factories) {
  std::vector<ErasedStaticHandler> handlers;
  handlers.reserve(factories.size());
  for (const auto& factory : factories) {
    handlers.push_back(factory());
  }
  return handlers;
}

// Returns the factories of `count` erased forwarding handlers.
inline std::vector<std::function<ErasedStaticHandler()>>
makeForwardingFactories(std::size_t count) {
  std::vector<std::function<ErasedStaticHandler()>> factories;
  factories.reserve(count);
  for (std::size_t i = 0; i < count; ++i) {
    factories.push_back(factoryOf<ForwardingHandler>(i + 1));
  }
  return factories;
}

// Returns the factories of the Thrift shape's erased run: three handlers that
// subscribe to one event key each, then two that subscribe to none.
inline std::vector<std::function<ErasedStaticHandler()>>
makeThriftShapeFactories() {
  return {
      factoryOf<KeySubscriber<1>>(1, std::uint64_t{0}),
      factoryOf<KeySubscriber<2>>(2, std::uint64_t{0}),
      factoryOf<KeySubscriber<3>>(3, std::uint64_t{0}),
      factoryOf<ForwardingHandler>(4),
      factoryOf<ForwardingHandler>(5)};
}

// Builds a static pipeline whose handlers are one erased run, made from
// factories.
template <typename Head, typename Tail, typename Allocator>
auto buildErasedRun(
    folly::EventBase& evb,
    Head& head,
    Tail& tail,
    Allocator& allocator,
    const std::vector<std::function<ErasedStaticHandler()>>& factories) {
  auto builder =
      StaticPipelineBuilder<Head, Tail, Allocator>(EvbExecutionDomain{evb});
  builder.setHead(&head).setTail(&tail).setAllocator(&allocator);
  return std::move(builder).addStaticHandlers(makeHandles(factories)).build();
}

// Builds the Thrift shape: 2 typed handlers, the erased run of factories and
// 3 typed handlers.
template <typename Head, typename Tail, typename Allocator>
auto buildThriftShape(
    folly::EventBase& evb,
    Head& head,
    Tail& tail,
    Allocator& allocator,
    const std::vector<std::function<ErasedStaticHandler()>>& factories) {
  return StaticPipelineBuilder<Head, Tail, Allocator>(EvbExecutionDomain{evb})
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addNextDuplex<ForwardingHandler>(build_shape_1_tag)
      .template addNextDuplex<ForwardingHandler>(build_shape_2_tag)
      .addStaticHandlers(makeHandles(factories))
      .template addNextDuplex<ForwardingHandler>(build_shape_3_tag)
      .template addNextDuplex<ForwardingHandler>(build_shape_4_tag)
      .template addNextDuplex<ForwardingHandler>(build_shape_5_tag)
      .build();
}

// Builds a dynamic pipeline with automatic storage and 8 handlers, 4 of them
// constructed from `argument`.
template <typename Head, typename Tail, typename Allocator>
auto buildDynamicWithArguments(
    folly::EventBase& evb,
    Head& head,
    Tail& tail,
    Allocator& allocator,
    std::uint64_t argument) {
  return PipelineBuilder<Head, Tail, Allocator, pipeline_storage::Automatic>()
      .setExecutionDomain(EvbExecutionDomain{evb})
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addNextDuplex<ForwardingHandler>(1)
      .template addNextDuplex<ArgumentHandler>(2, argument)
      .template addNextDuplex<ForwardingHandler>(3)
      .template addNextDuplex<ArgumentHandler>(4, argument)
      .template addNextDuplex<ForwardingHandler>(5)
      .template addNextDuplex<ArgumentHandler>(6, argument)
      .template addNextDuplex<ForwardingHandler>(7)
      .template addNextDuplex<ArgumentHandler>(8, argument)
      .build();
}

// Builds a dynamic pipeline with the default storage, 10 states and 7
// handlers constructed from `argument`, 3 of which subscribe to an event key.
template <typename Head, typename Tail, typename Allocator>
auto buildDynamicWithHeapStates(
    folly::EventBase& evb,
    Head& head,
    Tail& tail,
    Allocator& allocator,
    std::uint64_t argument) {
  return PipelineBuilder<Head, Tail, Allocator>()
      .setExecutionDomain(EvbExecutionDomain{evb})
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addState<CountState<1>>()
      .template addState<CountState<2>>()
      .template addState<CountState<3>>()
      .template addState<CountState<4>>()
      .template addState<CountState<5>>()
      .template addState<CountState<6>>()
      .template addState<CountState<7>>()
      .template addState<CountState<8>>()
      .template addState<CountState<9>>()
      .template addState<CountState<10>>()
      .template addNextDuplex<KeySubscriber<1>>(1, argument)
      .template addNextDuplex<ArgumentHandler>(2, argument)
      .template addNextDuplex<ArgumentHandler>(3, argument)
      .template addNextDuplex<ArgumentHandler>(4, argument)
      .template addNextDuplex<KeySubscriber<2>>(5, argument)
      .template addNextDuplex<KeySubscriber<3>>(6, argument)
      .template addNextDuplex<ArgumentHandler>(7, argument)
      .build();
}

} // namespace
  // apache::thrift::fast_thrift::channel_pipeline::detail::build_shapes

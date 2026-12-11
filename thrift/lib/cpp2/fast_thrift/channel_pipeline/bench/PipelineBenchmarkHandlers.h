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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ContextImpl.h>

#include <folly/Benchmark.h>
#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::detail::benchmark {

// Internal linkage gives each benchmark file its own copy of the handlers,
// so the compiler inlines them as if that file defined them.
namespace {

// =============================================================================
// Benchmark Handlers and Adapters
// =============================================================================

// Handler tags for benchmarks
HANDLER_TAG(bench_passthrough);
HANDLER_TAG(bench_context_handle);
HANDLER_TAG(bench_multifire);
HANDLER_TAG(bench_echo);
HANDLER_TAG(bench_backpressure);
HANDLER_TAG(bench_backpressure2);
HANDLER_TAG(bench_backpressure3);
HANDLER_TAG(bench_backpressure4);
HANDLER_TAG(bench_event2);
HANDLER_TAG(bench_event3);
HANDLER_TAG(bench_event4);
HANDLER_TAG(bench_event5);
HANDLER_TAG(bench_event6);
HANDLER_TAG(bench_event7);
HANDLER_TAG(bench_event8);
HANDLER_TAG(static_bench1);
HANDLER_TAG(static_bench2);
HANDLER_TAG(static_bench3);
HANDLER_TAG(static_bench4);
HANDLER_TAG(static_bench5);
HANDLER_TAG(static_bench6);
HANDLER_TAG(static_bench7);
HANDLER_TAG(static_bench8);

// Minimal passthrough handler - measures dispatch overhead
struct PassthroughHandler {
  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }

  void onException(
      detail::ContextImpl& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  void onPipelineActive(detail::ContextImpl&) noexcept {}
  void onReadReady(detail::ContextImpl&) noexcept {}

  Result onWrite(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }

  void onWriteReady(detail::ContextImpl&) noexcept {}
  void onPipelineInactive(detail::ContextImpl&) noexcept {}

  void handlerAdded(detail::ContextImpl&) noexcept {}
  void handlerRemoved(detail::ContextImpl&) noexcept {}
};

// Multi-fire handler

// Swallowing handler - doesn't forward messages (measures skip overhead)
struct SwallowingHandler {
  uint64_t swallowed_count{0};

  Result onRead(detail::ContextImpl&, TypeErasedBox&&) noexcept {
    ++swallowed_count;
    return Result::Success; // Don't forward
  }

  void onException(detail::ContextImpl&, folly::exception_wrapper&&) noexcept {
    // Swallowed, don't forward
  }

  void onPipelineActive(detail::ContextImpl&) noexcept {}
  void onReadReady(detail::ContextImpl&) noexcept {}

  Result onWrite(detail::ContextImpl&, TypeErasedBox&&) noexcept {
    ++swallowed_count;
    return Result::Success; // Don't forward
  }

  void onWriteReady(detail::ContextImpl&) noexcept {}
  void onPipelineInactive(detail::ContextImpl&) noexcept {}

  void handlerAdded(detail::ContextImpl&) noexcept {}
  void handlerRemoved(detail::ContextImpl&) noexcept {}
};

// Multi-fire handler - fires N messages per input (measures per-fire overhead)
// Uses pre-allocated template buffer with clone() to avoid allocation overhead
template <int N>
struct MultiFireHandler {
  BytesPtr template_buf;

  MultiFireHandler() : template_buf(folly::IOBuf::create(64)) {
    template_buf->append(64); // Make non-empty for realistic clone
  }

  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&&) noexcept {
    for (int i = 0; i < N; ++i) {
      (void)ctx.fireRead(TypeErasedBox(i));
    }
    return Result::Success;
  }

  void onException(
      detail::ContextImpl& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  void onPipelineActive(detail::ContextImpl&) noexcept {}
  void onReadReady(detail::ContextImpl&) noexcept {}

  Result onWrite(detail::ContextImpl& ctx, TypeErasedBox&&) noexcept {
    for (int i = 0; i < N; ++i) {
      // Clone is cheap - just refcount increment for shared data
      auto buf = template_buf->clone();
      (void)ctx.fireWrite(TypeErasedBox(std::move(buf)));
    }
    return Result::Success;
  }

  void onWriteReady(detail::ContextImpl&) noexcept {}
  void onPipelineInactive(detail::ContextImpl&) noexcept {}

  void handlerAdded(detail::ContextImpl&) noexcept {}
  void handlerRemoved(detail::ContextImpl&) noexcept {}
};

// Echo handler - converts reads to writes (round-trip: read → process → write)
// Uses pre-allocated template buffer with clone() to avoid allocation overhead
struct EchoHandler {
  uint64_t echo_count{0};
  BytesPtr template_buf;

  EchoHandler() : template_buf(folly::IOBuf::create(64)) {
    template_buf->append(64); // Make non-empty for realistic clone
  }

  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&&) noexcept {
    ++echo_count;
    // Clone is cheap - just refcount increment for shared data
    auto buf = template_buf->clone();
    return ctx.fireWrite(TypeErasedBox(std::move(buf)));
  }

  void onException(
      detail::ContextImpl& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  void onReadReady(detail::ContextImpl&) noexcept {}

  Result onWrite(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }

  void onWriteReady(detail::ContextImpl&) noexcept {}
  void onPipelineActive(detail::ContextImpl&) noexcept {}
  void onPipelineInactive(detail::ContextImpl&) noexcept {}

  void handlerAdded(detail::ContextImpl&) noexcept {}
  void handlerRemoved(detail::ContextImpl&) noexcept {}
};

// Backpressure handler

// Simulates a handler that registers for write ready notifications
struct BackpressureHandler {
  uint64_t write_count{0};
  uint64_t write_ready_count{0};
  bool register_on_write{true};

  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }

  void onReadReady(detail::ContextImpl&) noexcept {}

  void onException(
      detail::ContextImpl& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  Result onWrite(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    ++write_count;
    if (register_on_write) {
      ctx.awaitWriteReady(); // Register for callback
    }
    return ctx.fireWrite(std::move(msg));
  }

  void onWriteReady(detail::ContextImpl& ctx) noexcept {
    ++write_ready_count;
    ctx.cancelAwaitWriteReady(); // Unregister
  }

  void onPipelineActive(detail::ContextImpl&) noexcept {}
  void onPipelineInactive(detail::ContextImpl&) noexcept {}

  void handlerAdded(detail::ContextImpl&) noexcept {}
  void handlerRemoved(detail::ContextImpl&) noexcept {}
};

// Simulates a handler that registers for read ready notifications
struct ReadBackpressureHandler {
  uint64_t read_count{0};
  uint64_t read_ready_count{0};
  bool register_on_read{true};

  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    ++read_count;
    if (register_on_read) {
      ctx.awaitReadReady(); // Register for callback
    }
    return ctx.fireRead(std::move(msg));
  }

  void onReadReady(detail::ContextImpl& ctx) noexcept {
    ++read_ready_count;
    ctx.cancelAwaitReadReady(); // Unregister
  }

  void onException(
      detail::ContextImpl& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  Result onWrite(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }

  void onWriteReady(detail::ContextImpl&) noexcept {}
  void onPipelineActive(detail::ContextImpl&) noexcept {}
  void onPipelineInactive(detail::ContextImpl&) noexcept {}

  void handlerAdded(detail::ContextImpl&) noexcept {}
  void handlerRemoved(detail::ContextImpl&) noexcept {}
};

// Source handler (outbound end of pipeline)
struct BenchTransportHandler {
  uint64_t write_count{0};
  uint64_t exception_count{0};

  template <typename Context>
  FOLLY_NOINLINE Result onWrite(Context&, TypeErasedBox&&) noexcept {
    ++write_count;
    return Result::Success;
  }

  void onException(folly::exception_wrapper&&) noexcept { ++exception_count; }

  void pauseRead() noexcept {}
  void resumeRead() noexcept {}
  void onReadReady() noexcept {}

  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

// App handler (inbound end of pipeline)
struct BenchAppHandler {
  uint64_t read_count{0};
  uint64_t exception_count{0};

  template <typename Context>
  FOLLY_NOINLINE Result onRead(Context&, TypeErasedBox&&) noexcept {
    ++read_count;
    return Result::Success;
  }

  void onException(folly::exception_wrapper&&) noexcept { ++exception_count; }

  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
  void onWriteReady() noexcept {}
};

struct TypeBenchEvent : EventTag<std::uint64_t> {};
struct UnusedTypeBenchEvent1 : EventTag<> {};
struct UnusedTypeBenchEvent2 : EventTag<> {};
struct UnusedTypeBenchEvent3 : EventTag<> {};
struct UnusedTypeBenchEvent4 : EventTag<> {};
struct UnusedTypeBenchEvent5 : EventTag<> {};

struct TypeEventBenchHandler : PassthroughHandler {
  using PublishedEvents = Events<
      TypeBenchEvent,
      UnusedTypeBenchEvent1,
      UnusedTypeBenchEvent2,
      UnusedTypeBenchEvent3,
      UnusedTypeBenchEvent4,
      UnusedTypeBenchEvent5>;
  using SubscribedEvents = Events<TypeBenchEvent>;

  template <typename E, typename Context>
    requires std::same_as<E, TypeBenchEvent>
  void on(Context&, const std::uint64_t& value) noexcept {
    sum += value;
  }

  std::uint64_t sum{0};
};

// Simple buffer allocator
struct BenchAllocator {
  BytesPtr allocate(std::size_t size) noexcept {
    return folly::IOBuf::create(size);
  }

  BytesPtr copyBuffer(const void* data, std::size_t size) noexcept {
    return folly::IOBuf::copyBuffer(data, size);
  }
};

// Helper to create a pipeline
[[maybe_unused]] auto makePipeline(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  return PipelineBuilder<
             BenchTransportHandler,
             BenchAppHandler,
             BenchAllocator>()
      .setExecutionDomain(EvbExecutionDomain{evb})
      .setHead(&transport)
      .setTail(&app)
      .setAllocator(&allocator)
      .build();
}

struct PassthroughDuplexHandler {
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

[[maybe_unused]] auto makeDynamicPipeline8(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  return PipelineBuilder<
             BenchTransportHandler,
             BenchAppHandler,
             BenchAllocator>()
      .setExecutionDomain(EvbExecutionDomain{evb})
      .setHead(&transport)
      .setTail(&app)
      .setAllocator(&allocator)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench1_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench2_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench3_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench4_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench5_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench6_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench7_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench8_tag)
      .build();
}

[[maybe_unused]] auto makeStaticPipeline8(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  return StaticPipelineBuilder<
             BenchTransportHandler,
             BenchAppHandler,
             BenchAllocator>(EvbExecutionDomain{evb})
      .setHead(&transport)
      .setTail(&app)
      .setAllocator(&allocator)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench1_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench2_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench3_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench4_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench5_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench6_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench7_tag)
      .addNextDuplex<PassthroughDuplexHandler>(static_bench8_tag)
      .build();
}

template <typename Storage>
auto makePipelineWithHandlers(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator,
    std::size_t handlerCount) {
  PipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator,
      Storage>
      builder;
  builder.setExecutionDomain(EvbExecutionDomain{evb})
      .setHead(&transport)
      .setTail(&app)
      .setAllocator(&allocator);
  for (std::size_t i = 0; i < handlerCount; ++i) {
    builder.template addNextDuplex<PassthroughHandler>(
        static_cast<HandlerId>(i + 1));
  }
  return builder.build();
}

template <typename Storage>
auto makePipelineWithOwnedHandlers(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator,
    std::size_t handlerCount) {
  PipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator,
      Storage>
      builder;
  builder.setExecutionDomain(EvbExecutionDomain{evb})
      .setHead(&transport)
      .setTail(&app)
      .setAllocator(&allocator);
  for (std::size_t i = 0; i < handlerCount; ++i) {
    builder.template addNextDuplex<PassthroughHandler>(
        static_cast<HandlerId>(i + 1), std::make_unique<PassthroughHandler>());
  }
  return builder.build();
}

} // namespace

template <typename>
using SegmentPassthroughHandler = PassthroughDuplexHandler;

inline auto makeStaticPipelineErased8(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  std::vector<ErasedStaticHandler> handlers;
  handlers.reserve(8);
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench1_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench2_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench3_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench4_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench5_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench6_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench7_tag.id));
  handlers.push_back(
      makeErasedStaticHandler<PassthroughDuplexHandler>(static_bench8_tag.id));
  auto builder = StaticPipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator>(EvbExecutionDomain{evb});
  builder.setHead(&transport).setTail(&app).setAllocator(&allocator);
  return std::move(builder).addStaticHandlers(std::move(handlers)).build();
}

// Builds a static pipeline with one erased handler of each type in Hs, in that
// order, with handler IDs 1, 2 and so on.
template <typename... Hs>
auto makeStaticPipelineErasedRun(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  std::vector<ErasedStaticHandler> handlers;
  handlers.reserve(sizeof...(Hs));
  HandlerId id = 0;
  (handlers.push_back(makeErasedStaticHandler<Hs>(++id)), ...);

  auto builder = StaticPipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator>(EvbExecutionDomain{evb});
  builder.setHead(&transport).setTail(&app).setAllocator(&allocator);
  return std::move(builder).addStaticHandlers(std::move(handlers)).build();
}

// Builds a pipeline with makePipeline, then times one read per iteration.
// The timed span of each call also holds the destruction of the pipeline, the
// endpoints and the EventBase when the function returns.
template <typename MakePipeline>
void runFireRead(std::size_t iters, MakePipeline makePipeline) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makePipeline(evb, transport, app, allocator);
  auto& concretePipeline = *pipeline;

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireRead(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(app.read_count);
}

// Builds a pipeline with makePipeline, then times one write per iteration.
// The timed span of each call also holds the destruction of the pipeline, the
// endpoints and the EventBase when the function returns.
template <typename MakePipeline>
void runFireWrite(std::size_t iters, MakePipeline makePipeline) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makePipeline(evb, transport, app, allocator);
  auto& concretePipeline = *pipeline;

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireWrite(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(transport.write_count);
}

inline auto makeStaticPipelineSegment8(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  std::vector<ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentPassthroughHandler>(static_bench1_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench2_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench3_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench4_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench5_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench6_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench7_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench8_tag.id)
          .build());
  auto builder = StaticPipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator>(EvbExecutionDomain{evb});
  builder.setHead(&transport).setTail(&app).setAllocator(&allocator);
  return std::move(builder).addStaticSegments(std::move(segments)).build();
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail::benchmark

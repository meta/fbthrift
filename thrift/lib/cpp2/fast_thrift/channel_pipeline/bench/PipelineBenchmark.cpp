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

/**
 * Pipeline Throughput Microbenchmarks
 *
 * Measures pure pipeline dispatch overhead with pre-allocated messages.
 * All message allocation happens outside the timing loop.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ContextHandle.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineStorage.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>

#include <unistd.h>

#include <folly/Benchmark.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>

#include <array>
#include <cstdint>
#include <memory>
#include <vector>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

// =============================================================================
// Static versus runtime-shaped pipeline dispatch
// =============================================================================

BENCHMARK(DynamicPipeline_FireRead_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeDynamicPipeline8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::compiler_must_not_elide(concretePipeline.fireRead(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_RELATIVE(StaticPipeline_FireRead_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipeline8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireRead(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(app.read_count);
}

namespace apache::thrift::fast_thrift::channel_pipeline::detail::benchmark {

BENCHMARK_RELATIVE(StaticPipelineErased_FireRead_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipelineErased8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireRead(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_RELATIVE(StaticPipelineSegment_FireRead_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipelineSegment8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireRead(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(app.read_count);
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail::benchmark

BENCHMARK(DynamicPipeline_FireWrite_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeDynamicPipeline8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::compiler_must_not_elide(concretePipeline.fireWrite(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK_RELATIVE(StaticPipeline_FireWrite_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipeline8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireWrite(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(transport.write_count);
}

namespace apache::thrift::fast_thrift::channel_pipeline::detail::benchmark {

BENCHMARK_RELATIVE(StaticPipelineErased_FireWrite_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipelineErased8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireWrite(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK_RELATIVE(StaticPipelineSegment_FireWrite_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipelineSegment8(evb, transport, app, allocator);
  auto& concretePipeline = *CHECK_NOTNULL(pipeline.get());
  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(concretePipeline.fireWrite(
        TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(transport.write_count);
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail::benchmark

BENCHMARK_DRAW_LINE();

// =============================================================================
// TypeErasedBox Microbenchmarks
// Measures the overhead of TypeErasedBox construction and access
// =============================================================================

BENCHMARK(TypeErasedBox_Construct_Int, iters) {
  for (size_t i = 0; i < iters; ++i) {
    TypeErasedBox box(static_cast<int>(i));
    folly::doNotOptimizeAway(box);
  }
}

BENCHMARK(TypeErasedBox_Get_Int, iters) {
  TypeErasedBox box(42);
  for (size_t i = 0; i < iters; ++i) {
    auto& val = box.get<int>();
    folly::doNotOptimizeAway(val);
  }
}

BENCHMARK(TypeErasedBox_Construct_IOBuf, iters) {
  for (size_t i = 0; i < iters; ++i) {
    TypeErasedBox box(folly::IOBuf::create(64));
    folly::doNotOptimizeAway(box);
  }
}

BENCHMARK(TypeErasedBox_Get_IOBuf, iters) {
  TypeErasedBox box(folly::IOBuf::create(64));
  for (size_t i = 0; i < iters; ++i) {
    auto& val = box.get<BytesPtr>();
    folly::doNotOptimizeAway(val);
  }
}

BENCHMARK(TypeErasedBox_Take_Int, iters) {
  for (size_t i = 0; i < iters; ++i) {
    TypeErasedBox box(static_cast<int>(i));
    auto val = box.take<int>();
    folly::doNotOptimizeAway(val);
  }
}

BENCHMARK(TypeErasedBox_Get_And_Move_IOBuf, iters) {
  // Pre-allocate boxes outside timing
  folly::BenchmarkSuspender susp;
  std::vector<TypeErasedBox> boxes;
  boxes.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    boxes.emplace_back(folly::IOBuf::create(64));
  }
  susp.dismiss();

  // Measure get + move (what fireWriteToSource does)
  for (size_t i = 0; i < iters; ++i) {
    auto& bytes = boxes[i].get<BytesPtr>();
    BytesPtr moved = std::move(bytes);
    folly::doNotOptimizeAway(moved);
  }
}

BENCHMARK(TypeErasedBox_Take_IOBuf, iters) {
  // Pre-allocate boxes outside timing
  folly::BenchmarkSuspender susp;
  std::vector<TypeErasedBox> boxes;
  boxes.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    boxes.emplace_back(folly::IOBuf::create(64));
  }
  susp.dismiss();

  // Measure take (alternative extraction method)
  for (size_t i = 0; i < iters; ++i) {
    BytesPtr taken = boxes[i].take<BytesPtr>();
    folly::doNotOptimizeAway(taken);
  }
}

BENCHMARK(IOBuf_Clone, iters) {
  // Measure IOBuf clone overhead
  auto template_buf = folly::IOBuf::create(64);
  template_buf->append(64);

  for (size_t i = 0; i < iters; ++i) {
    auto cloned = template_buf->clone();
    folly::doNotOptimizeAway(cloned);
  }
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Event dispatch
// =============================================================================

BENCHMARK(Pipeline_TypeEvent_OneSubscriber, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto handler = std::make_unique<TypeEventBenchHandler>();
  auto* handlerPtr = handler.get();
  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<TypeEventBenchHandler>(
              bench_passthrough_tag, std::move(handler))
          .build();
  auto* context = pipeline->context(bench_passthrough_tag);

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    TypeEventBenchHandler::PublishedEvents::fire<TypeBenchEvent>(
        *context, static_cast<std::uint64_t>(i));
  }
  folly::doNotOptimizeAway(handlerPtr->sum);
}

BENCHMARK(Pipeline_TypeEvent_NoSubscriber, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<TypeEventBenchHandler>(bench_passthrough_tag)
          .build();
  auto* context = pipeline->context(bench_passthrough_tag);

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    TypeEventBenchHandler::PublishedEvents::fire<UnusedTypeBenchEvent1>(
        *context);
  }
}

BENCHMARK(Pipeline_TypeEvent_EightSubscribers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  std::array<TypeEventBenchHandler*, 8> handlers{};
  auto makeHandler = [&handlers](std::size_t index) {
    auto handler = std::make_unique<TypeEventBenchHandler>();
    handlers[index] = handler.get();
    return handler;
  };
  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<TypeEventBenchHandler>(
              bench_passthrough_tag, makeHandler(0))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event2_tag, makeHandler(1))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event3_tag, makeHandler(2))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event4_tag, makeHandler(3))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event5_tag, makeHandler(4))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event6_tag, makeHandler(5))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event7_tag, makeHandler(6))
          .addNextDuplex<TypeEventBenchHandler>(
              bench_event8_tag, makeHandler(7))
          .build();
  auto* context = pipeline->context(bench_passthrough_tag);

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    TypeEventBenchHandler::PublishedEvents::fire<TypeBenchEvent>(
        *context, static_cast<std::uint64_t>(i));
  }
  for (const auto* handler : handlers) {
    folly::doNotOptimizeAway(handler->sum);
  }
}

BENCHMARK(Pipeline_TypeEvent_BoundPublisher, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto handler = std::make_unique<TypeEventBenchHandler>();
  auto* handlerPtr = handler.get();
  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<TypeEventBenchHandler>(
              bench_passthrough_tag, std::move(handler))
          .build();
  auto publisher =
      pipeline->bindEvents<TypeEventBenchHandler::PublishedEvents>();

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    publisher.fire<TypeBenchEvent>(static_cast<std::uint64_t>(i));
  }
  folly::doNotOptimizeAway(handlerPtr->sum);
}

BENCHMARK(Pipeline_TypeEvent_UnboundPublisher, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto handler = std::make_unique<TypeEventBenchHandler>();
  auto* handlerPtr = handler.get();
  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<TypeEventBenchHandler>(
              bench_passthrough_tag, std::move(handler))
          .build();

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    TypeEventBenchHandler::PublishedEvents::fire<TypeBenchEvent>(
        *pipeline, static_cast<std::uint64_t>(i));
  }
  folly::doNotOptimizeAway(handlerPtr->sum);
}

BENCHMARK(Pipeline_TypeEvent_Build, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline =
        PipelineBuilder<
            BenchTransportHandler,
            BenchAppHandler,
            BenchAllocator>()
            .setExecutionDomain(EvbExecutionDomain{evb})
            .setHead(&transport)
            .setTail(&app)
            .setAllocator(&allocator)
            .addNextDuplex<TypeEventBenchHandler>(bench_passthrough_tag)
            .build();
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK(Pipeline_Build_8Handlers_Large, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
        evb, transport, app, allocator, 8);
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK(Pipeline_Build_8Handlers_Small, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = makePipelineWithHandlers<pipeline_storage::Small>(
        evb, transport, app, allocator, 8);
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK(Pipeline_Build_8Handlers_Small_HeapHandlers, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = makePipelineWithOwnedHandlers<pipeline_storage::Small>(
        evb, transport, app, allocator, 8);
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK(Pipeline_Build_12Handlers_Large, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
        evb, transport, app, allocator, 12);
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK(Pipeline_Build_12Handlers_Medium, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = makePipelineWithHandlers<pipeline_storage::Medium>(
        evb, transport, app, allocator, 12);
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK(Pipeline_Build_12Handlers_Medium_HeapHandlers, iters) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = makePipelineWithOwnedHandlers<pipeline_storage::Medium>(
        evb, transport, app, allocator, 12);
    folly::doNotOptimizeAway(pipeline.get());
  }
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// ContextHandle one-shot EventBase handoff
// =============================================================================

BENCHMARK(ContextHandle_FireReadHandoff, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<PassthroughHandler>(bench_context_handle_tag)
          .build();
  auto* context = pipeline->context(bench_context_handle_tag);

  susp.dismiss();
  for (size_t i = 0; i < iters; ++i) {
    ContextHandle{*context}.fireRead(TypeErasedBox(static_cast<int>(i)));
    evb.loopOnce();
  }
  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Pipeline fireRead Throughput (0 handlers - baseline)
// =============================================================================

BENCHMARK(Pipeline_FireRead_0Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipeline(evb, transport, app, allocator);

  // Create template buffer once, use clone for fair comparison with write path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  // Pre-allocate messages OUTSIDE timing loop using clone
  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  // Only measure dispatch
  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

// =============================================================================
// Pipeline fireWrite Throughput (0 handlers - baseline)
// =============================================================================

BENCHMARK(Pipeline_FireWrite_0Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipeline(evb, transport, app, allocator);

  // Create template buffer once, use clone for fair comparison with read path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  // Pre-allocate IOBufs OUTSIDE timing loop using clone
  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Pipeline fire_read with varying handler counts
// =============================================================================

// Compared with 0 handlers, 1, 4 and 8 handlers add about 0.4, 2.7 and 6.8 ns
// per read or write. The build was opt-clang-lto, on one pinned core.

BENCHMARK(Pipeline_FireRead_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
      evb, transport, app, allocator, 1);

  // Create template buffer once, use clone for fair comparison with write path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Pipeline_FireRead_4Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
      evb, transport, app, allocator, 4);

  // Create template buffer once, use clone for fair comparison with write path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Pipeline_FireRead_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
      evb, transport, app, allocator, 8);

  // Create template buffer once, use clone for fair comparison with write path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Pipeline fire_write with varying handler counts
// =============================================================================

BENCHMARK(Pipeline_FireWrite_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
      evb, transport, app, allocator, 1);

  // Create template buffer once, use clone for fair comparison with read path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK(Pipeline_FireWrite_4Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
      evb, transport, app, allocator, 4);

  // Create template buffer once, use clone for fair comparison with read path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK(Pipeline_FireWrite_8Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline = makePipelineWithHandlers<pipeline_storage::Large>(
      evb, transport, app, allocator, 8);

  // Create template buffer once, use clone for fair comparison with read path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Swallowing Handler Benchmarks (handler doesn't forward)
// =============================================================================

BENCHMARK(Pipeline_FireRead_Swallow_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<PassthroughHandler>(bench_passthrough_tag)
          .build();

  // Create template buffer once, use clone for fair comparison with write path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Pipeline_FireWrite_Passthrough_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<PassthroughHandler>(bench_passthrough_tag)
          .build();

  // Create template buffer once, use clone for fair comparison with read path
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Multi-Fire Handler Benchmarks (handler fires N times per input)
// =============================================================================

BENCHMARK(Pipeline_FireRead_MultiFire_3x, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<MultiFireHandler<3>>(bench_multifire_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  // App receives 3x the messages
  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Pipeline_FireRead_MultiFire_10x, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<MultiFireHandler<10>>(bench_multifire_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  // App receives 10x the messages
  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Passthrough Handler Benchmark (1 handler - baseline for comparison)
// =============================================================================

BENCHMARK(Pipeline_FireRead_Passthrough_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<PassthroughHandler>(bench_passthrough_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Round-Trip Benchmarks (read → handler → write)
// Simulates request/response flow: message comes in, handler processes and
// sends response back out
// =============================================================================

BENCHMARK(Pipeline_RoundTrip_Echo_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  // Echo handler converts reads to writes
  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<EchoHandler>(bench_echo_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  // Messages went in via read, came out via write to transport
  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Backpressure Benchmarks
// Measures overhead of ready registration/unregistration and callbacks
// =============================================================================

// Each iteration writes one message. The handler's onWrite arms write-ready,
// and the loop then cancels it. A timed pair against the same loop without
// the cancel measured +0.2 ns per message. Its 95% interval, -0.2 to +0.6 ns,
// includes zero.
BENCHMARK(Backpressure_RegisterUnregister_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<BackpressureHandler>(bench_backpressure_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  detail::ContextImpl* const ctx = pipeline->context(bench_backpressure_tag);

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
    ctx->cancelAwaitWriteReady();
  }

  folly::doNotOptimizeAway(transport.write_count);
}

BENCHMARK(Pipeline_FireWrite_Backpressure_ResumeWrite, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<BackpressureHandler>(bench_backpressure_tag)
          .build();

  // Create template buffer for cloning (avoids allocation in timed loop)
  auto templateBuf = folly::IOBuf::create(64);

  // Register the handler once
  (void)pipeline->fireWrite(TypeErasedBox(templateBuf->clone()));

  susp.dismiss();

  // Measure repeated onWriteReady calls
  // Handler unregisters then re-registers via the fireWrite call
  for (size_t i = 0; i < iters; ++i) {
    pipeline->onWriteReady(); // Calls callback, handler unregisters
    // Re-register for next iteration (clone is cheap, no heap allocation)
    (void)pipeline->fireWrite(TypeErasedBox(templateBuf->clone()));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

// Measures onWriteReady callback dispatch with 4 registered handlers
BENCHMARK(Backpressure_OnWriteReady_4Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<BackpressureHandler>(bench_backpressure_tag)
          .addNextDuplex<BackpressureHandler>(bench_backpressure2_tag)
          .addNextDuplex<BackpressureHandler>(bench_backpressure3_tag)
          .addNextDuplex<BackpressureHandler>(bench_backpressure4_tag)
          .build();

  // Create template buffer for cloning (avoids allocation in timed loop)
  auto templateBuf = folly::IOBuf::create(64);

  // Register all 4 handlers
  (void)pipeline->fireWrite(TypeErasedBox(templateBuf->clone()));

  susp.dismiss();

  // Measure repeated onWriteReady calls with 4 handlers
  for (size_t i = 0; i < iters; ++i) {
    pipeline->onWriteReady(); // Calls 4 callbacks
    // Re-register all for next iteration (clone is cheap, no heap allocation)
    (void)pipeline->fireWrite(TypeErasedBox(templateBuf->clone()));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

// Measures full backpressure cycle: write -> backpressure -> onWriteReady
// Compares to normal passthrough to show overhead
BENCHMARK(Backpressure_FullCycle_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<BackpressureHandler>(bench_backpressure_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  // Full cycle: write (registers) -> onWriteReady (unregisters)
  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
    pipeline->onWriteReady();
  }

  folly::doNotOptimizeAway(transport.write_count);
}

// Baseline comparison: passthrough without backpressure registration
BENCHMARK_RELATIVE(Backpressure_Baseline_Passthrough, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<PassthroughHandler>(bench_passthrough_tag)
          .build();

  // Create template buffer once, use clone for fair comparison
  auto templateBuf = folly::IOBuf::create(64);
  templateBuf->append(64);

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(templateBuf->clone());
  }

  susp.dismiss();

  // Just passthrough, no backpressure overhead
  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireWrite(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(transport.write_count);
}

// =============================================================================
// Read Backpressure Benchmarks
// Measures overhead of awaitReadReady/onReadReady callback path
// =============================================================================

BENCHMARK(Backpressure_RegisterUnregisterRead_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure_tag)
          .build();

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(static_cast<int>(i));
  }

  detail::ContextImpl* const ctx = pipeline->context(bench_backpressure_tag);

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
    ctx->cancelAwaitReadReady();
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Pipeline_FireRead_Backpressure_ResumeRead, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure_tag)
          .build();

  // Register once.
  (void)pipeline->fireRead(TypeErasedBox(0));

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    pipeline->onReadReady(); // Calls callback, handler unregisters
    (void)pipeline->fireRead(TypeErasedBox(static_cast<int>(i))); // Re-register
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Backpressure_OnReadReady_4Handlers, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure_tag)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure2_tag)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure3_tag)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure4_tag)
          .build();

  (void)pipeline->fireRead(TypeErasedBox(0)); // Register all handlers

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    pipeline->onReadReady(); // Calls 4 callbacks
    (void)pipeline->fireRead(TypeErasedBox(static_cast<int>(i))); // Re-register
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK(Backpressure_FullCycle_Read_1Handler, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<ReadBackpressureHandler>(bench_backpressure_tag)
          .build();

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(static_cast<int>(i));
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
    pipeline->onReadReady();
  }

  folly::doNotOptimizeAway(app.read_count);
}

BENCHMARK_RELATIVE(Backpressure_Baseline_PassthroughRead, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  auto pipeline =
      PipelineBuilder<BenchTransportHandler, BenchAppHandler, BenchAllocator>()
          .setExecutionDomain(EvbExecutionDomain{evb})
          .setHead(&transport)
          .setTail(&app)
          .setAllocator(&allocator)
          .addNextDuplex<PassthroughHandler>(bench_passthrough_tag)
          .build();

  std::vector<TypeErasedBox> messages;
  messages.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    messages.emplace_back(static_cast<int>(i));
  }

  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    (void)pipeline->fireRead(std::move(messages[i]));
  }

  folly::doNotOptimizeAway(app.read_count);
}

// =============================================================================
// PipelineRef vs FusedLink Seam Benchmarks (Single-Hot & 64K Cold Working Set)
// =============================================================================

BENCHMARK_DRAW_LINE();

namespace {

struct SeamPassthroughHandler {
  uint64_t count{0};
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ++count;
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ++count;
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
};

struct SeamStage {
  uint64_t reads{0};
  uint64_t writes{0};
  PipelineRef nextRef;
  PipelineRef prevRef;
  FusedReadLink nextFused;
  FusedWriteLink prevFused;
  bool useFused{false};

  template <typename Context>
  Result onRead(Context&, TypeErasedBox&& msg) noexcept {
    ++reads;
    if (useFused) {
      return nextFused ? nextFused.fireWithinScope(std::move(msg))
                       : Result::Success;
    }
    return nextRef ? nextRef.fireRead(std::move(msg)) : Result::Success;
  }

  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&& msg) noexcept {
    ++writes;
    if (useFused) {
      return prevFused ? prevFused.fireWithinScope(std::move(msg))
                       : Result::Success;
    }
    return prevRef ? prevRef.fireWrite(std::move(msg)) : Result::Success;
  }

  void onException(folly::exception_wrapper&&) noexcept {}
  void onReadReady() noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

struct ThreeStageConn {
  SimpleBufferAllocator alloc;
  SeamStage s0;
  SeamStage s1;
  SeamStage s2;
  PipelineOwner p0;
  PipelineOwner p1;
  PipelineOwner p2;
  FusedReadLink entryRead;
  FusedWriteLink entryWrite;

  ThreeStageConn(folly::EventBase& evb, bool fused) {
    s0.useFused = fused;
    s1.useFused = fused;
    s2.useFused = fused;
    p0 = PipelineOwner(
        StaticPipelineBuilder<SeamStage, SeamStage>(EvbExecutionDomain(evb))
            .setHead(&s0)
            .setTail(&s0)
            .setAllocator(&alloc)
            .addNextDuplex<SeamPassthroughHandler>(bench_passthrough_tag)
            .build());
    p1 = PipelineOwner(
        StaticPipelineBuilder<SeamStage, SeamStage>(EvbExecutionDomain(evb))
            .setHead(&s1)
            .setTail(&s1)
            .setAllocator(&alloc)
            .addNextDuplex<SeamPassthroughHandler>(bench_passthrough_tag)
            .build());
    p2 = PipelineOwner(
        StaticPipelineBuilder<SeamStage, SeamStage>(EvbExecutionDomain(evb))
            .setHead(&s2)
            .setTail(&s2)
            .setAllocator(&alloc)
            .addNextDuplex<SeamPassthroughHandler>(bench_passthrough_tag)
            .build());
    if (fused) {
      entryRead = PipelineFusor::fuseRead(p0.ref());
      s0.nextFused = PipelineFusor::fuseRead(p0.ref(), p1.ref());
      s1.nextFused = PipelineFusor::fuseRead(p1.ref(), p2.ref());
      entryWrite = PipelineFusor::fuseWrite(p2.ref());
      s2.prevFused = PipelineFusor::fuseWrite(p2.ref(), p1.ref());
      s1.prevFused = PipelineFusor::fuseWrite(p1.ref(), p0.ref());
    } else {
      s0.nextRef = p1.ref();
      s1.nextRef = p2.ref();
      s2.prevRef = p1.ref();
      s1.prevRef = p0.ref();
    }
  }

  ~ThreeStageConn() {
    entryRead.reset();
    entryWrite.reset();
    s0.nextFused.reset();
    s1.nextFused.reset();
    s1.prevFused.reset();
    s2.prevFused.reset();
    p2.reset();
    p1.reset();
    p0.reset();
  }
};

} // namespace

BENCHMARK(PipelineRef_3StageChain_Hot_RoundTrip, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  ThreeStageConn conn(evb, /*fused=*/false);
  susp.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    auto r = conn.p0->fireRead(TypeErasedBox{static_cast<int>(i)});
    auto w = conn.p2->fireWrite(TypeErasedBox{static_cast<int>(i)});
    folly::doNotOptimizeAway(r);
    folly::doNotOptimizeAway(w);
  }
  folly::doNotOptimizeAway(conn.s2.reads);
  folly::doNotOptimizeAway(conn.s0.writes);
}

BENCHMARK_RELATIVE(FusedLink_3StageChain_Hot_RoundTrip, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  ThreeStageConn conn(evb, /*fused=*/true);
  susp.dismiss();

  FusedDispatchScope scope;
  for (size_t i = 0; i < iters; ++i) {
    auto r = conn.entryRead.fireWithinScope(TypeErasedBox{static_cast<int>(i)});
    auto w =
        conn.entryWrite.fireWithinScope(TypeErasedBox{static_cast<int>(i)});
    folly::doNotOptimizeAway(r);
    folly::doNotOptimizeAway(w);
  }
  folly::doNotOptimizeAway(conn.s2.reads);
  folly::doNotOptimizeAway(conn.s0.writes);
}

BENCHMARK(PipelineRef_3StageChain_Cold64K_RoundTrip, iters) {
  static folly::EventBase evb;
  static constexpr size_t kConns = 65536;
  static auto* conns = [] {
    auto* v = new std::vector<std::unique_ptr<ThreeStageConn>>();
    v->reserve(kConns);
    for (size_t i = 0; i < kConns; ++i) {
      v->push_back(std::make_unique<ThreeStageConn>(evb, /*fused=*/false));
    }
    return v;
  }();

  size_t idx = 0;
  for (size_t i = 0; i < iters; ++i) {
    idx = (idx + 7919) & (kConns - 1);
    auto& c = *(*conns)[idx];
    auto r = c.p0->fireRead(TypeErasedBox{static_cast<int>(i)});
    auto w = c.p2->fireWrite(TypeErasedBox{static_cast<int>(i)});
    folly::doNotOptimizeAway(r);
    folly::doNotOptimizeAway(w);
  }
  folly::doNotOptimizeAway((*conns)[idx]->s2.reads);
}

BENCHMARK_RELATIVE(FusedLink_3StageChain_Cold64K_RoundTrip, iters) {
  static folly::EventBase evb;
  static constexpr size_t kConns = 65536;
  static auto* conns = [] {
    auto* v = new std::vector<std::unique_ptr<ThreeStageConn>>();
    v->reserve(kConns);
    for (size_t i = 0; i < kConns; ++i) {
      v->push_back(std::make_unique<ThreeStageConn>(evb, /*fused=*/true));
    }
    return v;
  }();

  FusedDispatchScope scope;
  size_t idx = 0;
  for (size_t i = 0; i < iters; ++i) {
    idx = (idx + 7919) & (kConns - 1);
    auto& c = *(*conns)[idx];
    auto r = c.entryRead.fireWithinScope(TypeErasedBox{static_cast<int>(i)});
    auto w = c.entryWrite.fireWithinScope(TypeErasedBox{static_cast<int>(i)});
    folly::doNotOptimizeAway(r);
    folly::doNotOptimizeAway(w);
  }
  folly::doNotOptimizeAway((*conns)[idx]->s2.reads);
}

// =============================================================================
// Main
// =============================================================================

int main(int argc, char** argv) {
  alarm(180);
  folly::gflags::ParseCommandLineFlags(&argc, &argv, true);
  folly::runBenchmarks();
  return 0;
}

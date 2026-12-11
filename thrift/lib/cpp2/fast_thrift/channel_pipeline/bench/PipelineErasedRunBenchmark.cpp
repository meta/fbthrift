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
 * Erased hops of distinct handler types, domain queries, the dynamic entry,
 * and a write-ready pass that a handler starts
 *
 * The times come from mode/opt on a 192-CPU devserver, the median of 5 runs.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ContextImpl.h>

#include <glog/logging.h>
#include <folly/Benchmark.h>
#include <folly/io/async/EventBase.h>

#include <cstddef>
#include <cstdint>
#include <utility>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

// Each type adds its own constant per message, so the linker cannot fold the
// types into one function.
template <std::uint64_t N>
struct DistinctDuplexHandler : PassthroughDuplexHandler {
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    seen += N;
    return ctx.fireRead(std::move(msg));
  }

  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    seen += N;
    return ctx.fireWrite(std::move(msg));
  }

  std::uint64_t seen{0};
};

// Asks its context on each read whether it runs on the domain's thread.
struct DomainThreadQueryHandler : PassthroughDuplexHandler {
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    folly::doNotOptimizeAway(ctx.inRunningDomainThread());
    return ctx.fireRead(std::move(msg));
  }
};

// Reads the domain's executor through its dynamic pipeline on each read.
struct PipelineDomainReadHandler : PassthroughDuplexHandler {
  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    folly::doNotOptimizeAway(ctx.pipeline()->executionDomain().getExecutor());
    return ctx.fireRead(std::move(msg));
  }
};

// Reads the domain's executor through the pipeline reference of its erased
// context on each read.
struct PipelineRefDomainReadHandler : PassthroughDuplexHandler {
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    folly::doNotOptimizeAway(ctx.pipeline()
                                 .template executionDomain<EvbExecutionDomain>()
                                 .getExecutor());
    return ctx.fireRead(std::move(msg));
  }
};

// Starts a write-ready pass from its own context on each read, as a handler
// does when a state of its own that held writes back clears.
struct WritePassStarter : PassthroughHandler {
  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    ctx.pipeline()->onWriteReady();
    return ctx.fireRead(std::move(msg));
  }
};

// Counts the write-ready wake-ups of all instances in one counter.
struct CountingBackpressureHandler : BackpressureHandler {
  static inline std::uint64_t writeReadyWakeUps{0};

  void onWriteReady(detail::ContextImpl& ctx) noexcept {
    ++writeReadyWakeUps;
    BackpressureHandler::onWriteReady(ctx);
  }
};

auto makeStaticPipelineErased8Types(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  return makeStaticPipelineErasedRun<
      DistinctDuplexHandler<1>,
      DistinctDuplexHandler<2>,
      DistinctDuplexHandler<3>,
      DistinctDuplexHandler<4>,
      DistinctDuplexHandler<5>,
      DistinctDuplexHandler<6>,
      DistinctDuplexHandler<7>,
      DistinctDuplexHandler<8>>(evb, transport, app, allocator);
}

template <typename H>
auto makeDynamicPipeline1(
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
      .addNextDuplex<H>(static_bench1_tag)
      .build();
}

} // namespace

// Reads take 24.3 ns and 242 instructions, and writes 22.2 ns and 193. That
// is 2.8 and 1.9 ns more than StaticPipelineErased_Fire(Read|Write)_8Handlers,
// whose 8 handlers share one type. The 8 extra instructions are the additions.
BENCHMARK(StaticPipelineErased8Types_FireRead_8Handlers, iters) {
  runFireRead(iters, makeStaticPipelineErased8Types);
}

BENCHMARK(StaticPipelineErased8Types_FireWrite_8Handlers, iters) {
  runFireWrite(iters, makeStaticPipelineErased8Types);
}

// The erased domain query adds 39 instructions per message: 8.2 ns against
// 4.1 ns for the passthrough row. The domain read through the pipeline
// reference adds 35 instructions and also takes 8.2 ns.
BENCHMARK(StaticPipelineErased_Passthrough_1Handler, iters) {
  runFireRead(iters, makeStaticPipelineErasedRun<PassthroughDuplexHandler>);
}

BENCHMARK(StaticPipelineErased_DomainAccess_1Handler, iters) {
  runFireRead(iters, makeStaticPipelineErasedRun<DomainThreadQueryHandler>);
}

BENCHMARK(StaticPipelineErased_PipelineDomain_1Handler, iters) {
  runFireRead(iters, makeStaticPipelineErasedRun<PipelineRefDomainReadHandler>);
}

// The dynamic domain read through the pipeline adds 36 instructions per
// message: 7.1 ns against 4.4 ns for the entry row.
BENCHMARK(DynamicPipeline_Entry_FireRead_1Handler, iters) {
  runFireRead(iters, makeDynamicPipeline1<PassthroughDuplexHandler>);
}

BENCHMARK(DynamicPipeline_DomainAccess_1Handler, iters) {
  runFireRead(iters, makeDynamicPipeline1<PipelineDomainReadHandler>);
}

// Each iteration writes one message, so the 3 backpressure handlers wait for
// write ready. Then it reads one message, and the starter's pass wakes them.
//
// An iteration takes 32.5 ns and 451 instructions, the wake-up count
// included. Without the pass, the check after the loop fails.
BENCHMARK(DynamicPipeline_HandlerWritePass_4Handlers, iters) {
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
          .addNextDuplex<WritePassStarter>(bench_passthrough_tag)
          .addNextDuplex<CountingBackpressureHandler>(bench_backpressure_tag)
          .addNextDuplex<CountingBackpressureHandler>(bench_backpressure2_tag)
          .addNextDuplex<CountingBackpressureHandler>(bench_backpressure3_tag)
          .build();
  CountingBackpressureHandler::writeReadyWakeUps = 0;

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::compiler_must_not_elide(
        pipeline->fireWrite(TypeErasedBox{static_cast<std::uint64_t>(i)}));
    folly::compiler_must_not_elide(
        pipeline->fireRead(TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  susp.rehire();

  folly::doNotOptimizeAway(transport.write_count);
  folly::doNotOptimizeAway(app.read_count);
  // The write before each read makes the 3 handlers wait, so each read's pass
  // wakes each of them once.
  CHECK_EQ(
      CountingBackpressureHandler::writeReadyWakeUps, 3 * std::uint64_t{iters});
}

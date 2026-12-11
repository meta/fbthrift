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
 * Static ready passes, and static fires while an endpoint holds a guard
 *
 * The ready rows arm every handler with one message, then run one ready pass
 * and one message per iteration, so each pass wakes every handler once. The
 * messages hold an integer, so the loop allocates nothing. The times come
 * from mode/opt on a 192-CPU devserver, the median of 5 runs.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>

#include <glog/logging.h>
#include <folly/Benchmark.h>
#include <folly/io/async/EventBase.h>

#include <cstddef>
#include <cstdint>
#include <utility>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

// Waits for write ready on each write and for read ready on each read, and
// stops waiting when the wake-up comes.
struct ReadyArmingHandler : PassthroughDuplexHandler {
  // Counts the wake-ups of all instances, because a row cannot reach the
  // erased handlers inside its pipeline.
  static inline std::uint64_t wakeUps{0};

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }

  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ++wakeUps;
    ctx.cancelAwaitReadReady();
  }

  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }

  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ++wakeUps;
    ctx.cancelAwaitWriteReady();
  }
};

auto makeStaticReadyPipeline4(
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
      .addNextDuplex<ReadyArmingHandler>(static_bench1_tag)
      .addNextDuplex<ReadyArmingHandler>(static_bench2_tag)
      .addNextDuplex<ReadyArmingHandler>(static_bench3_tag)
      .addNextDuplex<ReadyArmingHandler>(static_bench4_tag)
      .build();
}

template <typename MakePipeline>
void runWriteReadyPasses(
    std::size_t iters, std::size_t handlerCount, MakePipeline makePipeline) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makePipeline(evb, transport, app, allocator);
  (void)pipeline->fireWrite(TypeErasedBox{std::uint64_t{0}});
  ReadyArmingHandler::wakeUps = 0;

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    pipeline->onWriteReady();
    folly::compiler_must_not_elide(
        pipeline->fireWrite(TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  susp.rehire();

  folly::doNotOptimizeAway(transport.write_count);
  // The fire before each pass makes every handler wait, so each pass wakes
  // each handler once.
  CHECK_EQ(ReadyArmingHandler::wakeUps, handlerCount * iters);
}

template <typename MakePipeline>
void runReadReadyPasses(
    std::size_t iters, std::size_t handlerCount, MakePipeline makePipeline) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makePipeline(evb, transport, app, allocator);
  (void)pipeline->fireRead(TypeErasedBox{std::uint64_t{0}});
  ReadyArmingHandler::wakeUps = 0;

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    pipeline->onReadReady();
    folly::compiler_must_not_elide(
        pipeline->fireRead(TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  susp.rehire();

  folly::doNotOptimizeAway(app.read_count);
  // The fire before each pass makes every handler wait, so each pass wakes
  // each handler once.
  CHECK_EQ(ReadyArmingHandler::wakeUps, handlerCount * iters);
}

// Holds a guard for the whole loop, as a production endpoint holds one for
// the pipeline's life, so no fire takes the guard count to zero.
template <typename Fire>
void runGuardedFires(std::size_t iters, Fire fire) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipeline8(evb, transport, app, allocator);
  auto& concretePipeline = *pipeline;
  const decltype(pipeline)::element_type::Guard guard(pipeline.get());

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(i);
    folly::compiler_must_not_elide(
        fire(concretePipeline, TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  susp.rehire();
  folly::doNotOptimizeAway(app.read_count);
  folly::doNotOptimizeAway(transport.write_count);
}

} // namespace

// The typed rows, with 4 handlers, take 8.9 ns per write-ready iteration and
// 9.8 ns per read-ready iteration. Their dynamic twins, also with 4 handlers,
// take 46.0 and 30.2 ns, and the write twin also clones a buffer per write.
//
// The erased rows have 8 handlers and take 75 ns. Each erased handler arms and
// wakes through function pointers.
BENCHMARK(StaticPipeline_OnWriteReady_4Handlers, iters) {
  runWriteReadyPasses(iters, 4, makeStaticReadyPipeline4);
}

BENCHMARK(StaticPipeline_OnReadReady_4Handlers, iters) {
  runReadReadyPasses(iters, 4, makeStaticReadyPipeline4);
}

BENCHMARK(StaticPipelineErased_WriteReady_8Handlers, iters) {
  runWriteReadyPasses(
      iters,
      8,
      makeStaticPipelineErasedRun<
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler>);
}

BENCHMARK(StaticPipelineErased_ReadReady_8Handlers, iters) {
  runReadReadyPasses(
      iters,
      8,
      makeStaticPipelineErasedRun<
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler,
          ReadyArmingHandler>);
}

// The held guard keeps each fire's guard count above zero, so a fire skips the
// check for a pending destroy. A fire takes 3.1 ns and 34 instructions here,
// and 3.4 ns and 36 instructions in StaticPipeline_Fire(Read|Write)_8Handlers.
BENCHMARK(StaticPipelineGuardedEnds_FireRead_8Handlers, iters) {
  runGuardedFires(iters, [](auto& pipeline, TypeErasedBox&& msg) {
    return pipeline.fireRead(std::move(msg));
  });
}

BENCHMARK(StaticPipelineGuardedEnds_FireWrite_8Handlers, iters) {
  runGuardedFires(iters, [](auto& pipeline, TypeErasedBox&& msg) {
    return pipeline.fireWrite(std::move(msg));
  });
}

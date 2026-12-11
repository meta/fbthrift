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
 * Static pipelines built from segments: two typed segments, erased handlers
 * each in its own segment, and a segment handler that allocates through the
 * pipeline
 *
 * The times come from mode/opt on a 192-CPU devserver, the median of 5 runs.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticSegment.h>

#include <folly/Benchmark.h>
#include <folly/io/async/EventBase.h>

#include <cstddef>
#include <utility>
#include <vector>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

// Returns a null BytesPtr, so an allocation through the pipeline does no heap
// work and the row times only the path to the allocator.
struct NullBenchAllocator {
  BytesPtr allocate(std::size_t) noexcept { return nullptr; }

  BytesPtr copyBuffer(const void*, std::size_t) noexcept { return nullptr; }
};

// Asks the pipeline's allocator for a buffer on each read.
struct AllocatingHandler : PassthroughDuplexHandler {
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    const BytesPtr buffer = ctx.allocate(64);
    folly::doNotOptimizeAway(buffer.get());
    return ctx.fireRead(std::move(msg));
  }
};

template <typename>
using AllocatingSegmentHandler = AllocatingHandler;

auto makeStaticPipelineSegmentPair8(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  std::vector<detail::ErasedStaticSegment> segments;
  segments.reserve(2);
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentPassthroughHandler>(static_bench1_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench2_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench3_tag.id)
          .addHandler<SegmentPassthroughHandler>(static_bench4_tag.id)
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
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

auto makeStaticPipelineMixed8(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& allocator) {
  std::vector<detail::ErasedStaticSegment> segments;
  segments.reserve(8);
  for (HandlerId id = 1; id <= 8; ++id) {
    segments.push_back(makeErasedStaticHandlerSegment(
        detail::makeErasedStaticHandler<PassthroughDuplexHandler>(id)));
  }
  auto builder = StaticPipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator>(EvbExecutionDomain{evb});
  builder.setHead(&transport).setTail(&app).setAllocator(&allocator);
  return std::move(builder).addStaticSegments(std::move(segments)).build();
}

// Takes the shared row loop's allocator argument and uses a NullBenchAllocator
// instead. The allocator holds no state, so one instance serves every pipeline.
auto makeStaticPipelineSegmentAllocate1(
    folly::EventBase& evb,
    BenchTransportHandler& transport,
    BenchAppHandler& app,
    BenchAllocator& /* unused */) {
  static NullBenchAllocator nullAllocator;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<AllocatingSegmentHandler>(static_bench1_tag.id)
          .build());
  auto builder = StaticPipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      NullBenchAllocator>(EvbExecutionDomain{evb});
  builder.setHead(&transport).setTail(&app).setAllocator(&nullAllocator);
  return std::move(builder).addStaticSegments(std::move(segments)).build();
}

} // namespace

// Two segments of 4 take 8.0 ns and 84 instructions per read, and 7.9 ns and
// 75 per write. One segment of 8, in StaticPipelineSegment_Fire(Read|Write)_
// 8Handlers, takes 5.7 and 5.5 ns with 62 and 57 instructions. So the second
// segment adds about 20 instructions per message.
BENCHMARK(StaticPipelineSegmentPair_FireRead_8Handlers, iters) {
  runFireRead(iters, makeStaticPipelineSegmentPair8);
}

BENCHMARK(StaticPipelineSegmentPair_FireWrite_8Handlers, iters) {
  runFireWrite(iters, makeStaticPipelineSegmentPair8);
}

// Eight erased handlers, each in its own segment, take 102 ns and 1,076
// instructions per read, and 93 ns and 983 per write. In one erased run they
// take 21.5 and 20.3 ns with 234 and 185 instructions. So over these 8
// segments, a one-handler segment adds about 100 instructions per message.
//
// Each hop walks the segments before its target, so the average grows with
// the number of segments.
BENCHMARK(StaticPipelineMixed_FireRead_8Handlers, iters) {
  runFireRead(iters, makeStaticPipelineMixed8);
}

BENCHMARK(StaticPipelineMixed_FireWrite_8Handlers, iters) {
  runFireWrite(iters, makeStaticPipelineMixed8);
}

// A read takes 5.8 ns and 80 instructions. Without the allocation it runs 58
// instructions, so one allocation through the pipeline costs 22.
BENCHMARK(StaticPipelineSegment_Allocate_1Handler, iters) {
  runFireRead(iters, makeStaticPipelineSegmentAllocate1);
}

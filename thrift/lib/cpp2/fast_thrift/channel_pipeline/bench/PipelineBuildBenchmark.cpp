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
 * Build and destroy of pipelines shaped like production ones
 *
 * Each iteration builds one pipeline and destroys it. The static rows make
 * their erased handles from one factory per handle into a list reserved for
 * exactly that many, as the server's connection factory does.
 *
 * The times come from mode/opt on a 192-CPU devserver, the median of 5 runs.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBuildShapes.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>

#include <folly/Benchmark.h>
#include <folly/io/async/EventBase.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <utility>
#include <vector>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

// Builds and destroys one pipeline per iteration with the benchmark
// endpoints. The caller's suspender covers the setup and the teardown:
// runBuilds() suspends it again after the loop, and the caller declares it
// first, so it ends last.
template <typename Build>
void runBuilds(
    folly::BenchmarkSuspender& susp, std::size_t iters, const Build& build) {
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    auto pipeline = build(evb, transport, app, allocator, i);
    folly::doNotOptimizeAway(pipeline.get());
  }
  susp.rehire();
}

void buildErasedRuns(std::size_t iters, std::size_t handlerCount) {
  folly::BenchmarkSuspender susp;
  const std::vector<std::function<detail::ErasedStaticHandler()>> factories =
      detail::build_shapes::makeForwardingFactories(handlerCount);
  runBuilds(
      susp,
      iters,
      [&factories](
          auto& evb, auto& head, auto& tail, auto& allocator, std::size_t) {
        return detail::build_shapes::buildErasedRun(
            evb, head, tail, allocator, factories);
      });
}

} // namespace

// A build and destroy takes 145 ns with 5 handles and 207 ns with 8. Each of
// the 3 extra handles adds about 20 ns and 224 instructions.
BENCHMARK(StaticPipelineErased_Build_5Handlers, iters) {
  buildErasedRuns(iters, 5);
}

BENCHMARK(StaticPipelineErased_Build_8Handlers, iters) {
  buildErasedRuns(iters, 8);
}

// 2 typed handlers, a run of 5 erased handlers and 3 typed handlers. Three of
// the erased handlers subscribe to one event key each. A build and destroy
// takes 176 ns, 31 ns more than StaticPipelineErased_Build_5Handlers.
BENCHMARK(StaticPipelineErasedThrift_Build_5Handlers, iters) {
  folly::BenchmarkSuspender susp;
  const std::vector<std::function<detail::ErasedStaticHandler()>> factories =
      detail::build_shapes::makeThriftShapeFactories();
  runBuilds(
      susp,
      iters,
      [&factories](
          auto& evb, auto& head, auto& tail, auto& allocator, std::size_t) {
        return detail::build_shapes::buildThriftShape(
            evb, head, tail, allocator, factories);
      });
}

// Automatic storage and 8 handlers, 4 of them built from a constructor
// argument. A build and destroy takes 405 ns. Pipeline_Build_8Handlers_Small,
// with Small storage and no arguments, takes 292 ns.
BENCHMARK(DynamicPipeline_Build_8Handlers_Args, iters) {
  folly::BenchmarkSuspender susp;
  runBuilds(
      susp,
      iters,
      [](auto& evb, auto& head, auto& tail, auto& allocator, std::size_t i) {
        return detail::build_shapes::buildDynamicWithArguments(
            evb, head, tail, allocator, i);
      });
}

// The default Large storage, 10 states and 7 handlers built from a
// constructor argument, 3 of which subscribe to an event key. A build and
// destroy takes 626 ns. Pipeline_Build_8Handlers_Large, with 8 handlers and no
// states, takes 382 ns.
BENCHMARK(DynamicPipeline_Build_7Handlers_HeapStates, iters) {
  folly::BenchmarkSuspender susp;
  runBuilds(
      susp,
      iters,
      [](auto& evb, auto& head, auto& tail, auto& allocator, std::size_t i) {
        return detail::build_shapes::buildDynamicWithHeapStates(
            evb, head, tail, allocator, i);
      });
}

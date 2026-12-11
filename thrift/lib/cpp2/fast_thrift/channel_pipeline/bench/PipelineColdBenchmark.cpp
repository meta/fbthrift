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
 * Fires through erased pipelines whose memory is not in the cache
 *
 * A pool holds K connections, each with its own endpoints and an erased
 * pipeline of 8 handlers. Step i fires into connection (i * 2654435761) mod K,
 * so consecutive steps touch connections far apart in memory. The process
 * builds each pool once, before the first measured step.
 *
 * The times come from mode/opt on a 192-CPU devserver, the median of 5 runs.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>

#include <folly/Benchmark.h>
#include <folly/Indestructible.h>
#include <folly/Utility.h>
#include <folly/io/async/EventBase.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

using ErasedPipelinePtr = decltype(makeStaticPipelineErased8(
    std::declval<folly::EventBase&>(),
    std::declval<BenchTransportHandler&>(),
    std::declval<BenchAppHandler&>(),
    std::declval<BenchAllocator&>()));

struct ColdConnection : folly::NonCopyableNonMovable {
  explicit ColdConnection(folly::EventBase& evb)
      : pipeline(makeStaticPipelineErased8(evb, transport, app, allocator)) {}

  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  ErasedPipelinePtr pipeline;
};

template <std::size_t K>
struct ColdPool {
  static_assert((K & (K - 1)) == 0, "a step finds its connection with a mask");

  ColdPool() {
    connections.reserve(K);
    order.reserve(K);
    for (std::size_t i = 0; i < K; ++i) {
      connections.push_back(std::make_unique<ColdConnection>(evb));
      order.push_back(static_cast<std::uint32_t>((i * 2654435761) % K));
    }
  }

  folly::EventBase evb;
  std::vector<std::unique_ptr<ColdConnection>> connections;
  std::vector<std::uint32_t> order;

  // The harness calls a row many times with few iterations each, so each call
  // continues the visit order where the last call stopped.
  std::size_t nextStep{0};
};

template <std::size_t K>
ColdPool<K>& coldPool() {
  static folly::Indestructible<ColdPool<K>> pool;
  return *pool;
}

template <std::size_t K, typename Fire>
void runColdFires(std::size_t iters, Fire fire) {
  folly::BenchmarkSuspender susp;
  ColdPool<K>& pool = coldPool<K>();

  susp.dismiss();
  std::size_t step = pool.nextStep;
  for (std::size_t i = 0; i < iters; ++i, ++step) {
    ColdConnection& connection = *pool.connections[pool.order[step & (K - 1)]];
    folly::compiler_must_not_elide(fire(
        *connection.pipeline, TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  pool.nextStep = step;
}

constexpr auto kFireRead = [](auto& pipeline, TypeErasedBox&& msg) {
  return pipeline.fireRead(std::move(msg));
};

constexpr auto kFireWrite = [](auto& pipeline, TypeErasedBox&& msg) {
  return pipeline.fireWrite(std::move(msg));
};

} // namespace

// A read takes 105 ns at K = 4,096 and 559 ns at K = 65,536, and a write 69
// and 582 ns. The hot StaticPipelineErased_Fire(Read|Write)_8Handlers rows
// take 22.4 and 20.3 ns, with 7 fewer instructions per step, because they do
// not look up the next connection.
//
// A connection holds about 600 B, so the K = 65,536 pool holds about 40 MB.
// That is more than the 32 MiB L3 of the measuring host, while the K = 4,096
// pool fits in it.
BENCHMARK(StaticPipelineErasedCold_FireRead_8Handlers_K4096, iters) {
  runColdFires<4096>(iters, kFireRead);
}

BENCHMARK(StaticPipelineErasedCold_FireRead_8Handlers_K65536, iters) {
  runColdFires<65536>(iters, kFireRead);
}

BENCHMARK(StaticPipelineErasedCold_FireWrite_8Handlers_K4096, iters) {
  runColdFires<4096>(iters, kFireWrite);
}

BENCHMARK(StaticPipelineErasedCold_FireWrite_8Handlers_K65536, iters) {
  runColdFires<65536>(iters, kFireWrite);
}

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

#include <cstddef>
#include <utility>

#include <glog/logging.h>
#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticContextHandle.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>

namespace apache::thrift::fast_thrift::channel_pipeline {
namespace {

using detail::benchmark::BenchAllocator;
using detail::benchmark::BenchAppHandler;
using detail::benchmark::BenchTransportHandler;

struct WriteSink : BenchTransportHandler {
  Result onWrite(auto&, TypeErasedBox&& message) noexcept {
    sum += message.get<std::size_t>();
    ++write_count;
    return Result::Success;
  }

  std::size_t sum{0};
};

template <bool UseHandle>
struct ReplyEndpoint : BenchAppHandler {
  Result onRead(auto& ctx, TypeErasedBox&& message) noexcept {
    if constexpr (UseHandle) {
      return StaticContextHandle(ctx).fireWrite(std::move(message));
    } else {
      return ctx.fireWrite(std::move(message));
    }
  }
};

template <bool UseHandle>
void runSameEventBase(std::size_t iters) {
  folly::BenchmarkSuspender suspender;
  folly::EventBase evb;
  WriteSink transport;
  ReplyEndpoint<UseHandle> application;
  BenchAllocator allocator;
  auto pipeline = StaticPipelineBuilder<
                      WriteSink,
                      ReplyEndpoint<UseHandle>,
                      BenchAllocator>(EvbExecutionDomain{evb})
                      .setHead(&transport)
                      .setTail(&application)
                      .setAllocator(&allocator)
                      .build();
  EvbExecutionDomain{evb}.post([&] {
    pipeline->activate();
    suspender.dismiss();
    for (std::size_t i = 0; i < iters; ++i) {
      auto result = pipeline->fireRead(TypeErasedBox{i});
      folly::doNotOptimizeAway(result);
    }
    suspender.rehire();
    pipeline.reset();
  });
  evb.loopOnce(EVLOOP_NONBLOCK);
  folly::doNotOptimizeAway(transport.sum);
  CHECK_EQ(transport.write_count, iters);
}

} // namespace

BENCHMARK(DirectReplyOnEventBase, iters) {
  runSameEventBase<false>(iters);
}

BENCHMARK_RELATIVE(StaticContextHandleReplyOnEventBase, iters) {
  runSameEventBase<true>(iters);
}

} // namespace apache::thrift::fast_thrift::channel_pipeline

int main(int argc, char** argv) {
  const folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}

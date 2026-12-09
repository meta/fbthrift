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
 * Event fan-out over erased static handlers
 *
 * Each row fires one event per iteration through 8 erased handlers. A handler
 * subscribes either to that event or to nothing. The handlers sit in one plain
 * run, or each in its own one-handler segment.
 *
 * On a 96-CPU devserver in mode/opt, the fan-out skips handlers without
 * subscriptions. Then 8NonSubscribers takes 4.5 ns per event, 8Subscribers
 * 14.9 ns and 5Subscribers3NonSubscribers 11.4 ns.
 *
 * With a call to an empty function for each handler without subscriptions,
 * 8NonSubscribers took 15.4 ns, 8Subscribers 16.0 ns and
 * 5Subscribers3NonSubscribers 16.7 ns. The 8Subscribers difference is within
 * run-to-run noise.
 *
 * The null test before each call adds about 5 instructions per subscriber.
 * The mixed row runs 12 more instructions per event but 15 fewer cycles,
 * because it makes 3 fewer indirect calls.
 *
 * One-handler segments add about 100 instructions per handler and event, so
 * the segment rows take 103 and 106 ns.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticSegment.h>

#include <folly/Benchmark.h>
#include <folly/io/async/EventBase.h>

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <vector>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

// The pipeline owns an erased handler, so the handler adds each value to a
// counter that the benchmark owns.
struct SubscribingDuplexHandler : PassthroughDuplexHandler {
  using SubscribedEvents = Events<TypeBenchEvent>;

  explicit SubscribingDuplexHandler(std::uint64_t* counter) noexcept
      : sum(counter) {}

  template <typename E, typename Context>
    requires std::same_as<E, TypeBenchEvent>
  void on(Context&, const std::uint64_t& value) noexcept {
    *sum += value;
  }

  std::uint64_t* sum;
};

enum class Layout { Plain, OneHandlerSegments };

using Subscriptions = std::array<bool, 8>;

constexpr Subscriptions kNoSubscribers{};
constexpr Subscriptions kAllSubscribers{
    true, true, true, true, true, true, true, true};
constexpr Subscriptions kMixedSubscribers{
    true, true, true, false, false, true, false, true};

// Handler i subscribes to the event if `subscribes[i]` is true, and to nothing
// otherwise.
std::vector<detail::ErasedStaticHandler> makeHandlers(
    const Subscriptions& subscribes, std::uint64_t* sum) {
  constexpr std::array<HandlerId, 8> ids{
      static_bench1_tag.id,
      static_bench2_tag.id,
      static_bench3_tag.id,
      static_bench4_tag.id,
      static_bench5_tag.id,
      static_bench6_tag.id,
      static_bench7_tag.id,
      static_bench8_tag.id};
  std::vector<detail::ErasedStaticHandler> handlers;
  handlers.reserve(ids.size());
  for (std::size_t i = 0; i < ids.size(); ++i) {
    handlers.push_back(
        subscribes[i]
            ? detail::makeErasedStaticHandler<SubscribingDuplexHandler>(
                  ids[i], sum)
            : detail::makeErasedStaticHandler<PassthroughDuplexHandler>(
                  ids[i]));
  }
  return handlers;
}

template <Layout L>
void fireEvents(std::size_t iters, const Subscriptions& subscribes) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  std::uint64_t sum = 0;
  std::vector<detail::ErasedStaticHandler> handlers =
      makeHandlers(subscribes, &sum);

  auto builder = StaticPipelineBuilder<
      BenchTransportHandler,
      BenchAppHandler,
      BenchAllocator>(EvbExecutionDomain{evb});
  builder.setHead(&transport).setTail(&app).setAllocator(&allocator);
  auto pipeline = [&] {
    if constexpr (L == Layout::Plain) {
      return std::move(builder).addStaticHandlers(std::move(handlers)).build();
    } else {
      std::vector<detail::ErasedStaticSegment> segments;
      segments.reserve(handlers.size());
      for (auto& handler : handlers) {
        segments.push_back(makeErasedStaticHandlerSegment(std::move(handler)));
      }
      return std::move(builder).addStaticSegments(std::move(segments)).build();
    }
  }();
  const auto publisher =
      pipeline->template bindEvents<Events<TypeBenchEvent>>();

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    publisher.template fire<TypeBenchEvent>(static_cast<std::uint64_t>(i));
  }
  folly::doNotOptimizeAway(sum);
}

} // namespace

BENCHMARK(StaticPipelineErased_FireEvent_8NonSubscribers, iters) {
  fireEvents<Layout::Plain>(iters, kNoSubscribers);
}

BENCHMARK(StaticPipelineErased_FireEvent_8Subscribers, iters) {
  fireEvents<Layout::Plain>(iters, kAllSubscribers);
}

BENCHMARK(StaticPipelineErased_FireEvent_8NonSubscribersInSegments, iters) {
  fireEvents<Layout::OneHandlerSegments>(iters, kNoSubscribers);
}

BENCHMARK(StaticPipelineErased_FireEvent_8SubscribersInSegments, iters) {
  fireEvents<Layout::OneHandlerSegments>(iters, kAllSubscribers);
}

BENCHMARK(StaticPipelineErased_FireEvent_5Subscribers3NonSubscribers, iters) {
  fireEvents<Layout::Plain>(iters, kMixedSubscribers);
}

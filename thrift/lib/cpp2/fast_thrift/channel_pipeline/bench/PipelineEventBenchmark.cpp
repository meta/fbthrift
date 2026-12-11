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
 * Event delivery in pipelines shaped like UCache's and dc_streams' pipelines
 *
 * In both shapes one subscriber takes the fired event. Other handlers
 * subscribe to other events or to nothing. The times come from mode/opt on a
 * 192-CPU devserver, the median of 5 runs.
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/bench/PipelineBenchmarkHandlers.h>

#include <folly/Benchmark.h>
#include <folly/io/async/EventBase.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace detail::benchmark;

namespace {

// The fields of a Thrift server write completion event.
struct WriteCompletion {
  std::uint32_t streamId{0};
  std::uint8_t status{0};
  bool quiesced{false};
};

struct FiredBenchEvent : EventTag<WriteCompletion> {};

template <int N>
struct OtherBenchEvent : EventTag<WriteCompletion> {};

template <typename E>
struct EventSubscriber : PassthroughDuplexHandler {
  using SubscribedEvents = Events<E>;

  template <typename Ev, typename Context>
    requires std::same_as<Ev, E>
  void on(Context&, const WriteCompletion& completion) noexcept {
    streamIds += completion.streamId;
  }

  std::uint64_t streamIds{0};
};

struct EventPublisher : PassthroughDuplexHandler {
  using PublishedEvents = Events<FiredBenchEvent>;

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    PublishedEvents::fire<FiredBenchEvent>(
        ctx,
        WriteCompletion{
            .streamId = static_cast<std::uint32_t>(msg.get<std::uint64_t>())});
    return ctx.fireRead(std::move(msg));
  }
};

struct SubscribingTransportHandler : BenchTransportHandler {
  using SubscribedEvents = Events<FiredBenchEvent>;

  template <typename Ev>
    requires std::same_as<Ev, FiredBenchEvent>
  void on(const WriteCompletion& completion) noexcept {
    streamIds += completion.streamId;
  }

  std::uint64_t streamIds{0};
};

} // namespace

// Fires through a publisher bound with PipelineRef, as a transport adapter
// does. Of 8 erased handlers, 1 subscribes to the event, 4 to other events
// and 3 to nothing.
//
// An event takes 13.6 ns and 162 instructions, 58 more than
// StaticPipelineErased_FireEvent_8NonSubscribers. That row calls no handler
// and fires through the pipeline's own publisher. Here 5 handlers get the
// call, and each event also goes through the PipelineRef function pointer.
BENCHMARK(StaticPipelineErased_Event_8Handlers_UCacheShape, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  BenchTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = makeStaticPipelineErasedRun<
      EventSubscriber<FiredBenchEvent>,
      EventSubscriber<OtherBenchEvent<1>>,
      EventSubscriber<OtherBenchEvent<2>>,
      PassthroughDuplexHandler,
      PassthroughDuplexHandler,
      EventSubscriber<OtherBenchEvent<3>>,
      PassthroughDuplexHandler,
      EventSubscriber<OtherBenchEvent<4>>>(evb, transport, app, allocator);
  const PipelineEventPublisherRef<Events<FiredBenchEvent>> publisher =
      PipelineRef(*pipeline).bindEvents<Events<FiredBenchEvent>>();

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    publisher.fire<FiredBenchEvent>(
        WriteCompletion{.streamId = static_cast<std::uint32_t>(i)});
  }
}

// Reads through 9 dynamic handlers. On each read the last handler publishes
// one event through its context, and only the head endpoint subscribes to it.
// Handlers 1, 7 and 8 subscribe to other events.
//
// A read takes 17.7 ns and 207 instructions, 101 more than
// DynamicPipeline_FireRead_8Handlers, for one more hop, the publish and the
// delivery.
BENCHMARK(DynamicPipeline_Event_9Handlers_DcStreamsShape, iters) {
  folly::BenchmarkSuspender susp;
  folly::EventBase evb;
  SubscribingTransportHandler transport;
  BenchAppHandler app;
  BenchAllocator allocator;
  auto pipeline = PipelineBuilder<
                      SubscribingTransportHandler,
                      BenchAppHandler,
                      BenchAllocator>()
                      .setExecutionDomain(EvbExecutionDomain{evb})
                      .setHead(&transport)
                      .setTail(&app)
                      .setAllocator(&allocator)
                      .addNextDuplex<EventSubscriber<OtherBenchEvent<1>>>(1)
                      .addNextDuplex<PassthroughDuplexHandler>(2)
                      .addNextDuplex<PassthroughDuplexHandler>(3)
                      .addNextDuplex<PassthroughDuplexHandler>(4)
                      .addNextDuplex<PassthroughDuplexHandler>(5)
                      .addNextDuplex<PassthroughDuplexHandler>(6)
                      .addNextDuplex<EventSubscriber<OtherBenchEvent<2>>>(7)
                      .addNextDuplex<EventSubscriber<OtherBenchEvent<3>>>(8)
                      .addNextDuplex<EventPublisher>(9)
                      .build();

  susp.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    folly::compiler_must_not_elide(
        pipeline->fireRead(TypeErasedBox{static_cast<std::uint64_t>(i)}));
  }
  folly::doNotOptimizeAway(transport.streamIds);
}

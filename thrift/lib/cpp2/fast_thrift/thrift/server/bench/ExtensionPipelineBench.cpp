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

// Fires one message per iteration through a static pipeline with 8 erased
// handlers between a typed head and tail. Each extension runs in a
// ThriftExtensionPipelineHandler adapter.
//
// The rows differ in what the handlers hook:
//   - 8Extensions: each extension observes every request and every response;
//   - 8RequestOnlyExtensions: each extension observes requests only, so no
//     adapter handles the response write;
//   - 1Bridge7Extensions: an erased handler that forwards each message with
//     its own call comes first, then 7 extensions of the first kind.
//
// Results (opt-clang-lto, one pinned core, median of 10 adaptive runs):
//   FireRead_8Extensions               27.1 ns (26.4 to 28.0)
//   FireWrite_8Extensions              27.5 ns (27.1 to 28.2)
//   FireWrite_8RequestOnlyExtensions   12.2 ns (11.9 to 12.8)
//   FireRead_1Bridge7Extensions        29.7 ns (28.8 to 32.1)
//   FireWrite_1Bridge7Extensions       31.1 ns (30.9 to 32.6)
//
// The 8-extension rows run the adapters' steps from one loop.
//
// A request-only write meets no handler that handles writes, so it goes
// straight to the head. Most of that row is the two moves of the message box
// that every row pays: the loop moves it out of the endpoint, and the endpoint
// moves it back in.
//
// The bridge has no step, so the bridge rows skip the step loop and walk the
// handlers one by one.
//
// A write runs the 7 extension steps and then the bridge's onWrite, which
// passes the message to the head. A read stops at the bridge's onRead, and the
// bridge's fireRead walks the 7 extension steps to the tail.
//
// Each row enters through the pipeline's guarded fireRead or fireWrite and
// leaves the run straight into an endpoint. A server pipeline enters through
// fused links, which take no guard, and has typed handlers on both sides of
// the run.

#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include <folly/Benchmark.h>
#include <folly/CPortability.h>
#include <folly/ExceptionWrapper.h>
#include <folly/init/Init.h>
#include <folly/io/async/EventBase.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/BufferAllocator.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ExtensionStateStore.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/extension/ThriftExtensionPipelineHandler.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/framework/ThriftPipelineHandler.h>

namespace apache::thrift::fast_thrift::thrift::server::
    extension_pipeline_benchmark {

namespace cp = apache::thrift::fast_thrift::channel_pipeline;

namespace {

// Observes every request and every response. Each N is its own type, so that
// each adapter has its own step functions, as different extensions do.
template <int N>
class ObserveExtension {
 public:
  explicit ObserveExtension(uint64_t* seen) : seen_(seen) {}

  RequestVerdict onRequest(const ThriftRequestView& request) noexcept {
    *seen_ += request.streamId() + N;
    return RequestVerdict::proceed();
  }

  void onResponse(const ThriftResponseView& response) noexcept {
    *seen_ += response.isInitialResponse() + N;
  }

 private:
  // Points to Fixture::seen, which outlives the pipeline that owns this
  // extension.
  uint64_t* seen_;
};

// Observes requests only, so that its adapter passes every response through.
// Each N is its own type, so that each adapter has its own step functions.
template <int N>
class RequestOnlyExtension {
 public:
  explicit RequestOnlyExtension(uint64_t* seen) : seen_(seen) {}

  RequestVerdict onRequest(const ThriftRequestView& request) noexcept {
    *seen_ += request.streamId() + N;
    return RequestVerdict::proceed();
  }

 private:
  // Points to Fixture::seen, which outlives the pipeline that owns this
  // extension.
  uint64_t* seen_;
};

// Forwards each message with a call of its own, in each direction.
struct ForwardingBridge {
  template <typename Context>
  cp::Result onRead(Context& ctx, cp::TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  cp::Result onWrite(Context& ctx, cp::TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
};

// The bridge rows take the per-handler loop only while the bridge handles both
// directions.
static_assert(
    cp::DuplexHandler<ForwardingBridge, StaticThriftPipelineHandlerContext>);

// Keeps each written message, so that the next iteration fires it again and
// the loop allocates nothing. onWrite is FOLLY_NOINLINE, so that each fire
// ends in a real call that the compiler cannot fold into the timed loop.
struct BenchTransport {
  cp::TypeErasedBox received;

  template <typename Context>
  FOLLY_NOINLINE cp::Result onWrite(
      Context&, cp::TypeErasedBox&& msg) noexcept {
    received = std::move(msg);
    return cp::Result::Success;
  }

  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

// Keeps each read message, so that the next iteration fires it again. onRead is
// FOLLY_NOINLINE, so that each fire ends in a real call that the compiler
// cannot fold into the timed loop.
struct BenchApp {
  cp::TypeErasedBox received;

  template <typename Context>
  FOLLY_NOINLINE cp::Result onRead(Context&, cp::TypeErasedBox&& msg) noexcept {
    received = std::move(msg);
    return cp::Result::Success;
  }

  void onException(folly::exception_wrapper&&) noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
  void onWriteReady() noexcept {}
};

struct Fixture {
  Fixture() : connection(new ThriftConnContext()) {
    ThriftServerRequestMessage request;
    request.requestContext = makeContext();
    request.payload = ThriftServerRequestResponsePayload{};
    request.streamId = 1;
    app.received = cp::erase_and_box(std::move(request));

    ThriftServerResponseMessage response;
    response.requestContext = makeContext();
    response.payload = ThriftInitialResponsePayload{.streamId = 1};
    transport.received = cp::erase_and_box(std::move(response));
  }

  ThriftRequestContextPtr makeContext() {
    ThriftRequestContextPtr context = makeThriftRequestContext(eventBase);
    context->setConnectionContext(connection);
    return context;
  }

  template <template <int> class Extension, int... N>
  std::vector<cp::detail::ErasedStaticHandler> addExtensions(
      std::vector<cp::detail::ErasedStaticHandler> handlers,
      std::integer_sequence<int, N...>) {
    handlers.reserve(handlers.size() + sizeof...(N));
    (handlers.push_back(
         makeThriftExtensionHandlerFactory<Extension<N>>(N + 1, &seen)
             .makeStatic(store)),
     ...);
    return handlers;
  }

  folly::EventBase eventBase;
  ExtensionStateStore store;
  ThriftConnContextPtr connection;
  BenchTransport transport;
  BenchApp app;
  cp::SimpleBufferAllocator allocator;
  uint64_t seen{0};
};

enum class Direction { Read, Write };

// Returns what ObserveExtension<0> to ObserveExtension<count - 1> add to the
// counter for one fixture message. Each ObserveExtension<N> adds 1 + N,
// because the fixture request has stream id 1 and the fixture response is an
// initial response.
constexpr uint64_t getObservedPerMessage(uint64_t count) {
  return count + count * (count - 1) / 2;
}

// Times one request read or one response write per iteration through the 8
// erased handlers that makeHandlers returns. After the timed loop, it checks
// that every fire reached the endpoint and added seenPerMessage to the counter.
// Building, checking and destroying the pipeline are not timed.
template <Direction D, typename MakeHandlers>
void runExtensionPipeline(
    std::size_t iters, MakeHandlers makeHandlers, uint64_t seenPerMessage) {
  folly::BenchmarkSuspender suspender;
  Fixture fixture;

  auto builder = cp::StaticPipelineBuilder<BenchTransport, BenchApp>(
      cp::EvbExecutionDomain{fixture.eventBase});
  builder.setHead(&fixture.transport)
      .setTail(&fixture.app)
      .setAllocator(&fixture.allocator);
  auto pipeline =
      std::move(builder).addStaticHandlers(makeHandlers(fixture)).build();

  suspender.dismiss();
  for (std::size_t i = 0; i < iters; ++i) {
    if constexpr (D == Direction::Write) {
      cp::TypeErasedBox msg = std::move(fixture.transport.received);
      folly::doNotOptimizeAway(pipeline->fireWrite(std::move(msg)));
    } else {
      cp::TypeErasedBox msg = std::move(fixture.app.received);
      folly::doNotOptimizeAway(pipeline->fireRead(std::move(msg)));
    }
  }
  suspender.rehire();

  const cp::TypeErasedBox& delivered =
      D == Direction::Write ? fixture.transport.received : fixture.app.received;
  // Each adapter step returns Continue for this message and nothing closes the
  // pipeline, so every fire ends at the endpoint, which keeps the message.
  CHECK(!delivered.empty());
  // For the same reason, every fire runs each extension's callback once.
  CHECK_EQ(fixture.seen, iters * seenPerMessage);
}

std::vector<cp::detail::ErasedStaticHandler> makeObserveExtensions(
    Fixture& fixture) {
  return fixture.addExtensions<ObserveExtension>(
      {}, std::make_integer_sequence<int, 8>{});
}

std::vector<cp::detail::ErasedStaticHandler> makeRequestOnlyExtensions(
    Fixture& fixture) {
  return fixture.addExtensions<RequestOnlyExtension>(
      {}, std::make_integer_sequence<int, 8>{});
}

// The bridge takes handler ID 8, after the IDs 1 to 7 of the extensions.
std::vector<cp::detail::ErasedStaticHandler> makeBridgeAndExtensions(
    Fixture& fixture) {
  std::vector<cp::detail::ErasedStaticHandler> handlers;
  // The thrift handler factory takes only allowlisted handlers, so the bridge
  // comes from the erased-handler factory of the pipeline.
  // NOLINTNEXTLINE(facebook-hte-DetailCall)
  handlers.push_back(cp::detail::makeErasedStaticHandler<ForwardingBridge>(8));
  return fixture.addExtensions<ObserveExtension>(
      std::move(handlers), std::make_integer_sequence<int, 7>{});
}

BENCHMARK(ExtensionPipeline_FireRead_8Extensions, iters) {
  runExtensionPipeline<Direction::Read>(
      iters, makeObserveExtensions, getObservedPerMessage(8));
}

BENCHMARK(ExtensionPipeline_FireWrite_8Extensions, iters) {
  runExtensionPipeline<Direction::Write>(
      iters, makeObserveExtensions, getObservedPerMessage(8));
}

// A request-only extension has no response callback, so a write adds nothing.
BENCHMARK(ExtensionPipeline_FireWrite_8RequestOnlyExtensions, iters) {
  runExtensionPipeline<Direction::Write>(iters, makeRequestOnlyExtensions, 0);
}

BENCHMARK(ExtensionPipeline_FireRead_1Bridge7Extensions, iters) {
  runExtensionPipeline<Direction::Read>(
      iters, makeBridgeAndExtensions, getObservedPerMessage(7));
}

BENCHMARK(ExtensionPipeline_FireWrite_1Bridge7Extensions, iters) {
  runExtensionPipeline<Direction::Write>(
      iters, makeBridgeAndExtensions, getObservedPerMessage(7));
}

} // namespace

} // namespace
  // apache::thrift::fast_thrift::thrift::server::extension_pipeline_benchmark

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}

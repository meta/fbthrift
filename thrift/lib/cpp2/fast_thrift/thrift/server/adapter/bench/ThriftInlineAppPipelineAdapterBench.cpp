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

#include <concepts>
#include <utility>

#include <folly/Benchmark.h>
#include <folly/ExceptionWrapper.h>
#include <folly/init/Init.h>
#include <folly/io/async/EventBase.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/BufferAllocator.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineSpec.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftInlineAppPipelineAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ApplicationPipelineRequest.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>

namespace apache::thrift::fast_thrift::thrift {
namespace {

namespace cp = channel_pipeline;
HANDLER_TAG(application);

struct Application {
  void handlerAdded(auto&) noexcept {}
  void handlerRemoved(auto&) noexcept {}
  void onPipelineActive(auto&) noexcept {}
  void onReadReady(auto&) noexcept {}
  void onException(auto&, folly::exception_wrapper&&) noexcept {}

  template <typename Context>
  cp::Result onRead(Context&, cp::TypeErasedBox&& box) noexcept {
    auto incoming = box.take<ApplicationPipelineRequestMessage>();
    folly::doNotOptimizeAway(incoming.request.streamId);
    return cp::Result::Success;
  }
};

cp::PipelineOwner buildApplication(folly::EventBase& eventBase) {
  return cp::PipelineSpec()
      .add<Application>(application_tag)
      .build(cp::EvbExecutionDomain{eventBase});
}

template <bool ViaAdapter>
void runRequests(
    folly::BenchmarkSuspender& suspender,
    folly::EventBase& eventBase,
    cp::PipelineRef pipeline,
    unsigned int iters) {
  eventBase.runInLoop([&] {
    suspender.dismiss();
    for (unsigned int i = 0; i < iters; ++i) {
      ThriftServerRequestMessage request;
      request.payload = ThriftServerRequestResponsePayload{};
      request.streamId = i + 1;
      auto result = [&] {
        if constexpr (ViaAdapter) {
          return pipeline.fireRead(cp::erase_and_box(std::move(request)));
        } else {
          return pipeline.fireRead(
              cp::erase_and_box(
                  ApplicationPipelineRequestMessage{std::move(request), {}}));
        }
      }();
      folly::doNotOptimizeAway(result);
    }
    suspender.rehire();
  });
  eventBase.loopOnce();
}

BENCHMARK(ApplicationPipeline_OnRead, iters) {
  folly::BenchmarkSuspender suspender;
  folly::EventBase eventBase;
  auto application = buildApplication(eventBase);
  application->activate();
  runRequests<false>(suspender, eventBase, application.ref(), iters);
}

BENCHMARK_RELATIVE(InlineAppPipelineAdapter_OnRead, iters) {
  folly::BenchmarkSuspender suspender;
  folly::EventBase eventBase;
  cp::SimpleBufferAllocator allocator;
  ThriftInlineAppPipelineAdapter adapter(buildApplication(eventBase));
  cp::PipelineOwner pipeline(
      cp::StaticPipelineBuilder<
          cp::NoPipelineEndpoint,
          ThriftInlineAppPipelineAdapter>(cp::EvbExecutionDomain{eventBase})
          .setTail(&adapter)
          .setAllocator(&allocator)
          .build());
  pipeline->activate();
  runRequests<true>(suspender, eventBase, pipeline.ref(), iters);
}

} // namespace
} // namespace apache::thrift::fast_thrift::thrift

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  folly::runBenchmarks();
}

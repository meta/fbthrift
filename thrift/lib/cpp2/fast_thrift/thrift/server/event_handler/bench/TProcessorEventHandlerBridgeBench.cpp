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

#include <thrift/lib/cpp2/fast_thrift/thrift/server/event_handler/TProcessorEventHandlerBridge.h>

#include <array>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <folly/Benchmark.h>
#include <folly/container/F14Map.h>
#include <folly/init/Init.h>
#include <folly/io/async/ScopedEventBaseThread.h>

#include <thrift/lib/cpp2/fast_thrift/common/allocator/EvbAllocator.h>

namespace apache::thrift::fast_thrift::thrift::server {
namespace {

constexpr std::array<std::string_view, 8> kMethods{
    "get", "set", "del", "leaseGet", "leaseSet", "gets", "cas", "touch"};

constexpr std::array<std::string_view, 8> kQualifiedMethods{
    "UcacheService.get",
    "UcacheService.set",
    "UcacheService.del",
    "UcacheService.leaseGet",
    "UcacheService.leaseSet",
    "UcacheService.gets",
    "UcacheService.cas",
    "UcacheService.touch"};

constexpr std::string_view kLongMethod{
    "taoMultiShardTransactionReserveRequest"};

folly::EventBase* benchmarkEventBase() {
  static folly::ScopedEventBaseThread eventBaseThread;
  return eventBaseThread.getEventBase();
}

class CountingProcessorEventHandler final
    : public apache::thrift::TProcessorEventHandler {
 public:
  FOLLY_NOINLINE void* getServiceContext(
      std::string_view,
      std::string_view,
      apache::thrift::TConnectionContext*) override {
    ++callbacks_;
    return this;
  }

  FOLLY_NOINLINE void preRead(void*, std::string_view) override {
    ++callbacks_;
  }

  FOLLY_NOINLINE void preWrite(void*, std::string_view) override {
    ++callbacks_;
  }

  FOLLY_NOINLINE void postWrite(void*, std::string_view, uint32_t) override {
    ++callbacks_;
  }

  FOLLY_NOINLINE void freeContext(void*, std::string_view) override {
    ++callbacks_;
  }

  std::size_t callbacks() const noexcept { return callbacks_; }

 private:
  std::size_t callbacks_{0};
};

void runEventHandlerChainLifecycle(std::size_t iters, std::size_t count) {
  folly::BenchmarkSuspender suspender;
  auto handler = std::make_shared<CountingProcessorEventHandler>();
  EventHandlerChain::HandlerList handlers(count, handler);
  apache::thrift::Cpp2RequestContext requestContext{nullptr};
  suspender.dismiss();

  for (std::size_t i = 0; i < iters; ++i) {
    EventHandlerChain chain(handlers);
    chain.bind(requestContext, "UcacheService", "UcacheService.get");
    chain.preRead();
    chain.preWrite();
    chain.postWrite(0);
    chain.unbind();
  }
  folly::doNotOptimizeAway(handler->callbacks());
}

BENCHMARK(EventHandlerChainLifecycle_OneHandler, iters) {
  runEventHandlerChainLifecycle(iters, 1);
}

BENCHMARK(EventHandlerChainLifecycle_EightHandlers, iters) {
  runEventHandlerChainLifecycle(iters, 8);
}

BENCHMARK(ThriftRequestContext_EvbBump, iters) {
  auto* eventBase = benchmarkEventBase();
  folly::BenchmarkSuspender suspender;
  eventBase->runInEventBaseThreadAndWait([&] {
    (void)apache::thrift::fast_thrift::mem::EvbAllocator::getOrCreate(
        *eventBase);
  });
  suspender.dismiss();

  eventBase->runInEventBaseThreadAndWait([&] {
    for (std::size_t i = 0; i < iters; ++i) {
      auto context = makeThriftRequestContext(*eventBase);
      folly::doNotOptimizeAway(context.get());
    }
  });
}

BENCHMARK_RELATIVE(ThriftRequestContext_Heap, iters) {
  auto* eventBase = benchmarkEventBase();
  eventBase->runInEventBaseThreadAndWait([&] {
    for (std::size_t i = 0; i < iters; ++i) {
      auto context = std::make_unique<ThriftRequestContext>();
      folly::doNotOptimizeAway(context.get());
    }
  });
}

struct BenchmarkExtension {
  EXTENSION_ID(benchmark);
  using RequestState = std::uint64_t;
};

const ExtensionLayout& borrowedBenchmarkLayout() {
  static const ExtensionLayout layout = [] {
    ExtensionLayoutBuilder builder;
    builder.add(BenchmarkExtension::kId);
    return std::move(builder).build();
  }();
  return layout;
}

const ExtensionLayout& ownedBenchmarkLayout() {
  static const ExtensionLayout layout = [] {
    ExtensionLayoutBuilder builder;
    builder.add(BenchmarkExtension::kId, [](void* state) noexcept {
      delete static_cast<BenchmarkExtension::RequestState*>(state);
    });
    return std::move(builder).build();
  }();
  return layout;
}

const ExtensionLayout& ownedBridgeBenchmarkLayout() {
  static const ExtensionLayout layout = [] {
    ExtensionLayoutBuilder builder;
    builder.add(Cpp2BridgeExtension::kId, [](void* state) noexcept {
      Cpp2BridgeExtension::destroyRequestState(
          static_cast<Cpp2BridgeExtension::RequestState*>(state));
    });
    return std::move(builder).build();
  }();
  return layout;
}

// Built as the request-context handler builds them: one allocation for the
// context and its slot storage, bound to a folly context of its own.
ThriftRequestContextPtr makeRequestContext(const ExtensionLayout& layout) {
  folly::LocalRequestContextScopeGuard scope;
  return makeThriftRequestContext(
      *benchmarkEventBase(), folly::RequestContext::saveContextLocal(), layout);
}

BENCHMARK(RequestStateOwnership_StreamMap, iters) {
  folly::F14FastMap<
      std::uint32_t,
      std::unique_ptr<BenchmarkExtension::RequestState>>
      states;
  for (std::size_t i = 0; i < iters; ++i) {
    auto context = makeRequestContext(borrowedBenchmarkLayout());
    auto state = std::make_unique<BenchmarkExtension::RequestState>(i);
    context->setState<BenchmarkExtension>(state.get());
    states.emplace(0, std::move(state));
    folly::doNotOptimizeAway(context->tryState<BenchmarkExtension>());
    states.erase(0);
  }
}

BENCHMARK_RELATIVE(RequestStateOwnership_ExtensionSlot, iters) {
  for (std::size_t i = 0; i < iters; ++i) {
    auto context = makeRequestContext(ownedBenchmarkLayout());
    context->adoptState<BenchmarkExtension>(
        new BenchmarkExtension::RequestState(i));
    folly::doNotOptimizeAway(context->tryState<BenchmarkExtension>());
  }
}

struct InPlaceBenchmarkExtension {
  EXTENSION_ID(benchmark_in_place);
  using RequestState = std::uint64_t;
  static constexpr bool kRequestStateInPlace = true;
};
static_assert(InPlaceRequestState<InPlaceBenchmarkExtension>);

const ExtensionLayout& inPlaceBenchmarkLayout() {
  static const ExtensionLayout layout = [] {
    ExtensionLayoutBuilder builder;
    builder.addInPlace<InPlaceBenchmarkExtension::RequestState>(
        InPlaceBenchmarkExtension::kId);
    return std::move(builder).build();
  }();
  return layout;
}

// The request-context handler's path: one context allocation with its slot
// storage, its folly context, and request state emplaced in it.
template <class Ext>
void runRequestStateLifecycle(
    std::size_t iters, const ExtensionLayout& layout) {
  auto* eventBase = benchmarkEventBase();
  eventBase->runInEventBaseThreadAndWait([&] {
    for (std::size_t i = 0; i < iters; ++i) {
      folly::LocalRequestContextScopeGuard scope;
      auto context = makeThriftRequestContext(
          *eventBase, folly::RequestContext::saveContextLocal(), layout);
      context->template emplaceState<Ext>(i);
      folly::doNotOptimizeAway(context->template tryState<Ext>());
    }
  });
}

BENCHMARK(RequestStateLifecycle_Owned, iters) {
  runRequestStateLifecycle<BenchmarkExtension>(iters, ownedBenchmarkLayout());
}

BENCHMARK_RELATIVE(RequestStateLifecycle_InPlace, iters) {
  runRequestStateLifecycle<InPlaceBenchmarkExtension>(
      iters, inPlaceBenchmarkLayout());
}

BENCHMARK(BridgeRequestState_ExtensionSlot, iters) {
  auto handlers = std::make_shared<TProcessorEventHandlers>();
  handlers->processor.push_back(
      std::make_shared<CountingProcessorEventHandler>());
  TProcessorEventHandlerBridgeRequestStateOwnerPtr owner(
      new TProcessorEventHandlerBridgeRequestStateOwner(std::move(handlers)));
  for (std::size_t i = 0; i < iters; ++i) {
    auto context = makeRequestContext(ownedBridgeBenchmarkLayout());
    auto state =
        std::make_unique<TProcessorEventHandlerBridgeRequestState>(owner);
    context->adoptState<Cpp2BridgeExtension>(&state.release()->published);
    folly::doNotOptimizeAway(context->tryState<Cpp2BridgeExtension>());
  }
}

template <bool releaseBeforeDestroy>
void runBridgeRequestStateCleanup(std::size_t iters) {
  auto handlers = std::make_shared<TProcessorEventHandlers>();
  handlers->processor.push_back(
      std::make_shared<CountingProcessorEventHandler>());
  TProcessorEventHandlerBridgeRequestStateOwnerPtr owner(
      new TProcessorEventHandlerBridgeRequestStateOwner(std::move(handlers)));
  folly::RequestContextScopeGuard callerGuard;

  for (std::size_t i = 0; i < iters; ++i) {
    auto requestContext = makeRequestContext(ownedBridgeBenchmarkLayout());
    auto state =
        std::make_unique<TProcessorEventHandlerBridgeRequestState>(owner);
    state->cpp2Request.emplace(nullptr, &state->header, "get");
    state->context.emplace(*state->cpp2Request, state->header, *requestContext);
    state->published.context = &state->context->get();
    requestContext->adoptState<Cpp2BridgeExtension>(
        &state.release()->published);
    auto* published = requestContext->tryState<Cpp2BridgeExtension>();
    auto* adopted = static_cast<TProcessorEventHandlerBridgeRequestState*>(
        published->owner);

    folly::RequestContextScopeGuard requestGuard(
        adopted->context->ambientContext());
    adopted->chain.bind(
        adopted->context->get(), "UcacheService", "UcacheService.get");
    if constexpr (releaseBeforeDestroy) {
      adopted->releaseWithAmbientContextInstalled();
    }
    requestContext->clearOwnedState<Cpp2BridgeExtension>();
  }
}

BENCHMARK(BridgeRequestStateCleanup_NestedSaver, iters) {
  runBridgeRequestStateCleanup<false>(iters);
}

BENCHMARK_RELATIVE(BridgeRequestStateCleanup_OuterGuard, iters) {
  runBridgeRequestStateCleanup<true>(iters);
}

BENCHMARK(Cpp2RequestContext_LongMethod, iters) {
  const std::string method(kLongMethod);
  for (std::size_t i = 0; i < iters; ++i) {
    apache::thrift::Cpp2RequestContext context{nullptr};
    apache::thrift::detail::Cpp2RequestContextUnsafeAPI(context)
        .setBorrowedMethodName(method);
    folly::doNotOptimizeAway(context.getMethodName().data());
  }
}

void runLookupBenchmark(std::size_t iters, std::size_t methodCount) {
  folly::BenchmarkSuspender suspender;
  ThriftServerMethodMetadataRegistry methods;
  for (std::size_t i = 0; i < kMethods.size(); ++i) {
    methods.add({
        .serviceName = "UcacheService",
        .definingServiceName = "UcacheService",
        .methodName = kMethods[i],
        .qualifiedMethodName = kQualifiedMethods[i],
    });
  }
  for (std::size_t i = 0; i < methodCount; ++i) {
    folly::doNotOptimizeAway(methods.find(kMethods[i]));
  }
  suspender.dismiss();

  for (std::size_t i = 0; i < iters; ++i) {
    folly::doNotOptimizeAway(methods.find(kMethods[i % methodCount]));
  }
}

BENCHMARK(Lookup_OneHotMethod, iters) {
  runLookupBenchmark(iters, 1);
}

BENCHMARK(Lookup_TwoAlternatingMethods, iters) {
  runLookupBenchmark(iters, 2);
}

BENCHMARK(Lookup_FourRoundRobinMethods, iters) {
  runLookupBenchmark(iters, 4);
}

BENCHMARK(Lookup_EightRoundRobinMethods, iters) {
  runLookupBenchmark(iters, 8);
}

} // namespace
} // namespace apache::thrift::fast_thrift::thrift::server

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}

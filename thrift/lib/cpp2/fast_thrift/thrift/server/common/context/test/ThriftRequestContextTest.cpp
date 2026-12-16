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

#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftRequestContext.h>

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <memory>
#include <utility>

#include <folly/CancellationToken.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/Request.h>

#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftConnContext.h>

namespace apache::thrift::fast_thrift::thrift {
namespace {

struct DestructionLog {
  std::array<folly::RequestContext*, 2> seen{};
  std::size_t count{0};
  std::shared_ptr<folly::RequestContext> replacement;
};

struct DestructionState {
  ~DestructionState() {
    log->seen[log->count++] = folly::RequestContext::try_get();
    folly::RequestContext::setContext(log->replacement);
  }

  DestructionLog* log;
};

struct FirstDestructionExtension {
  EXTENSION_ID(first_destruction_extension);
  using RequestState = DestructionState;
};

struct SecondDestructionExtension {
  EXTENSION_ID(second_destruction_extension);
  using RequestState = DestructionState;
};

const ExtensionLayout& destructionLayout() {
  static const ExtensionLayout layout = [] {
    ExtensionLayoutBuilder builder;
    const auto deleter = +[](void* state) noexcept {
      delete static_cast<DestructionState*>(state);
    };
    builder.add(FirstDestructionExtension::kId, deleter);
    builder.add(SecondDestructionExtension::kId, deleter);
    return std::move(builder).build();
  }();
  return layout;
}

struct InPlaceCounter {
  explicit InPlaceCounter(int* destructions) : destructions(destructions) {}
  ~InPlaceCounter() { ++*destructions; }

  int* destructions;
};

struct InPlaceTestExtension {
  EXTENSION_ID(request_context_in_place);
  using RequestState = InPlaceCounter;
  static constexpr bool kRequestStateInPlace = true;
};
static_assert(InPlaceRequestState<InPlaceTestExtension>);
static_assert(!InPlaceRequestState<FirstDestructionExtension>);

void installDestructionStates(
    ThriftRequestContext& context, DestructionLog& log) {
  context.installExtensions(destructionLayout());
  context.adoptState<FirstDestructionExtension>(new DestructionState{&log});
  context.adoptState<SecondDestructionExtension>(new DestructionState{&log});
}

} // namespace

TEST(ThriftRequestContextTest, DefaultConstructedHasNoConnContext) {
  ThriftRequestContext rc;
  EXPECT_EQ(rc.getConnectionContext(), nullptr);
  EXPECT_NE(rc.getFollyRequestContext().get(), nullptr);
  EXPECT_FALSE(rc.isCancellationEnabled());
  EXPECT_FALSE(rc.getCancellationToken().canBeCancelled());
  EXPECT_FALSE(rc.requestCancellation());
}

TEST(ThriftRequestContextTest, SetConnectionContextStoresIt) {
  ThriftConnContextPtr conn{new ThriftConnContext()};
  conn->setSecurityProtocol("TLS1.3");

  ThriftRequestContext rc;
  rc.setConnectionContext(conn);
  ASSERT_EQ(rc.getConnectionContext(), conn.get());
  EXPECT_EQ(rc.getConnectionContext()->getSecurityProtocol(), "TLS1.3");
}

TEST(ThriftRequestContextTest, MethodNameIsEmptyUntilSet) {
  ThriftRequestContext rc;
  EXPECT_TRUE(rc.getMethodName().empty());

  rc.setMethodName("Service.method");
  EXPECT_EQ(rc.getMethodName(), "Service.method");
}

TEST(ThriftRequestContextTest, KeepsConnContextAliveAfterLocalReset) {
  ThriftConnContextPtr conn{new ThriftConnContext()};
  auto* raw = conn.get();

  ThriftRequestContext rc;
  rc.setConnectionContext(std::move(conn));
  EXPECT_EQ(raw->use_count(), 1);
  EXPECT_EQ(rc.getConnectionContext(), raw);
}

TEST(ThriftRequestContextTest, CancellationCallbackMayDestroyContext) {
  auto callerContext = std::make_shared<folly::RequestContext>();
  folly::RequestContextScopeGuard callerGuard(callerContext);
  auto context = std::make_unique<ThriftRequestContext>();
  context->enableCancellation();
  auto* contextPtr = context.get();
  auto requestContext = context->getFollyRequestContext().capture();
  bool callbackRan = false;
  folly::CancellationCallback callback(
      context->getCancellationToken(),
      [&, capturedContext = std::move(requestContext)] {
        callbackRan = true;
        EXPECT_EQ(folly::RequestContext::try_get(), callerContext.get());
        folly::RequestContextScopeGuard guard(capturedContext);
        EXPECT_EQ(folly::RequestContext::try_get(), capturedContext.get());
        context.reset();
        EXPECT_EQ(folly::RequestContext::try_get(), capturedContext.get());
      });

  EXPECT_TRUE(contextPtr->requestCancellation());
  EXPECT_TRUE(callbackRan);
  EXPECT_EQ(context, nullptr);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext.get());
}

TEST(ThriftRequestContextTest, CancellationSourceOutlivesContext) {
  auto context = std::make_unique<ThriftRequestContext>();
  context->enableCancellation();
  auto source = context->getCancellationSource();
  auto token = context->getCancellationToken();
  context.reset();

  EXPECT_TRUE(token.canBeCancelled());
  EXPECT_FALSE(source.requestCancellation());
  EXPECT_TRUE(token.isCancellationRequested());
}

TEST(ThriftRequestContextTest, OwnedStateDestructionUsesRequestContext) {
  auto callerContext = std::make_shared<folly::RequestContext>();
  folly::RequestContextScopeGuard callerGuard(callerContext);
  auto context = std::make_unique<ThriftRequestContext>();
  auto requestContext = context->getFollyRequestContext().capture();
  DestructionLog log{.replacement = std::make_shared<folly::RequestContext>()};
  installDestructionStates(*context, log);

  context.reset();

  EXPECT_EQ(log.count, 2);
  EXPECT_EQ(log.seen[0], requestContext.get());
  EXPECT_EQ(log.seen[1], requestContext.get());
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext.get());
}

TEST(ThriftRequestContextTest, OwnedStateDestructionPreservesRequestAmbient) {
  auto context = std::make_unique<ThriftRequestContext>();
  auto* requestContext = context->getFollyRequestContext().get();
  DestructionLog log{.replacement = std::make_shared<folly::RequestContext>()};
  installDestructionStates(*context, log);
  folly::BorrowedRequestContextScopeGuard requestGuard(
      context->getFollyRequestContext());

  context.reset();

  EXPECT_EQ(log.count, 2);
  EXPECT_EQ(log.seen[0], requestContext);
  EXPECT_EQ(log.seen[1], requestContext);
  EXPECT_EQ(folly::RequestContext::try_get(), requestContext);
}

// The creator's binding stays current, and the adopted context outlives the
// scope that created it.
TEST(ThriftRequestContextTest, AdoptsTheContextItsCreatorBound) {
  auto* const callerContext = folly::RequestContext::try_get();
  folly::RequestContext* boundContext = nullptr;
  std::unique_ptr<ThriftRequestContext> context;
  {
    folly::LocalRequestContextScopeGuard scope;
    boundContext = folly::RequestContext::try_get();
    context = std::make_unique<ThriftRequestContext>(
        nullptr, folly::RequestContext::saveContextLocal());
    EXPECT_EQ(folly::RequestContext::try_get(), boundContext);
  }

  EXPECT_EQ(context->getFollyRequestContext().get(), boundContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
}

// The context and its slots share one allocation; state a slot owns is
// destroyed with the context, under the request's folly context.
TEST(ThriftRequestContextTest, CreatedContextCarriesItsSlots) {
  folly::EventBase eventBase;
  DestructionLog log{.replacement = std::make_shared<folly::RequestContext>()};
  folly::RequestContext* requestContext = nullptr;
  {
    folly::LocalRequestContextScopeGuard scope;
    auto context = makeThriftRequestContext(
        eventBase,
        folly::RequestContext::saveContextLocal(),
        destructionLayout());
    requestContext = context->getFollyRequestContext().get();
    EXPECT_EQ(
        context->extensionSlots().borrowedStorageBytes(),
        destructionLayout().storageBytes());
    context->adoptState<FirstDestructionExtension>(new DestructionState{&log});
    EXPECT_NE(context->tryState<FirstDestructionExtension>(), nullptr);
    EXPECT_EQ(context->tryState<SecondDestructionExtension>(), nullptr);
  }
  EXPECT_EQ(log.count, 1);
  EXPECT_EQ(log.seen[0], requestContext);
}

TEST(ThriftRequestContextTest, StateHeldInPlaceIsBuiltInTheContextAllocation) {
  folly::EventBase eventBase;
  ExtensionLayoutBuilder builder;
  builder.addInPlace<InPlaceCounter>(InPlaceTestExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  int destructions = 0;

  {
    folly::LocalRequestContextScopeGuard scope;
    auto context = makeThriftRequestContext(
        eventBase, folly::RequestContext::saveContextLocal(), layout);
    auto& state = context->emplaceState<InPlaceTestExtension>(&destructions);
    const auto* begin = reinterpret_cast<const std::byte*>(context.get());
    const auto* address = reinterpret_cast<const std::byte*>(&state);
    EXPECT_GE(address, begin + sizeof(ThriftRequestContext));
    EXPECT_LT(
        address,
        begin + sizeof(ThriftRequestContext) +
            __STDCPP_DEFAULT_NEW_ALIGNMENT__ + layout.storageBytes());
    EXPECT_EQ(context->tryState<InPlaceTestExtension>(), &state);
  }
  EXPECT_EQ(destructions, 1);
}

TEST(
    ThriftRequestContextDeathTest, InPlaceExtensionAbortsWhenRegisteredOnHeap) {
  folly::EventBase eventBase;
  ExtensionLayoutBuilder builder;
  builder.addOwned<InPlaceCounter>(InPlaceTestExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  int destructions = 0;

  EXPECT_DEATH(
      {
        folly::LocalRequestContextScopeGuard scope;
        auto context = makeThriftRequestContext(
            eventBase, folly::RequestContext::saveContextLocal(), layout);
        context->emplaceState<InPlaceTestExtension>(&destructions);
      },
      "not held in place");
}

TEST(ThriftRequestContextTest, PrehashedHeaderLookupMatchesKeyLookup) {
  ThriftRequestContext rc;
  const auto presentToken = ThriftRequestContext::prehashHeaderKey("k2");
  const auto absentToken = ThriftRequestContext::prehashHeaderKey("missing");
  EXPECT_EQ(rc.getHeader(presentToken, "k2"), nullptr);

  rc.setHeader("k1", "v1");
  EXPECT_EQ(rc.getHeader(presentToken, "k2"), nullptr);

  rc.setHeader("k2", "v2");
  rc.setHeader("k3", "v3");
  ASSERT_NE(rc.getHeader(presentToken, "k2"), nullptr);
  EXPECT_EQ(*rc.getHeader(presentToken, "k2"), "v2");
  EXPECT_EQ(rc.getHeader(absentToken, "missing"), nullptr);
}

TEST(ThriftRequestContextTest, ResponseCompressionConfigIsLazyAndOverwritable) {
  ThriftRequestContext rc;
  EXPECT_EQ(rc.getResponseCompressionConfig(), nullptr);

  apache::thrift::CompressionConfig first;
  first.compressionSizeLimit() = 128;
  rc.setResponseCompressionConfig(first);
  ASSERT_NE(rc.getResponseCompressionConfig(), nullptr);
  EXPECT_EQ(rc.getResponseCompressionConfig()->compressionSizeLimit(), 128);

  apache::thrift::CompressionConfig second;
  second.compressionSizeLimit() = 512;
  rc.setResponseCompressionConfig(second);
  ASSERT_NE(rc.getResponseCompressionConfig(), nullptr);
  EXPECT_EQ(rc.getResponseCompressionConfig()->compressionSizeLimit(), 512);
}

TEST(ThriftRequestContextTest, ConstructorDoesNotSwitchCallerRequestContext) {
  auto callerContext = std::make_shared<folly::RequestContext>();
  folly::RequestContextScopeGuard callerGuard(callerContext);
  ThriftRequestContext rc;
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext.get());
  EXPECT_NE(rc.getFollyRequestContext().get(), nullptr);
  EXPECT_NE(rc.getFollyRequestContext().get(), callerContext.get());
}

} // namespace apache::thrift::fast_thrift::thrift

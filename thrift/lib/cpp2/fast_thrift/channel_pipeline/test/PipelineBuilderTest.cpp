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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineStorage.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockHandler.h>

#include <cstdint>
#include <folly/Utility.h>
#include <folly/io/async/EventBase.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <algorithm>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {

using namespace testing;

class alignas(64) InlineStorageTestHandler : public MockHandler {
 public:
  InlineStorageTestHandler() noexcept { lastConstructed = this; }

  explicit InlineStorageTestHandler(std::string value) noexcept
      : value(std::move(value)) {
    lastConstructed = this;
  }

  ~InlineStorageTestHandler() { ++destructions; }

  static void* operator new(std::size_t size) {
    ++heapAllocations;
    return ::operator new(size);
  }

  static void operator delete(void* ptr) noexcept { ::operator delete(ptr); }

  static void reset() noexcept {
    heapAllocations = 0;
    destructions = 0;
    lastConstructed = nullptr;
  }

  static inline std::size_t heapAllocations{0};
  static inline std::size_t destructions{0};
  static inline InlineStorageTestHandler* lastConstructed{nullptr};
  std::string value;
};

// Shared teardown log so tests can assert the relative destruction order of
// handlers and owned endpoints/allocator.
inline std::vector<std::string>& teardownLog() {
  static std::vector<std::string> log;
  return log;
}

// Handler that records its destruction in the shared teardown log. Used to
// prove an owned allocator is destroyed after all handlers.
class TeardownLoggingHandler : public MockHandler {
 public:
  ~TeardownLoggingHandler() { teardownLog().emplace_back("handler"); }
};

// Owned head endpoint with observable lifetime and constructor-argument
// capture.
class OwnedHeadEndpoint {
 public:
  OwnedHeadEndpoint() noexcept { onConstructed(); }
  OwnedHeadEndpoint(int id, std::string name) noexcept
      : id_(id), name_(std::move(name)) {
    onConstructed();
  }
  explicit OwnedHeadEndpoint(std::unique_ptr<int> token) noexcept
      : id_(*token) {
    onConstructed();
  }
  ~OwnedHeadEndpoint() {
    ++destructions;
    teardownLog().emplace_back("head");
  }

  Result onWrite(detail::ContextImpl&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  int id() const { return id_; }
  const std::string& name() const { return name_; }

  static void reset() noexcept {
    constructions = 0;
    destructions = 0;
    lastConstructed = nullptr;
  }
  static inline std::size_t constructions{0};
  static inline std::size_t destructions{0};
  static inline OwnedHeadEndpoint* lastConstructed{nullptr};

 private:
  void onConstructed() noexcept {
    ++constructions;
    lastConstructed = this;
  }
  int id_{0};
  std::string name_;
};

// Owned tail endpoint with observable lifetime.
class OwnedTailEndpoint {
 public:
  OwnedTailEndpoint() noexcept { ++constructions; }
  ~OwnedTailEndpoint() {
    ++destructions;
    teardownLog().emplace_back("tail");
  }

  Result onRead(detail::ContextImpl&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  static void reset() noexcept {
    constructions = 0;
    destructions = 0;
  }
  static inline std::size_t constructions{0};
  static inline std::size_t destructions{0};
};

// Owned allocator with observable lifetime; counts heap allocations so tests
// can prove inline co-location performs none.
class OwnedAllocator {
 public:
  OwnedAllocator() noexcept { lastConstructed = this; }
  ~OwnedAllocator() {
    ++destructions;
    teardownLog().emplace_back("allocator");
  }

  BytesPtr allocate(size_t size) { return folly::IOBuf::create(size); }
  BytesPtr copyBuffer(const void* data, size_t size) {
    return folly::IOBuf::copyBuffer(data, size);
  }

  static void* operator new(std::size_t size) {
    ++heapAllocations;
    return ::operator new(size);
  }
  static void operator delete(void* ptr) noexcept { ::operator delete(ptr); }

  static void reset() noexcept {
    heapAllocations = 0;
    destructions = 0;
    lastConstructed = nullptr;
  }
  static inline std::size_t heapAllocations{0};
  static inline std::size_t destructions{0};
  static inline OwnedAllocator* lastConstructed{nullptr};
};

HANDLER_TAG(codec);
HANDLER_TAG(thrift);
HANDLER_TAG(logging);

class PipelineBuilderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    MockHandler::resetOrderCounter();
    InlineStorageTestHandler::reset();
    OwnedHeadEndpoint::reset();
    OwnedTailEndpoint::reset();
    OwnedAllocator::reset();
    teardownLog().clear();
    transport_.reset();
    app_.reset();
    allocator_.reset();
  }

  folly::EventBase evb_;
  MockHeadHandler transport_; // Head = transport (onWrite)
  MockTailHandler app_; // Tail = app (onRead)
  TestAllocator allocator_;
};

TEST_F(PipelineBuilderTest, BuildEmptyPipeline) {
  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  EXPECT_EQ(pipeline->handlerCount(), 0);
  EXPECT_EQ(pipeline->executionDomain().getExecutor(), &evb_);
}

TEST_F(PipelineBuilderTest, BuildSingleHandlerPipeline) {
  auto handler = std::make_unique<MockHandler>();
  auto* handler_ptr = handler.get();

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextDuplex<MockHandler>(codec_tag, std::move(handler))
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  EXPECT_EQ(pipeline->handlerCount(), 1);
  EXPECT_EQ(handler_ptr->handlerAddedCount(), 1);
}

TEST_F(PipelineBuilderTest, BuildMultiHandlerPipeline) {
  auto codec = std::make_unique<MockHandler>();
  auto thrift = std::make_unique<MockHandler>();
  auto logging = std::make_unique<MockHandler>();

  auto* codec_ptr = codec.get();
  auto* thrift_ptr = thrift.get();
  auto* logging_ptr = logging.get();

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextDuplex<MockHandler>(codec_tag, std::move(codec))
          .addNextDuplex<MockHandler>(thrift_tag, std::move(thrift))
          .addNextDuplex<MockHandler>(logging_tag, std::move(logging))
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  EXPECT_EQ(pipeline->handlerCount(), 3);

  // All handlers should have handlerAdded called
  EXPECT_EQ(codec_ptr->handlerAddedCount(), 1);
  EXPECT_EQ(thrift_ptr->handlerAddedCount(), 1);
  EXPECT_EQ(logging_ptr->handlerAddedCount(), 1);
}

TEST_F(PipelineBuilderTest, HandlerAddedCalledInOrder) {
  auto codec = std::make_unique<MockHandler>();
  auto thrift = std::make_unique<MockHandler>();
  auto logging = std::make_unique<MockHandler>();

  auto* codec_ptr = codec.get();
  auto* thrift_ptr = thrift.get();
  auto* logging_ptr = logging.get();

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextDuplex<MockHandler>(codec_tag, std::move(codec))
          .addNextDuplex<MockHandler>(thrift_tag, std::move(thrift))
          .addNextDuplex<MockHandler>(logging_tag, std::move(logging))
          .build();

  // handlerAdded should be called in order: codec(0), thrift(1), logging(2)
  EXPECT_EQ(codec_ptr->handlerAddedOrder(), 0);
  EXPECT_EQ(thrift_ptr->handlerAddedOrder(), 1);
  EXPECT_EQ(logging_ptr->handlerAddedOrder(), 2);
}

TEST_F(PipelineBuilderTest, ContextLookupByTag) {
  auto codec = std::make_unique<MockHandler>();

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextDuplex<MockHandler>(codec_tag, std::move(codec))
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  auto* ctx = pipeline->context(codec_tag);
  if (ctx == nullptr) {
    ADD_FAILURE() << "context lookup returned null";
    return;
  }
  EXPECT_EQ(ctx->handlerId(), codec_tag.id);

  // Non-existent handler returns nullptr
  auto* missing_ctx = pipeline->context(thrift_tag);
  EXPECT_EQ(missing_ctx, nullptr);
}

TEST_F(PipelineBuilderTest, ContextLookupByRuntimeId) {
  constexpr HandlerId kInboundConstructed = fnv1a_hash("inbound_constructed");
  constexpr HandlerId kInboundOwned = fnv1a_hash("inbound_owned");
  constexpr HandlerId kOutboundConstructed = fnv1a_hash("outbound_constructed");
  constexpr HandlerId kOutboundOwned = fnv1a_hash("outbound_owned");
  constexpr HandlerId kDuplexConstructed = fnv1a_hash("duplex_constructed");
  constexpr HandlerId kDuplexOwned = fnv1a_hash("duplex_owned");

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextInbound<MockHandler>(kInboundConstructed)
          .addNextInbound<MockHandler>(
              kInboundOwned, std::make_unique<MockHandler>())
          .addNextOutbound<MockHandler>(kOutboundConstructed)
          .addNextOutbound<MockHandler>(
              kOutboundOwned, std::make_unique<MockHandler>())
          .addNextDuplex<MockHandler>(kDuplexConstructed)
          .addNextDuplex<MockHandler>(
              kDuplexOwned, std::make_unique<MockHandler>())
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  for (const auto id : {
           kInboundConstructed,
           kInboundOwned,
           kOutboundConstructed,
           kOutboundOwned,
           kDuplexConstructed,
           kDuplexOwned,
       }) {
    auto* ctx = pipeline->context(id);
    if (ctx == nullptr) {
      ADD_FAILURE() << "context lookup returned null for id " << id;
      continue;
    }
    EXPECT_EQ(ctx->handlerId(), id);
  }
}

TEST_F(PipelineBuilderTest, BuildThrowsWithoutExecutionDomain) {
  using Builder =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>;
  EXPECT_THROW(
      Builder()
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .build(),
      std::runtime_error);
}

TEST_F(PipelineBuilderTest, BuildThrowsWithoutHead) {
  using Builder =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>;
  EXPECT_THROW(
      Builder()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setTail(&app_)
          .setAllocator(&allocator_)
          .build(),
      std::runtime_error);
}

TEST_F(PipelineBuilderTest, BuildThrowsWithoutTail) {
  using Builder =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>;
  EXPECT_THROW(
      Builder()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setAllocator(&allocator_)
          .build(),
      std::runtime_error);
}

TEST_F(PipelineBuilderTest, BuildThrowsWithoutAllocator) {
  using Builder =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>;
  EXPECT_THROW(
      Builder()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .build(),
      std::runtime_error);
}

TEST_F(PipelineBuilderTest, AddErasedHandlerAppendsPrebuiltNode) {
  auto handler = std::make_unique<MockHandler>();
  auto* handler_ptr = handler.get();
  auto node =
      detail::makeHandlerNode<MockHandler>(codec_tag, std::move(handler));

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addErasedHandler(std::move(node))
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  EXPECT_EQ(pipeline->handlerCount(), 1);
  EXPECT_EQ(handler_ptr->handlerAddedCount(), 1);
  EXPECT_NE(pipeline->context(codec_tag), nullptr);
}

TEST_F(PipelineBuilderTest, AddErasedHandlerPreservesRegistrationOrder) {
  auto typed = std::make_unique<MockHandler>();
  auto erased = std::make_unique<MockHandler>();
  auto* typed_ptr = typed.get();
  auto* erased_ptr = erased.get();
  auto node =
      detail::makeHandlerNode<MockHandler>(logging_tag, std::move(erased));

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextDuplex<MockHandler>(codec_tag, std::move(typed))
          .addErasedHandler(std::move(node))
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  EXPECT_EQ(pipeline->handlerCount(), 2);
  // Typed handler registered first (order 0), erased node second (order 1):
  // addErasedHandler appends at the current tail-most position.
  EXPECT_EQ(typed_ptr->handlerAddedOrder(), 0);
  EXPECT_EQ(erased_ptr->handlerAddedOrder(), 1);
}

// Cannot be copied or moved, and keeps a reference to a string of the
// caller, so a builder can only construct it in place from the caller's
// arguments.
class InPlaceConstructedHandler : folly::NonCopyableNonMovable {
 public:
  InPlaceConstructedHandler(std::string name, std::string& addedName)
      : name_(std::move(name)), addedName_(addedName) {}

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}

  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {
    addedName_ = name_;
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}

 private:
  std::string name_;
  std::string& addedName_;
};

TEST_F(PipelineBuilderTest, AddNextDuplexWithInPlaceConstruction) {
  std::string addedName;

  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addNextDuplex<InPlaceConstructedHandler>(
              codec_tag, "my_codec", addedName)
          .build();

  if (pipeline == nullptr) {
    ADD_FAILURE() << "build() returned a null pipeline";
    return;
  }
  EXPECT_EQ(pipeline->handlerCount(), 1);
  EXPECT_THAT(addedName, Eq("my_codec"));
}

template <typename Storage>
PipelineImpl::Ptr buildPipelineWithHandlers(
    folly::EventBase& evb,
    MockHeadHandler& head,
    MockTailHandler& tail,
    TestAllocator& allocator,
    std::size_t handlerCount) {
  PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator, Storage>
      builder;
  builder.setExecutionDomain(EvbExecutionDomain(evb))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator);
  for (std::size_t i = 0; i < handlerCount; ++i) {
    builder.template addNextDuplex<MockHandler>(static_cast<HandlerId>(i + 1));
  }
  return builder.build();
}

TEST_F(PipelineBuilderTest, SmallStorageBuildsEmptyPipeline) {
  EXPECT_EQ(
      buildPipelineWithHandlers<pipeline_storage::Small>(
          evb_, transport_, app_, allocator_, 0)
          ->handlerCount(),
      0);
}

TEST_F(PipelineBuilderTest, SmallStorageAcceptsEightHandlersOnly) {
  EXPECT_EQ(
      buildPipelineWithHandlers<pipeline_storage::Small>(
          evb_, transport_, app_, allocator_, 8)
          ->handlerCount(),
      8);
  EXPECT_THROW(
      buildPipelineWithHandlers<pipeline_storage::Small>(
          evb_, transport_, app_, allocator_, 9),
      std::length_error);
}

TEST_F(PipelineBuilderTest, SmallStorageRejectsOverflowWhenAdded) {
  PipelineBuilder<
      MockHeadHandler,
      MockTailHandler,
      TestAllocator,
      pipeline_storage::Small>
      builder;
  builder.setExecutionDomain(EvbExecutionDomain(evb_))
      .setHead(&transport_)
      .setTail(&app_)
      .setAllocator(&allocator_);
  for (std::size_t i = 0; i < pipeline_storage::Small::maxHandlers; ++i) {
    builder.addNextDuplex<MockHandler>(static_cast<HandlerId>(i + 1));
  }

  EXPECT_THROW(
      builder.addNextDuplex<MockHandler>(
          pipeline_storage::Small::maxHandlers + 1),
      std::length_error);
  EXPECT_EQ(builder.build()->handlerCount(), 8);
}

TEST_F(PipelineBuilderTest, MediumStorageAcceptsSixteenHandlersOnly) {
  EXPECT_EQ(
      buildPipelineWithHandlers<pipeline_storage::Medium>(
          evb_, transport_, app_, allocator_, 16)
          ->handlerCount(),
      16);
  EXPECT_THROW(
      buildPipelineWithHandlers<pipeline_storage::Medium>(
          evb_, transport_, app_, allocator_, 17),
      std::length_error);
}

TEST_F(PipelineBuilderTest, CustomStorageUsesConfiguredCapacity) {
  using ThreeHandlers = pipeline_storage::Custom<3>;
  auto pipeline = buildPipelineWithHandlers<ThreeHandlers>(
      evb_, transport_, app_, allocator_, 3);
  EXPECT_EQ(pipeline->handlerCount(), 3);
  for (HandlerId id = 1; id <= 3; ++id) {
    EXPECT_NE(pipeline->context(id), nullptr);
  }

  EXPECT_THROW(
      buildPipelineWithHandlers<ThreeHandlers>(
          evb_, transport_, app_, allocator_, 4),
      std::length_error);
}

TEST_F(PipelineBuilderTest, LargeStorageHasNoInlineLimit) {
  EXPECT_EQ(
      buildPipelineWithHandlers<pipeline_storage::Large>(
          evb_, transport_, app_, allocator_, 17)
          ->handlerCount(),
      17);
}

TEST_F(PipelineBuilderTest, RejectsMoreThan63Handlers) {
  EXPECT_THAT(
      buildPipelineWithHandlers<pipeline_storage::Large>(
          evb_, transport_, app_, allocator_, 63)
          ->handlerCount(),
      Eq(63));
  EXPECT_THAT(
      [&] {
        buildPipelineWithHandlers<pipeline_storage::Large>(
            evb_, transport_, app_, allocator_, 64);
      },
      Throws<std::length_error>());
}

TEST_F(PipelineBuilderTest, AddErasedHandlerRejectsThe64thHandler) {
  PipelineBuilder<
      MockHeadHandler,
      MockTailHandler,
      TestAllocator,
      pipeline_storage::Large>
      builder;
  builder.setExecutionDomain(EvbExecutionDomain(evb_))
      .setHead(&transport_)
      .setTail(&app_)
      .setAllocator(&allocator_);
  for (std::size_t i = 0; i < 63; ++i) {
    builder.addNextDuplex<MockHandler>(static_cast<HandlerId>(i + 1));
  }

  EXPECT_THAT(
      [&] {
        builder.addErasedHandler(
            detail::makeHandlerNode<MockHandler>(
                static_cast<HandlerId>(64), std::make_unique<MockHandler>()));
      },
      Throws<std::length_error>());
}

TEST_F(
    PipelineBuilderTest, InlineStorageConstructsHandlerInPipelineAllocation) {
  {
    auto pipeline = PipelineBuilder<
                        MockHeadHandler,
                        MockTailHandler,
                        TestAllocator,
                        pipeline_storage::Small>()
                        .setExecutionDomain(EvbExecutionDomain(evb_))
                        .setHead(&transport_)
                        .setTail(&app_)
                        .setAllocator(&allocator_)
                        .addNextDuplex<InlineStorageTestHandler>(codec_tag)
                        .build();

    ASSERT_NE(InlineStorageTestHandler::lastConstructed, nullptr);
    EXPECT_EQ(InlineStorageTestHandler::heapAllocations, 0);
    EXPECT_EQ(
        reinterpret_cast<std::uintptr_t>(
            InlineStorageTestHandler::lastConstructed) %
            alignof(InlineStorageTestHandler),
        0);
  }
  EXPECT_EQ(InlineStorageTestHandler::destructions, 1);
}

TEST_F(PipelineBuilderTest, InlineStorageOwnsDeferredConstructorArguments) {
  PipelineBuilder<
      MockHeadHandler,
      MockTailHandler,
      TestAllocator,
      pipeline_storage::Small>
      builder;
  builder.setExecutionDomain(EvbExecutionDomain(evb_))
      .setHead(&transport_)
      .setTail(&app_)
      .setAllocator(&allocator_);

  {
    std::string value{"owned"};
    builder.addNextDuplex<InlineStorageTestHandler>(codec_tag, value);
    value = "changed";
  }

  auto pipeline = builder.build();
  ASSERT_NE(InlineStorageTestHandler::lastConstructed, nullptr);
  EXPECT_EQ(InlineStorageTestHandler::lastConstructed->value, "owned");
  EXPECT_EQ(InlineStorageTestHandler::heapAllocations, 0);
}

TEST_F(PipelineBuilderTest, AutomaticStorageUsesMediumThenLarge) {
  auto build = [&](std::size_t handlerCount) {
    PipelineBuilder<
        MockHeadHandler,
        MockTailHandler,
        TestAllocator,
        pipeline_storage::Automatic>
        builder;
    builder.setExecutionDomain(EvbExecutionDomain(evb_))
        .setHead(&transport_)
        .setTail(&app_)
        .setAllocator(&allocator_);
    for (std::size_t i = 0; i < handlerCount; ++i) {
      builder.addNextDuplex<InlineStorageTestHandler>(
          static_cast<HandlerId>(i + 1));
    }
    return builder.build();
  };

  {
    auto pipeline = build(9);
    EXPECT_EQ(pipeline->handlerCount(), 9);
    EXPECT_EQ(InlineStorageTestHandler::heapAllocations, 0);
  }
  EXPECT_EQ(InlineStorageTestHandler::destructions, 9);

  InlineStorageTestHandler::reset();
  {
    auto pipeline = build(17);
    EXPECT_EQ(pipeline->handlerCount(), 17);
    EXPECT_EQ(InlineStorageTestHandler::heapAllocations, 17);
  }
  EXPECT_EQ(InlineStorageTestHandler::destructions, 17);
}

// === Owning setters (emplaceHead / emplaceTail / emplaceAllocator) ===

TEST_F(PipelineBuilderTest, EmplacedHeadIsOwnedAndDestroyedWithPipeline) {
  {
    auto pipeline =
        PipelineBuilder<OwnedHeadEndpoint, MockTailHandler, TestAllocator>()
            .setExecutionDomain(EvbExecutionDomain(evb_))
            .emplaceHead()
            .setTail(&app_)
            .setAllocator(&allocator_)
            .build();

    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(OwnedHeadEndpoint::constructions, 1);
    EXPECT_EQ(OwnedHeadEndpoint::destructions, 0);
  }
  EXPECT_EQ(OwnedHeadEndpoint::destructions, 1);
}

TEST_F(PipelineBuilderTest, EmplacedTailIsOwnedAndDestroyedWithPipeline) {
  {
    auto pipeline =
        PipelineBuilder<MockHeadHandler, OwnedTailEndpoint, TestAllocator>()
            .setExecutionDomain(EvbExecutionDomain(evb_))
            .setHead(&transport_)
            .emplaceTail()
            .setAllocator(&allocator_)
            .build();

    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(OwnedTailEndpoint::constructions, 1);
    EXPECT_EQ(OwnedTailEndpoint::destructions, 0);
  }
  EXPECT_EQ(OwnedTailEndpoint::destructions, 1);
}

TEST_F(PipelineBuilderTest, EmplacedAllocatorIsOwnedAndDestroyedWithPipeline) {
  {
    auto pipeline =
        PipelineBuilder<MockHeadHandler, MockTailHandler, OwnedAllocator>()
            .setExecutionDomain(EvbExecutionDomain(evb_))
            .setHead(&transport_)
            .setTail(&app_)
            .emplaceAllocator()
            .build();

    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(OwnedAllocator::destructions, 0);
  }
  EXPECT_EQ(OwnedAllocator::destructions, 1);
}

TEST_F(PipelineBuilderTest, EmplaceForwardsConstructorArguments) {
  auto pipeline =
      PipelineBuilder<OwnedHeadEndpoint, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .emplaceHead(42, std::string("codec"))
          .setTail(&app_)
          .setAllocator(&allocator_)
          .build();

  ASSERT_NE(pipeline, nullptr);
  ASSERT_NE(OwnedHeadEndpoint::lastConstructed, nullptr);
  EXPECT_EQ(OwnedHeadEndpoint::lastConstructed->id(), 42);
  EXPECT_EQ(OwnedHeadEndpoint::lastConstructed->name(), "codec");
}

TEST_F(PipelineBuilderTest, EmplaceForwardsMoveOnlyConstructorArgument) {
  auto pipeline =
      PipelineBuilder<OwnedHeadEndpoint, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .emplaceHead(std::make_unique<int>(7))
          .setTail(&app_)
          .setAllocator(&allocator_)
          .build();

  ASSERT_NE(pipeline, nullptr);
  ASSERT_NE(OwnedHeadEndpoint::lastConstructed, nullptr);
  EXPECT_EQ(OwnedHeadEndpoint::lastConstructed->id(), 7);
}

TEST_F(PipelineBuilderTest, EmplaceDecayCopiesDeferredArguments) {
  PipelineBuilder<OwnedHeadEndpoint, MockTailHandler, TestAllocator> builder;
  builder.setExecutionDomain(EvbExecutionDomain(evb_))
      .setTail(&app_)
      .setAllocator(&allocator_);
  {
    std::string value{"owned"};
    builder.emplaceHead(1, value);
    value = "changed";
  }

  auto pipeline = builder.build();
  ASSERT_NE(OwnedHeadEndpoint::lastConstructed, nullptr);
  EXPECT_EQ(OwnedHeadEndpoint::lastConstructed->name(), "owned");
}

TEST_F(PipelineBuilderTest, OwnedAllocatorDestroyedAfterHandlersAndEndpoints) {
  {
    auto pipeline =
        PipelineBuilder<OwnedHeadEndpoint, OwnedTailEndpoint, OwnedAllocator>()
            .setExecutionDomain(EvbExecutionDomain(evb_))
            .emplaceHead()
            .emplaceTail()
            .emplaceAllocator()
            .addNextDuplex<TeardownLoggingHandler>(codec_tag)
            .addNextDuplex<TeardownLoggingHandler>(thrift_tag)
            .build();
    ASSERT_NE(pipeline, nullptr);
  }

  const auto& log = teardownLog();
  ASSERT_FALSE(log.empty());
  // The allocator must outlive every handler and the head/tail endpoints.
  EXPECT_EQ(log.back(), "allocator");
  EXPECT_EQ(std::count(log.begin(), log.end(), "allocator"), 1);
  EXPECT_EQ(std::count(log.begin(), log.end(), "handler"), 2);
}

TEST_F(PipelineBuilderTest, MixedOwnedAndExternalComponents) {
  OwnedAllocator externalAllocator;
  const auto baselineDestructions = OwnedAllocator::destructions;
  {
    auto pipeline =
        PipelineBuilder<OwnedHeadEndpoint, MockTailHandler, OwnedAllocator>()
            .setExecutionDomain(EvbExecutionDomain(evb_))
            .emplaceHead()
            .setTail(&app_)
            .setAllocator(&externalAllocator)
            .build();
    ASSERT_NE(pipeline, nullptr);
  }

  // Owned head is torn down by the pipeline; the external allocator is not.
  EXPECT_EQ(OwnedHeadEndpoint::destructions, 1);
  EXPECT_EQ(OwnedAllocator::destructions, baselineDestructions);
}

TEST_F(PipelineBuilderTest, SetterAfterEmplaceDropsDeferredConstruction) {
  OwnedHeadEndpoint externalHead;
  // Isolate the counters from the external object's own construction.
  OwnedHeadEndpoint::reset();

  auto pipeline =
      PipelineBuilder<OwnedHeadEndpoint, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .emplaceHead(99, std::string("dropped"))
          .setHead(&externalHead)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .build();

  ASSERT_NE(pipeline, nullptr);
  // Overriding a deferred emplace with an external pointer must not construct
  // the deferred object at all.
  EXPECT_EQ(OwnedHeadEndpoint::constructions, 0);
}

template <typename Storage>
void runEmplacedHeadLifetimeTest(folly::EventBase& evb, MockTailHandler& tail) {
  TestAllocator allocator;
  {
    auto pipeline = PipelineBuilder<
                        OwnedHeadEndpoint,
                        MockTailHandler,
                        TestAllocator,
                        Storage>()
                        .setExecutionDomain(EvbExecutionDomain(evb))
                        .emplaceHead()
                        .setTail(&tail)
                        .setAllocator(&allocator)
                        .build();
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(OwnedHeadEndpoint::destructions, 0);
  }
  EXPECT_EQ(OwnedHeadEndpoint::destructions, 1);
}

TEST_F(PipelineBuilderTest, EmplacedHeadLifetimeAcrossStorageFlavors) {
  runEmplacedHeadLifetimeTest<pipeline_storage::Large>(evb_, app_);
  OwnedHeadEndpoint::reset();
  runEmplacedHeadLifetimeTest<pipeline_storage::Small>(evb_, app_);
  OwnedHeadEndpoint::reset();
  runEmplacedHeadLifetimeTest<pipeline_storage::Automatic>(evb_, app_);
}

TEST_F(PipelineBuilderTest, InlineStorageConstructsAllocatorWithoutHeap) {
  {
    auto pipeline = PipelineBuilder<
                        MockHeadHandler,
                        MockTailHandler,
                        OwnedAllocator,
                        pipeline_storage::Small>()
                        .setExecutionDomain(EvbExecutionDomain(evb_))
                        .setHead(&transport_)
                        .setTail(&app_)
                        .emplaceAllocator()
                        .build();
    ASSERT_NE(pipeline, nullptr);
    EXPECT_EQ(OwnedAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedAllocator::destructions, 1);
}

namespace {

class alignas(128) PrivateEventBaseDomain {
 public:
  explicit PrivateEventBaseDomain(folly::EventBase& eventBase) noexcept
      : domain_(eventBase) {}

  bool operator==(const PrivateEventBaseDomain&) const noexcept = default;

  bool inRunningDomainThread() const noexcept {
    return domain_.inRunningDomainThread();
  }

  template <typename Function>
  void post(Function&& function) {
    domain_.post(std::forward<Function>(function));
  }

 private:
  EvbExecutionDomain domain_;
};

static_assert(ExecutionDomain<PrivateEventBaseDomain>);
static_assert(!std::same_as<PrivateEventBaseDomain, EvbExecutionDomain>);
static_assert(
    sizeof(detail::TypedContext<std::tuple<>, PrivateEventBaseDomain>) ==
    sizeof(detail::TypedContext<std::tuple<>, EvbExecutionDomain>));
static_assert(
    sizeof(detail::HandlerNode<PrivateEventBaseDomain>) ==
    sizeof(detail::HandlerNode<>));
static_assert(
    sizeof(detail::TypedContext<std::tuple<>, PrivateEventBaseDomain>) ==
    sizeof(void*));
static_assert(
    alignof(detail::TypedContext<std::tuple<>, PrivateEventBaseDomain>) ==
    alignof(void*));
static_assert(
    sizeof(detail::HandlerNode<PrivateEventBaseDomain>) ==
    sizeof(detail::HandlerNodeBase));
static_assert(alignof(detail::ContextImpl) == 64);
static_assert(sizeof(detail::ContextImpl) <= 2 * 64);

class SharedEventBaseDomain {
 public:
  explicit SharedEventBaseDomain(folly::EventBase& eventBase) noexcept
      : domain_(eventBase) {}

  bool operator==(const SharedEventBaseDomain&) const noexcept = default;

  bool inRunningDomainThread() const noexcept {
    return domain_.inRunningDomainThread();
  }

  template <typename Function>
  void post(Function&& function) {
    domain_.post(std::forward<Function>(function));
  }

 private:
  EvbExecutionDomain domain_;
};

static_assert(ExecutionDomain<SharedEventBaseDomain>);
static_assert(!FollyExecutorDomain<SharedEventBaseDomain>);
static_assert(!std::same_as<SharedEventBaseDomain, EvbExecutionDomain>);

struct DomainSignal : EventTag<> {};
struct DomainCounter {
  int value{7};
};

struct DomainTrace {
  PrivateEventBaseDomain* domain{nullptr};
  DomainCounter* state{nullptr};
  const void* context{nullptr};
  int reads{0};
  int writes{0};
  int signals{0};
  int readReady{0};
  int writeReady{0};
  int removed{0};
};

struct DomainHead {
  using ReadyContext =
      detail::TypedContext<std::tuple<DomainCounter>, PrivateEventBaseDomain>;

  PrivateEventBaseDomain* domain{nullptr};
  DomainCounter* state{nullptr};
  int writeReady{0};
  template <typename Ctx>
  Result onWrite(Ctx& ctx, TypeErasedBox&&) noexcept {
    domain = &ctx.executionDomain();
    state = &ctx.template state<DomainCounter>();
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  void onWriteReady(ReadyContext& ctx) noexcept {
    EXPECT_EQ(domain, &ctx.executionDomain());
    EXPECT_EQ(state, &ctx.template state<DomainCounter>());
    ++writeReady;
    ctx.cancelAwaitWriteReady();
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

struct DomainTail {
  PrivateEventBaseDomain* domain{nullptr};
  DomainCounter* state{nullptr};
  template <typename Ctx>
  Result onRead(Ctx& ctx, TypeErasedBox&&) noexcept {
    domain = &ctx.executionDomain();
    state = &ctx.template state<DomainCounter>();
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

class DomainTraceHandler {
 public:
  using PublishedEvents = Events<DomainSignal>;
  using SubscribedEvents = Events<DomainSignal>;

  explicit DomainTraceHandler(DomainTrace* trace) noexcept : trace_(trace) {}

  template <typename Ctx>
  void handlerAdded(Ctx& ctx) noexcept {
    static_assert(
        std::
            same_as<typename Ctx::ExecutionDomainType, PrivateEventBaseDomain>);
    trace_->domain = &ctx.executionDomain();
    trace_->context = &ctx;
    trace_->state = &ctx.template state<DomainCounter>();
  }
  template <typename Ctx>
  void handlerRemoved(Ctx&) noexcept {
    ++trace_->removed;
  }
  template <typename Ctx>
  void onPipelineActive(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineInactive(Ctx&) noexcept {}
  template <typename Ctx>
  Result onRead(Ctx& ctx, TypeErasedBox&& message) noexcept {
    EXPECT_EQ(trace_->context, &ctx);
    EXPECT_EQ(trace_->domain, &ctx.executionDomain());
    EXPECT_EQ(trace_->state, &ctx.template state<DomainCounter>());
    ++trace_->reads;
    ++ctx.template state<DomainCounter>().value;
    ctx.template firePublishedEvent<DomainSignal, 0>();
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(message));
  }
  template <typename Ctx>
  Result onWrite(Ctx& ctx, TypeErasedBox&& message) noexcept {
    EXPECT_EQ(trace_->domain, &ctx.executionDomain());
    ++trace_->writes;
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(message));
  }
  template <typename Ctx>
  void onException(Ctx& ctx, folly::exception_wrapper&& error) noexcept {
    ctx.fireException(std::move(error));
  }
  template <typename Ctx>
  void onReadReady(Ctx& ctx) noexcept {
    EXPECT_EQ(trace_->domain, &ctx.executionDomain());
    ++trace_->readReady;
    ctx.cancelAwaitReadReady();
  }
  template <typename Ctx>
  void onWriteReady(Ctx& ctx) noexcept {
    EXPECT_EQ(trace_->domain, &ctx.executionDomain());
    ++trace_->writeReady;
    ctx.cancelAwaitWriteReady();
  }
  template <typename E, typename Ctx>
  void on(Ctx& ctx) noexcept {
    static_assert(std::same_as<E, DomainSignal>);
    EXPECT_EQ(trace_->domain, &ctx.executionDomain());
    EXPECT_EQ(trace_->state, &ctx.template state<DomainCounter>());
    ++trace_->signals;
  }

 private:
  DomainTrace* trace_;
};

template <typename Storage>
void checkCustomDomain(folly::EventBase& eventBase) {
  DomainHead head;
  DomainTail tail;
  TestAllocator allocator;
  DomainTrace trace;
  auto pipeline = [&] {
    PipelineBuilder<
        DomainHead,
        DomainTail,
        TestAllocator,
        Storage,
        std::tuple<>,
        PrivateEventBaseDomain>
        builder;
    builder.setExecutionDomain(PrivateEventBaseDomain(eventBase))
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator);
    auto stateBuilder = builder.template addState<DomainCounter>();
    stateBuilder.template addNextDuplex<DomainTraceHandler>(
        fnv1a_hash("domain_trace"), &trace);
    return stateBuilder.build();
  }();

  static_assert(std::same_as<decltype(pipeline), PipelineImpl::Ptr>);
  EXPECT_EQ(
      reinterpret_cast<std::uintptr_t>(pipeline.get()) %
          alignof(PrivateEventBaseDomain),
      0);
  auto& domain = pipeline->template executionDomain<PrivateEventBaseDomain>();
  EXPECT_EQ(
      reinterpret_cast<std::uintptr_t>(&domain) %
          alignof(PrivateEventBaseDomain),
      0);
  EXPECT_EQ(&domain, trace.domain);
  bool scheduled = false;
  domain.post([&] { scheduled = true; });
  EXPECT_FALSE(scheduled);
  loopUntilIdle(eventBase);
  EXPECT_TRUE(scheduled);
  auto* context = pipeline->context(fnv1a_hash("domain_trace"));
  ASSERT_NE(context, nullptr);
  EXPECT_EQ(
      &context->template executionDomain<PrivateEventBaseDomain>(),
      trace.domain);
  auto& typedContext =
      detail::contextFor<std::tuple<DomainCounter>, PrivateEventBaseDomain>(
          *context);
  EXPECT_EQ(&typedContext.executionDomain(), trace.domain);
  EXPECT_EQ(&typedContext.impl(), context);

  PipelineRef reference(*pipeline);
  EXPECT_EQ(&reference.executionDomain<PrivateEventBaseDomain>(), trace.domain);
  EXPECT_EQ(
      reference.fireRead(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(
      reference.fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  EXPECT_TRUE(pipeline->isHeadWriteBackpressured());
  EXPECT_EQ(head.writeReady, 0);
  EXPECT_EQ(head.domain, trace.domain);
  EXPECT_EQ(tail.domain, trace.domain);
  EXPECT_EQ(head.state, trace.state);
  EXPECT_EQ(tail.state, trace.state);
  EXPECT_EQ(trace.state->value, 8);
  EXPECT_EQ(trace.reads, 1);
  EXPECT_EQ(trace.writes, 1);

  auto events = pipeline->template bindEvents<Events<DomainSignal>>();
  static_assert(std::same_as<
                decltype(events),
                EventPublisherHandle<Events<DomainSignal>>>);
  events.template fire<DomainSignal>();
  auto erasedEvents = reference.template bindEvents<Events<DomainSignal>>();
  erasedEvents.template fire<DomainSignal>();
  EXPECT_EQ(trace.signals, 3);

  pipeline->onReadReady();
  pipeline->onWriteReady();
  EXPECT_EQ(head.writeReady, 1);
  EXPECT_FALSE(pipeline->isHeadWriteBackpressured());
  EXPECT_EQ(trace.readReady, 1);
  EXPECT_EQ(trace.writeReady, 1);
  EXPECT_FALSE(context->isAwaitingReadReady());
  EXPECT_FALSE(context->isAwaitingWriteReady());
  pipeline.reset();
  EXPECT_EQ(trace.removed, 1);
}

class ThrowingEventBaseDomain {
 public:
  ThrowingEventBaseDomain(folly::EventBase& eventBase, int* moves) noexcept
      : domain_(eventBase), moves_(moves) {}
  ThrowingEventBaseDomain(ThrowingEventBaseDomain&& other) noexcept(false)
      : domain_(std::move(other.domain_)), moves_(other.moves_) {
    if (--*moves_ == 0) {
      throw std::runtime_error("domain move failed");
    }
  }
  ThrowingEventBaseDomain& operator=(ThrowingEventBaseDomain&&) = default;

  bool operator==(const ThrowingEventBaseDomain& other) const noexcept {
    return domain_ == other.domain_;
  }

  bool inRunningDomainThread() const noexcept {
    return domain_.inRunningDomainThread();
  }

  template <typename Function>
  void post(Function&& function) {
    domain_.post(std::forward<Function>(function));
  }

 private:
  EvbExecutionDomain domain_;
  int* moves_;
};

class DomainOwnedHead : public OwnedHeadEndpoint {
 public:
  template <typename Ctx>
  Result onWrite(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
};

class DomainOwnedTail : public OwnedTailEndpoint {
 public:
  template <typename Ctx>
  Result onRead(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
};

struct GenericDomainHandler {
  template <typename Ctx>
  void handlerAdded(Ctx&) noexcept;
  template <typename Ctx>
  void handlerRemoved(Ctx&) noexcept;
  template <typename Ctx>
  Result onRead(Ctx&, TypeErasedBox&&) noexcept;
  template <typename Ctx>
  Result onWrite(Ctx&, TypeErasedBox&&) noexcept;
  template <typename Ctx>
  void onReadReady(Ctx&) noexcept;
  template <typename Ctx>
  void onWriteReady(Ctx&) noexcept;
  template <typename Ctx>
  void onException(Ctx&, folly::exception_wrapper&&) noexcept;
  template <typename Ctx>
  void onPipelineActive(Ctx&) noexcept;
  template <typename Ctx>
  void onPipelineInactive(Ctx&) noexcept;
};

struct EvbOnlyHandler : GenericDomainHandler {
  template <typename Ctx>
    requires std::same_as<typename Ctx::ExecutionDomainType, EvbExecutionDomain>
  void handlerAdded(Ctx&) noexcept;
};

template <typename Domain>
using DomainInstallBuilder = PipelineBuilder<
    DomainOwnedHead,
    DomainOwnedTail,
    TestAllocator,
    pipeline_storage::Large,
    std::tuple<>,
    Domain>;

template <typename Builder, typename Handler, typename... Args>
concept CanAddInbound = requires(Builder& builder, Args&&... args) {
  builder.template addNextInbound<Handler>(std::forward<Args>(args)...);
};

template <typename Builder, typename Handler, typename... Args>
concept CanAddOutbound = requires(Builder& builder, Args&&... args) {
  builder.template addNextOutbound<Handler>(std::forward<Args>(args)...);
};

template <typename Builder, typename Handler, typename... Args>
concept CanAddDuplex = requires(Builder& builder, Args&&... args) {
  builder.template addNextDuplex<Handler>(std::forward<Args>(args)...);
};

template <typename Builder, typename Domain>
concept CanAddErasedHandler = ExecutionDomain<Domain> &&
    requires(Builder& builder, detail::HandlerNode<Domain> node) {
      { builder.addErasedHandler(std::move(node)) } -> std::same_as<Builder&>;
    };

template <typename Domain, typename NodeDomain>
concept CanCreateWithErasedHandlers = ExecutionDomain<Domain> &&
    ExecutionDomain<NodeDomain> &&
    requires(Domain&& domain,
             std::vector<detail::HandlerNode<NodeDomain>> handlers,
             detail::EndpointSource head,
             detail::EndpointSource tail,
             detail::EndpointSource allocator) {
      {
        PipelineImpl::create<pipeline_storage::Large>(
            std::move(domain),
            std::move(handlers),
            std::move(head),
            std::move(tail),
            std::move(allocator))
      } -> std::same_as<PipelineImpl::Ptr>;
    };

using OrdinaryInstallBuilder = DomainInstallBuilder<PrivateEventBaseDomain>;
using EvbInstallBuilder = DomainInstallBuilder<EvbExecutionDomain>;
using InstallTag = decltype(codec_tag);

static_assert(
    CanAddErasedHandler<OrdinaryInstallBuilder, PrivateEventBaseDomain>);
static_assert(CanAddErasedHandler<EvbInstallBuilder, EvbExecutionDomain>);
static_assert(!CanAddErasedHandler<OrdinaryInstallBuilder, EvbExecutionDomain>);
static_assert(!CanAddErasedHandler<EvbInstallBuilder, PrivateEventBaseDomain>);

static_assert(CanCreateWithErasedHandlers<
              PrivateEventBaseDomain,
              PrivateEventBaseDomain>);
static_assert(
    CanCreateWithErasedHandlers<EvbExecutionDomain, EvbExecutionDomain>);
static_assert(
    !CanCreateWithErasedHandlers<PrivateEventBaseDomain, EvbExecutionDomain>);
static_assert(
    !CanCreateWithErasedHandlers<EvbExecutionDomain, PrivateEventBaseDomain>);

static_assert(
    !CanAddInbound<OrdinaryInstallBuilder, EvbOnlyHandler, InstallTag>);
static_assert(
    !CanAddInbound<OrdinaryInstallBuilder, EvbOnlyHandler, HandlerId>);
static_assert(!CanAddInbound<
              OrdinaryInstallBuilder,
              EvbOnlyHandler,
              InstallTag,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(!CanAddInbound<
              OrdinaryInstallBuilder,
              EvbOnlyHandler,
              HandlerId,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(
    CanAddInbound<OrdinaryInstallBuilder, GenericDomainHandler, InstallTag>);
static_assert(
    CanAddInbound<OrdinaryInstallBuilder, GenericDomainHandler, HandlerId>);
static_assert(CanAddInbound<
              OrdinaryInstallBuilder,
              GenericDomainHandler,
              InstallTag,
              std::unique_ptr<GenericDomainHandler>>);
static_assert(CanAddInbound<
              OrdinaryInstallBuilder,
              GenericDomainHandler,
              HandlerId,
              std::unique_ptr<GenericDomainHandler>>);
static_assert(CanAddInbound<EvbInstallBuilder, EvbOnlyHandler, InstallTag>);
static_assert(CanAddInbound<EvbInstallBuilder, EvbOnlyHandler, HandlerId>);
static_assert(CanAddInbound<
              EvbInstallBuilder,
              EvbOnlyHandler,
              InstallTag,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(CanAddInbound<
              EvbInstallBuilder,
              EvbOnlyHandler,
              HandlerId,
              std::unique_ptr<EvbOnlyHandler>>);

static_assert(
    !CanAddOutbound<OrdinaryInstallBuilder, EvbOnlyHandler, InstallTag>);
static_assert(
    !CanAddOutbound<OrdinaryInstallBuilder, EvbOnlyHandler, HandlerId>);
static_assert(!CanAddOutbound<
              OrdinaryInstallBuilder,
              EvbOnlyHandler,
              InstallTag,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(!CanAddOutbound<
              OrdinaryInstallBuilder,
              EvbOnlyHandler,
              HandlerId,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(
    CanAddOutbound<OrdinaryInstallBuilder, GenericDomainHandler, InstallTag>);
static_assert(
    CanAddOutbound<OrdinaryInstallBuilder, GenericDomainHandler, HandlerId>);
static_assert(CanAddOutbound<
              OrdinaryInstallBuilder,
              GenericDomainHandler,
              InstallTag,
              std::unique_ptr<GenericDomainHandler>>);
static_assert(CanAddOutbound<
              OrdinaryInstallBuilder,
              GenericDomainHandler,
              HandlerId,
              std::unique_ptr<GenericDomainHandler>>);
static_assert(CanAddOutbound<EvbInstallBuilder, EvbOnlyHandler, InstallTag>);
static_assert(CanAddOutbound<EvbInstallBuilder, EvbOnlyHandler, HandlerId>);
static_assert(CanAddOutbound<
              EvbInstallBuilder,
              EvbOnlyHandler,
              InstallTag,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(CanAddOutbound<
              EvbInstallBuilder,
              EvbOnlyHandler,
              HandlerId,
              std::unique_ptr<EvbOnlyHandler>>);

static_assert(
    !CanAddDuplex<OrdinaryInstallBuilder, EvbOnlyHandler, InstallTag>);
static_assert(!CanAddDuplex<OrdinaryInstallBuilder, EvbOnlyHandler, HandlerId>);
static_assert(!CanAddDuplex<
              OrdinaryInstallBuilder,
              EvbOnlyHandler,
              InstallTag,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(!CanAddDuplex<
              OrdinaryInstallBuilder,
              EvbOnlyHandler,
              HandlerId,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(
    CanAddDuplex<OrdinaryInstallBuilder, GenericDomainHandler, InstallTag>);
static_assert(
    CanAddDuplex<OrdinaryInstallBuilder, GenericDomainHandler, HandlerId>);
static_assert(CanAddDuplex<
              OrdinaryInstallBuilder,
              GenericDomainHandler,
              InstallTag,
              std::unique_ptr<GenericDomainHandler>>);
static_assert(CanAddDuplex<
              OrdinaryInstallBuilder,
              GenericDomainHandler,
              HandlerId,
              std::unique_ptr<GenericDomainHandler>>);
static_assert(CanAddDuplex<EvbInstallBuilder, EvbOnlyHandler, InstallTag>);
static_assert(CanAddDuplex<EvbInstallBuilder, EvbOnlyHandler, HandlerId>);
static_assert(CanAddDuplex<
              EvbInstallBuilder,
              EvbOnlyHandler,
              InstallTag,
              std::unique_ptr<EvbOnlyHandler>>);
static_assert(CanAddDuplex<
              EvbInstallBuilder,
              EvbOnlyHandler,
              HandlerId,
              std::unique_ptr<EvbOnlyHandler>>);

class ThrowingOwnedTail : public DomainOwnedTail {
 public:
  explicit ThrowingOwnedTail(bool fail) {
    if (fail) {
      throw std::runtime_error("tail construction failed");
    }
  }
};

} // namespace

TEST_F(
    PipelineBuilderTest, CustomDomainSurvivesBuilderMovesAcrossStorageFlavors) {
  checkCustomDomain<pipeline_storage::Large>(evb_);
  checkCustomDomain<pipeline_storage::Small>(evb_);
  checkCustomDomain<pipeline_storage::Automatic>(evb_);
}

TEST_F(
    PipelineBuilderTest, NativeStatefulHeadReadinessKeepsBareContextCallback) {
  auto pipeline =
      PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(evb_))
          .setHead(&transport_)
          .setTail(&app_)
          .setAllocator(&allocator_)
          .addState<DomainCounter>()
          .build();

  detail::ContextImpl* headContext = nullptr;
  transport_.setOnWriteWithContextCallback(
      [&](detail::ContextImpl& ctx, TypeErasedBox&&) {
        headContext = &ctx;
        ctx.awaitWriteReady();
        return Result::Backpressure;
      });
  transport_.setOnWriteReadyCallback([&](detail::ContextImpl& ctx) {
    EXPECT_EQ(&ctx, headContext);
    EXPECT_EQ(&ctx.executionDomain(), &pipeline->executionDomain());
    ctx.cancelAwaitWriteReady();
  });

  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  EXPECT_TRUE(pipeline->isHeadWriteBackpressured());
  pipeline->onWriteReady();
  EXPECT_EQ(transport_.onWriteReadyCount(), 1);
  EXPECT_EQ(app_.onWriteReadyCount(), 1);
  EXPECT_FALSE(pipeline->hasPendingWriteReady());
}

TEST_F(PipelineBuilderTest, DistinctRuntimePipelinesCanShareExecutionDomain) {
  DomainOwnedHead peerHead;
  DomainOwnedTail peerTail;
  DomainOwnedHead sourceHead;
  DomainOwnedTail sourceTail;
  auto makePipeline = [&](DomainOwnedHead& head, DomainOwnedTail& tail) {
    return DomainInstallBuilder<SharedEventBaseDomain>()
        .setExecutionDomain(SharedEventBaseDomain(evb_))
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator_)
        .build();
  };
  auto peer = makePipeline(peerHead, peerTail);
  auto pipeline = makePipeline(sourceHead, sourceTail);
  ASSERT_NE(peer, nullptr);
  ASSERT_NE(pipeline, nullptr);

  PipelineRef peerRef(*peer);
  PipelineRef reference(*pipeline);
  EXPECT_NE(
      &peerRef.executionDomain<SharedEventBaseDomain>(),
      &reference.executionDomain<SharedEventBaseDomain>());
  EXPECT_EQ(
      peerRef.executionDomain<SharedEventBaseDomain>(),
      reference.executionDomain<SharedEventBaseDomain>());
  EXPECT_EQ(reference.fireRead(TypeErasedBox(1)), Result::Success);
}

TEST_F(PipelineBuilderTest, ResetExecutionDomainClearsBinding) {
  PipelineBuilder<MockHeadHandler, MockTailHandler, TestAllocator> builder;
  builder.setExecutionDomain(EvbExecutionDomain(evb_))
      .setHead(&transport_)
      .setTail(&app_)
      .setAllocator(&allocator_);
  builder.resetExecutionDomain();
  EXPECT_THROW(builder.build(), std::runtime_error);
  auto pipeline = builder.setExecutionDomain(EvbExecutionDomain(evb_)).build();
  EXPECT_EQ(pipeline->executionDomain().getExecutor(), &evb_);
}

TEST_F(
    PipelineBuilderTest, ThrowingDomainMovePrecedesOwnedEndpointConstruction) {
  int moves = -1;
  PipelineBuilder<
      DomainOwnedHead,
      DomainOwnedTail,
      OwnedAllocator,
      pipeline_storage::Large,
      std::tuple<>,
      ThrowingEventBaseDomain>
      builder;
  builder.setExecutionDomain(ThrowingEventBaseDomain(evb_, &moves))
      .emplaceHead()
      .emplaceTail()
      .emplaceAllocator();

  moves = 1;
  EXPECT_THROW(builder.build(), std::runtime_error);
  EXPECT_EQ(moves, 0);
  EXPECT_EQ(OwnedHeadEndpoint::constructions, 0);
  EXPECT_EQ(OwnedTailEndpoint::constructions, 0);
  EXPECT_EQ(OwnedAllocator::lastConstructed, nullptr);
}

TEST_F(PipelineBuilderTest, OwnedEndpointFailureUnwindsEarlierComponents) {
  auto construct = [&] {
    return PipelineBuilder<
               OwnedHeadEndpoint,
               ThrowingOwnedTail,
               OwnedAllocator>()
        .setExecutionDomain(EvbExecutionDomain(evb_))
        .emplaceHead()
        .emplaceTail(true)
        .emplaceAllocator()
        .build();
  };
  EXPECT_THROW(construct(), std::runtime_error);
  EXPECT_EQ(OwnedHeadEndpoint::constructions, 1);
  EXPECT_EQ(OwnedHeadEndpoint::destructions, 1);
  EXPECT_EQ(OwnedTailEndpoint::constructions, 1);
  EXPECT_EQ(OwnedTailEndpoint::destructions, 1);
  EXPECT_EQ(OwnedAllocator::lastConstructed, nullptr);
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::test

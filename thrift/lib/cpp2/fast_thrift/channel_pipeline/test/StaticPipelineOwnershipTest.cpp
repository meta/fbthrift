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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/portability/GTest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <string>
#include <tuple>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

// A tail handler with a private destructor, owned by the caller through a
// custom deleter. The pipeline can only borrow such a type: it never needs
// `~T` for an endpoint that is set externally, and withTailOwnership() is not
// available for it.
class PrivateDestructorStaticTail : public StaticTailHandler {
 public:
  static auto create() {
    return std::unique_ptr<
        PrivateDestructorStaticTail,
        void (*)(PrivateDestructorStaticTail*)>(
        new PrivateDestructorStaticTail(),
        [](PrivateDestructorStaticTail* tail) { delete tail; });
  }

 private:
  ~PrivateDestructorStaticTail() = default;
};

// Further types that the pipeline can only borrow.
class PrivateDestructorStaticHead : public StaticHeadHandler {
 private:
  ~PrivateDestructorStaticHead() = default;
};

class PrivateDestructorAllocator : public TestAllocator {
 private:
  ~PrivateDestructorAllocator() = default;
};

class AbstractStaticTail : public StaticTailHandler {
 public:
  virtual ~AbstractStaticTail() = default;
  virtual void onAbstractHook() noexcept = 0;
};

template <typename Builder>
constexpr bool kCanOwnHead =
    requires(Builder builder) { std::move(builder).withHeadOwnership(); };
template <typename Builder>
constexpr bool kCanOwnTail =
    requires(Builder builder) { std::move(builder).withTailOwnership(); };
template <typename Builder>
constexpr bool kCanOwnAllocator =
    requires(Builder builder) { std::move(builder).withAllocatorOwnership(); };

using OwnableBuilder =
    StaticPipelineBuilder<StaticHeadHandler, StaticTailHandler, TestAllocator>;
static_assert(kCanOwnHead<OwnableBuilder>);
static_assert(kCanOwnTail<OwnableBuilder>);
static_assert(kCanOwnAllocator<OwnableBuilder>);
static_assert(!kCanOwnHead<StaticPipelineBuilder<
                  PrivateDestructorStaticHead,
                  StaticTailHandler,
                  TestAllocator>>);
static_assert(!kCanOwnTail<StaticPipelineBuilder<
                  StaticHeadHandler,
                  PrivateDestructorStaticTail,
                  TestAllocator>>);
static_assert(!kCanOwnTail<StaticPipelineBuilder<
                  StaticHeadHandler,
                  AbstractStaticTail,
                  TestAllocator>>);
static_assert(!kCanOwnAllocator<StaticPipelineBuilder<
                  StaticHeadHandler,
                  StaticTailHandler,
                  PrivateDestructorAllocator>>);

// Inbound handler that records its destruction, to prove an owned allocator is
// destroyed after all handlers.
class StaticTeardownHandler {
 public:
  StaticTeardownHandler() = default;
  StaticTeardownHandler(const StaticTeardownHandler&) = delete;
  StaticTeardownHandler& operator=(const StaticTeardownHandler&) = delete;
  StaticTeardownHandler(StaticTeardownHandler&&) = delete;
  StaticTeardownHandler& operator=(StaticTeardownHandler&&) = delete;
  ~StaticTeardownHandler() { staticTeardownLog().emplace_back("handler"); }

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
};

// Owned tail endpoint with observable lifetime.
class OwnedStaticTail {
 public:
  OwnedStaticTail() noexcept { ++constructions; }
  OwnedStaticTail(const OwnedStaticTail&) = delete;
  OwnedStaticTail& operator=(const OwnedStaticTail&) = delete;
  OwnedStaticTail(OwnedStaticTail&&) = delete;
  OwnedStaticTail& operator=(OwnedStaticTail&&) = delete;
  ~OwnedStaticTail() {
    ++destructions;
    staticTeardownLog().emplace_back("tail");
  }

  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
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

template <typename Endpoint, std::size_t Padding, std::size_t Alignment>
struct alignas(Alignment) PaddedEndpoint : Endpoint {
  std::array<std::byte, Padding> padding{};
};

struct alignas(64) PipelineLayoutState {
  std::byte value{};
};

// An allocator with no data, so its owned slot holds one byte and a flag.
struct EmptyAllocator {
  BytesPtr allocate(std::size_t size) { return folly::IOBuf::create(size); }
  BytesPtr copyBuffer(const void* data, std::size_t size) {
    return folly::IOBuf::copyBuffer(data, size);
  }
};

template <
    typename StateTuple,
    typename Policy,
    typename Head = StaticHeadHandler,
    typename Tail = StaticTailHandler,
    typename Allocator = TestAllocator>
consteval bool hasPipelineLayout(
    std::size_t resourcesSize,
    std::size_t pipelineSize,
    std::size_t alignment) {
  using Pipeline = detail::StaticPipelineImpl<
      Head,
      Tail,
      Allocator,
      StateTuple,
      detail::NoErasedStaticHandlers,
      Policy,
      detail::StaticHandlerSpec<
          StaticTeardownHandler,
          first_static_tag.id,
          detail::StaticHandlerDirection::Inbound>>;
  return sizeof(void*) != 8 ||
      (sizeof(typename Pipeline::Resources) == resourcesSize &&
       sizeof(Pipeline) == pipelineSize && alignof(Pipeline) == alignment);
}

// Layouts are pinned for the 64-bit ABI, including resource tail padding that
// the enclosing pipeline can reuse through [[no_unique_address]].
using BorrowedLayoutPolicy = detail::StaticPipelinePolicy<>;
using OwnedLayoutPolicy = detail::StaticPipelinePolicy<true, true, true>;
static_assert(hasPipelineLayout<std::tuple<>, BorrowedLayoutPolicy>(32, 80, 8));
static_assert(
    hasPipelineLayout<std::tuple<std::byte>, BorrowedLayoutPolicy>(40, 88, 8));
static_assert(hasPipelineLayout<std::tuple<std::size_t>, BorrowedLayoutPolicy>(
    40, 88, 8));
static_assert(
    hasPipelineLayout<std::tuple<PipelineLayoutState>, BorrowedLayoutPolicy>(
        128, 192, 64));
static_assert(hasPipelineLayout<std::tuple<>, OwnedLayoutPolicy>(112, 160, 8));
static_assert(
    hasPipelineLayout<std::tuple<std::byte>, OwnedLayoutPolicy>(120, 168, 8));
static_assert(
    hasPipelineLayout<std::tuple<std::size_t>, OwnedLayoutPolicy>(120, 168, 8));
static_assert(
    hasPipelineLayout<std::tuple<PipelineLayoutState>, OwnedLayoutPolicy>(
        192, 256, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<true>,
              PaddedEndpoint<StaticHeadHandler, 1, 64>>(192, 192, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<false, true>,
              StaticHeadHandler,
              PaddedEndpoint<StaticTailHandler, 1, 64>>(192, 192, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<false, false, true>,
              StaticHeadHandler,
              StaticTailHandler,
              PaddedEndpoint<TestAllocator, 1, 64>>(128, 192, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<false, false, true>,
              StaticHeadHandler,
              StaticTailHandler,
              EmptyAllocator>(48, 96, 8));
static_assert(
    hasPipelineLayout<
        std::tuple<>,
        detail::StaticPipelinePolicy<false, false, false, true>>(64, 112, 8));

template <typename Head, typename Tail, typename Allocator>
auto makeBorrowedStoragePipeline(
    folly::EventBase& eventBase, Head& head, Tail& tail, Allocator& allocator) {
  return StaticPipelineBuilder<Head, Tail, Allocator>(
             EvbExecutionDomain(eventBase))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addState<PipelineState>()
      .template addNextDuplexTemplate<StatefulHandler>(state_static_tag)
      .build();
}

template <typename Head, typename Tail, typename Allocator>
void expectBorrowedStorage(
    std::size_t expectedSize,
    std::size_t expectedAlignment,
    const char* description) {
  SCOPED_TRACE(description);
  folly::EventBase eventBase;
  Head head;
  Tail tail;
  Allocator allocator;
  auto pipeline = makeBorrowedStoragePipeline(eventBase, head, tail, allocator);

  EXPECT_EQ(sizeof(*pipeline), expectedSize);
  EXPECT_EQ(
      alignof(typename decltype(pipeline)::element_type), expectedAlignment);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
  EXPECT_EQ(pipeline->template state<PipelineState>().reads, 1);
  EXPECT_EQ(head.writeCount(), 1);
  EXPECT_EQ(tail.readCount(), 1);
  auto buffer = pipeline->allocate(7);
  ASSERT_NE(buffer, nullptr);
  EXPECT_EQ(allocator.allocationCount(), 1);
}

TEST(StaticPipelineTest, BorrowedComponentSizeAndAlignmentDoNotGrowPipeline) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline = makeBorrowedStoragePipeline(eventBase, head, tail, allocator);
  constexpr auto expectedSize = sizeof(*pipeline);
  constexpr auto expectedAlignment =
      alignof(typename decltype(pipeline)::element_type);

  expectBorrowedStorage<
      PaddedEndpoint<StaticHeadHandler, 4096, alignof(StaticHeadHandler)>,
      StaticTailHandler,
      TestAllocator>(expectedSize, expectedAlignment, "large borrowed head");
  expectBorrowedStorage<
      StaticHeadHandler,
      PaddedEndpoint<StaticTailHandler, 4096, alignof(StaticTailHandler)>,
      TestAllocator>(expectedSize, expectedAlignment, "large borrowed tail");
  expectBorrowedStorage<
      StaticHeadHandler,
      StaticTailHandler,
      PaddedEndpoint<TestAllocator, 4096, alignof(TestAllocator)>>(
      expectedSize, expectedAlignment, "large borrowed allocator");
  expectBorrowedStorage<
      PaddedEndpoint<StaticHeadHandler, 1, 64>,
      StaticTailHandler,
      TestAllocator>(
      expectedSize, expectedAlignment, "overaligned borrowed head");
  expectBorrowedStorage<
      StaticHeadHandler,
      PaddedEndpoint<StaticTailHandler, 1, 64>,
      TestAllocator>(
      expectedSize, expectedAlignment, "overaligned borrowed tail");
  expectBorrowedStorage<
      StaticHeadHandler,
      StaticTailHandler,
      PaddedEndpoint<TestAllocator, 1, 64>>(
      expectedSize, expectedAlignment, "overaligned borrowed allocator");
}

template <typename Tail, typename Allocator>
auto makeOwnedHeadStoragePipeline(
    folly::EventBase& eventBase, Tail& tail, Allocator& allocator) {
  return StaticPipelineBuilder<OwnedStaticHead, Tail, Allocator>(
             EvbExecutionDomain(eventBase))
      .emplaceHead(42, std::string("owned"))
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addState<PipelineState>()
      .template addNextDuplexTemplate<StatefulHandler>(state_static_tag)
      .build();
}

TEST(StaticPipelineTest, OwnedHeadDoesNotReserveBorrowedCompanionStorage) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  PaddedEndpoint<StaticTailHandler, 4096, 64> largeTail;
  PaddedEndpoint<TestAllocator, 4096, 64> largeAllocator;
  {
    auto pipeline = makeOwnedHeadStoragePipeline(eventBase, tail, allocator);
    auto largePipeline =
        makeOwnedHeadStoragePipeline(eventBase, largeTail, largeAllocator);
    EXPECT_EQ(sizeof(*pipeline), sizeof(*largePipeline));
    EXPECT_EQ(
        alignof(typename decltype(pipeline)::element_type),
        alignof(typename decltype(largePipeline)::element_type));
    EXPECT_EQ(largePipeline->fireRead(TypeErasedBox{17}), Result::Success);
    EXPECT_EQ(largePipeline->fireWrite(TypeErasedBox{23}), Result::Success);
    EXPECT_EQ(largePipeline->state<PipelineState>().reads, 1);
    EXPECT_EQ(largeTail.readCount(), 1);
    auto buffer = largePipeline->allocate(7);
    ASSERT_NE(buffer, nullptr);
    EXPECT_EQ(largeAllocator.allocationCount(), 1);
    EXPECT_EQ(OwnedStaticHead::constructions, 2);
    EXPECT_EQ(OwnedStaticHead::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 2);
}

// === Owning setters (emplaceHead / emplaceTail / emplaceAllocator) ===

TEST(StaticPipelineTest, EmplacedHeadIsOwnedAndDestroyedWithPipeline) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  {
    auto pipeline = StaticPipelineBuilder<
                        OwnedStaticHead,
                        StaticTailHandler,
                        TestAllocator>(EvbExecutionDomain(eventBase))
                        .emplaceHead()
                        .setTail(&tail)
                        .setAllocator(&allocator)
                        .build();
    EXPECT_EQ(OwnedStaticHead::constructions, 1);
    EXPECT_EQ(OwnedStaticHead::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
}

TEST(StaticPipelineTest, ExternalTailWithPrivateDestructorRemainsCallerOwned) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  auto tail = PrivateDestructorStaticTail::create();
  TestAllocator allocator;
  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      PrivateDestructorStaticTail,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(tail.get())
                      .setAllocator(&allocator)
                      .build();

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  pipeline.reset();
  EXPECT_EQ(tail->readCount(), 1);
}

TEST(StaticPipelineTest, EmplacedTailIsOwnedAndDestroyedWithPipeline) {
  OwnedStaticTail::reset();
  folly::EventBase eventBase;
  StaticHeadHandler head;
  TestAllocator allocator;
  {
    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        OwnedStaticTail,
                        TestAllocator>(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .emplaceTail()
                        .setAllocator(&allocator)
                        .build();
    EXPECT_EQ(OwnedStaticTail::constructions, 1);
    EXPECT_EQ(OwnedStaticTail::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticTail::destructions, 1);
}

TEST(StaticPipelineTest, EmplacedAllocatorIsOwnedAndDestroyedWithPipeline) {
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  {
    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        StaticTailHandler,
                        OwnedStaticAllocator>(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .setTail(&tail)
                        .emplaceAllocator()
                        .build();
    EXPECT_EQ(OwnedStaticAllocator::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
}

TEST(StaticPipelineTest, EmplaceForwardsConstructorArguments) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>(
          EvbExecutionDomain(eventBase))
          .emplaceHead(42, std::string("codec"))
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  ASSERT_NE(OwnedStaticHead::lastConstructed, nullptr);
  EXPECT_EQ(OwnedStaticHead::lastConstructed->id(), 42);
  EXPECT_EQ(OwnedStaticHead::lastConstructed->name(), "codec");
}

TEST(StaticPipelineTest, EmplaceForwardsMoveOnlyConstructorArgument) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>(
          EvbExecutionDomain(eventBase))
          .emplaceHead(std::make_unique<int>(7))
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  ASSERT_NE(OwnedStaticHead::lastConstructed, nullptr);
  EXPECT_EQ(OwnedStaticHead::lastConstructed->id(), 7);
}

TEST(StaticPipelineTest, OwnedAllocatorDestroyedAfterHandlers) {
  OwnedStaticAllocator::reset();
  staticTeardownLog().clear();
  folly::EventBase eventBase;
  {
    auto pipeline =
        StaticPipelineBuilder<
            StaticHeadHandler,
            StaticTailHandler,
            OwnedStaticAllocator>(EvbExecutionDomain(eventBase))
            .emplaceHead()
            .emplaceTail()
            .emplaceAllocator()
            .addNextInbound<StaticTeardownHandler>(first_static_tag)
            .addNextInbound<StaticTeardownHandler>(second_static_tag)
            .build();
  }

  const auto& log = staticTeardownLog();
  ASSERT_FALSE(log.empty());
  EXPECT_EQ(log.back(), "allocator");
  EXPECT_EQ(std::count(log.begin(), log.end(), "allocator"), 1);
  EXPECT_EQ(std::count(log.begin(), log.end(), "handler"), 2);
}

TEST(StaticPipelineTest, MixedOwnedAndExternalComponents) {
  OwnedStaticHead::reset();
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  OwnedStaticAllocator externalAllocator;
  const auto baselineDestructions = OwnedStaticAllocator::destructions;
  {
    auto pipeline = StaticPipelineBuilder<
                        OwnedStaticHead,
                        StaticTailHandler,
                        OwnedStaticAllocator>(EvbExecutionDomain(eventBase))
                        .emplaceHead()
                        .setTail(&tail)
                        .setAllocator(&externalAllocator)
                        .build();
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
  EXPECT_EQ(OwnedStaticAllocator::destructions, baselineDestructions);
}

TEST(StaticPipelineTest, SetterAfterEmplaceDropsDeferredConstruction) {
  folly::EventBase eventBase;
  OwnedStaticHead externalHead;
  OwnedStaticHead::reset();
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>(
          EvbExecutionDomain(eventBase))
          .emplaceHead(99, std::string("dropped"))
          .setHead(&externalHead)
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  EXPECT_EQ(OwnedStaticHead::constructions, 0);
}

TEST(StaticPipelineTest, InlineAllocatorConstructedWithoutHeap) {
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  {
    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        StaticTailHandler,
                        OwnedStaticAllocator>(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .setTail(&tail)
                        .emplaceAllocator()
                        .build();
    EXPECT_EQ(OwnedStaticAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
}

TEST(StaticPipelineTest, ExplicitOwnershipDefersLvalueConstructorArguments) {
  OwnedStaticHead::reset();
  OwnedStaticTail::reset();
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  {
    auto builder = StaticPipelineBuilder<
                       OwnedStaticHead,
                       OwnedStaticTail,
                       OwnedStaticAllocator>(EvbExecutionDomain(eventBase))
                       .withHeadOwnership()
                       .withTailOwnership()
                       .withAllocatorOwnership();
    {
      std::string name("deferred");
      builder.emplaceHead(42, name);
      name = "changed";
    }
    builder.emplaceTail();
    builder.emplaceAllocator();
    EXPECT_EQ(OwnedStaticHead::constructions, 0);
    EXPECT_EQ(OwnedStaticTail::constructions, 0);

    auto pipeline = std::move(builder).build();
    ASSERT_NE(OwnedStaticHead::lastConstructed, nullptr);
    EXPECT_EQ(OwnedStaticHead::lastConstructed->id(), 42);
    EXPECT_EQ(OwnedStaticHead::lastConstructed->name(), "deferred");
    EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
    EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
    EXPECT_EQ(OwnedStaticAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
  EXPECT_EQ(OwnedStaticTail::destructions, 1);
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
}

TEST(StaticPipelineTest, LvalueSetterDropsDeferredOwnership) {
  folly::EventBase eventBase;
  OwnedStaticHead externalHead(7, std::string("caller"));
  OwnedStaticHead::reset();
  StaticTailHandler tail;
  TestAllocator allocator;
  auto builder =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>(
          EvbExecutionDomain(eventBase))
          .withHeadOwnership();
  builder.setHead(&externalHead).setTail(&tail).setAllocator(&allocator);
  builder.emplaceHead(99, std::string("dropped"));
  builder.setHead(&externalHead);

  auto pipeline = std::move(builder).build();
  EXPECT_EQ(OwnedStaticHead::constructions, 0);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
  pipeline.reset();
  EXPECT_EQ(OwnedStaticHead::destructions, 0);
  EXPECT_EQ(externalHead.id(), 7);
  EXPECT_EQ(externalHead.name(), "caller");
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

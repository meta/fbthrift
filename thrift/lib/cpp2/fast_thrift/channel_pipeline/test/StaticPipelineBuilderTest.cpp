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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <array>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

class PrivateEventBaseDomain {
 public:
  explicit PrivateEventBaseDomain(folly::EventBase& eventBase) noexcept
      : domain_(eventBase) {}

  PrivateEventBaseDomain(PrivateEventBaseDomain&&) noexcept = default;
  PrivateEventBaseDomain(const PrivateEventBaseDomain&) = delete;
  PrivateEventBaseDomain& operator=(const PrivateEventBaseDomain&) = delete;
  PrivateEventBaseDomain& operator=(PrivateEventBaseDomain&&) = delete;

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

struct BaseOnlyDomain {
  bool inRunningDomainThread() const noexcept;
  void post(folly::Func);
  bool operator==(const BaseOnlyDomain&) const noexcept;
};

struct GenericDomainHandler {
  template <typename Ctx>
  void handlerAdded(Ctx&) noexcept {}
  template <typename Ctx>
  void handlerRemoved(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineActive(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineInactive(Ctx&) noexcept {}
  template <typename Ctx>
  Result onRead(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  template <typename Ctx>
  Result onWrite(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  template <typename Ctx>
  void onReadReady(Ctx&) noexcept {}
  template <typename Ctx>
  void onWriteReady(Ctx&) noexcept {}
  template <typename Ctx>
  void onException(Ctx&, folly::exception_wrapper&&) noexcept {}
};

struct EvbDomainHandler : GenericDomainHandler {
  using ExecutionDomainType = EvbExecutionDomain;
};

struct DomainProbePipeline;

template <ExecutionDomain D>
using ProbeContext = detail::StaticContext<DomainProbePipeline, D, 0, 0>;

template <ExecutionDomain D, typename StateTuple = std::tuple<>>
using GateBuilder =
    decltype(StaticPipelineBuilder<
             StaticHeadHandler,
             StaticTailHandler,
             SimpleBufferAllocator,
             StateTuple>::forExecutionDomain(std::declval<D>()));

static_assert(!std::default_initializable<GateBuilder<EvbExecutionDomain>>);
static_assert(std::constructible_from<
              GateBuilder<EvbExecutionDomain>,
              EvbExecutionDomain>);
static_assert(!std::default_initializable<GateBuilder<PrivateEventBaseDomain>>);
static_assert(std::constructible_from<
              GateBuilder<PrivateEventBaseDomain>,
              PrivateEventBaseDomain>);
static_assert(
    std::is_nothrow_move_constructible_v<GateBuilder<PrivateEventBaseDomain>>);
static_assert(!std::is_move_assignable_v<GateBuilder<PrivateEventBaseDomain>>);

struct GenericHandlerOverride {
  using Tags = std::tuple<HandlerTag<1>>;

  template <typename Builder>
  static auto add(Builder&& builder, HandlerTag<1> tag) {
    return std::forward<Builder>(builder)
        .template addNextDuplex<GenericDomainHandler>(tag);
  }
};

template <typename D>
concept CanOverrideEvbHandler =
    ExecutionDomain<D> && requires(GateBuilder<D>&& builder) {
      std::move(builder)
          .template withHandlerOverrides<GenericHandlerOverride>()
          .template addNextDuplex<EvbDomainHandler>(HandlerTag<1>{});
    };

template <typename H>
concept CanMakeErasedHandler = requires {
  detail::ErasedStaticHandler::make<H>(0);
  detail::makeErasedStaticHandler<H>(0);
};

template <typename>
using EvbSegmentHandler = EvbDomainHandler;
template <typename>
using GenericSegmentHandler = GenericDomainHandler;
using EvbSegmentEntry = detail::StaticSegmentEntry<EvbSegmentHandler>;
using GenericSegmentEntry = detail::StaticSegmentEntry<GenericSegmentHandler>;

class EvbDomainSegment
    : public detail::TypedStaticSegment<GenericSegmentEntry> {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
  using Base = detail::TypedStaticSegment<GenericSegmentEntry>;
  using Base::Base;
};

template <typename Segment, typename Entry>
concept CanMakeErasedSegment = requires(
    const std::tuple<Entry>& entries,
    const std::shared_ptr<const std::array<HandlerId, 1>>& ids) {
  detail::ErasedStaticSegment::make<Segment>(entries, ids);
};

template <typename Entry>
concept CanBuildSegmentFactory =
    requires(const StaticSegmentFactory<Entry>& factory) { factory.build(); };

template <template <typename> typename H>
concept CanAddSegmentHandler = requires(StaticSegmentBuilder<>&& builder) {
  std::move(builder).template addHandler<H>(0);
};

template <typename Entry>
concept CanFinishSegmentBuilder =
    requires(StaticSegmentBuilder<Entry>&& builder) {
      std::move(builder).seal();
      std::move(builder).build();
    };

template <ExecutionDomain D, typename Head, typename Tail>
using EndpointOnlyPipeline = detail::StaticPipelineImpl<
    Head,
    Tail,
    SimpleBufferAllocator,
    std::tuple<>,
    detail::NoErasedStaticHandlers,
    detail::StaticPipelinePolicyForDomain<detail::StaticPipelinePolicy<>, D>>;

template <typename D, typename Head, typename Tail>
concept CanConstructEndpoints = ExecutionDomain<D> &&
    requires(D&& domain,
             detail::EndpointSource headSource,
             detail::EndpointSource tailSource,
             detail::EndpointSource allocatorSource,
             std::tuple<>& factories,
             std::vector<detail::ErasedStaticHandler>&& handlers,
             std::vector<detail::ErasedStaticSegment>&& segments) {
      new EndpointOnlyPipeline<D, Head, Tail>(
          std::move(domain),
          std::move(headSource),
          std::move(tailSource),
          std::move(allocatorSource),
          std::tuple<>{},
          factories,
          std::move(handlers),
          std::move(segments));
    };

static_assert(ExecutionDomain<BaseOnlyDomain>);
static_assert(!std::same_as<BaseOnlyDomain, EvbExecutionDomain>);
static_assert(
    HandlerLifecycle<GenericDomainHandler, ProbeContext<BaseOnlyDomain>>);
static_assert(
    HandlerLifecycle<GenericDomainHandler, ProbeContext<EvbExecutionDomain>>);
static_assert(
    HandlerLifecycle<GenericDomainHandler, detail::StaticHandlerContext>);
static_assert(
    HandlerLifecycle<EvbDomainHandler, ProbeContext<EvbExecutionDomain>>);
static_assert(
    !HandlerLifecycle<EvbDomainHandler, ProbeContext<BaseOnlyDomain>>);
static_assert(
    !HandlerLifecycle<EvbDomainHandler, detail::StaticHandlerContext>);
static_assert(detail::StaticHandlerForDirection<
              detail::StaticHandlerDirection::Duplex,
              EvbDomainHandler,
              ProbeContext<EvbExecutionDomain>>);
static_assert(!detail::StaticHandlerForDirection<
              detail::StaticHandlerDirection::Duplex,
              EvbDomainHandler,
              ProbeContext<BaseOnlyDomain>>);
static_assert(CanOverrideEvbHandler<BaseOnlyDomain>);
static_assert(CanMakeErasedHandler<GenericDomainHandler>);
static_assert(!CanMakeErasedHandler<EvbDomainHandler>);
static_assert(CanMakeErasedSegment<
              detail::TypedStaticSegment<GenericSegmentEntry>,
              GenericSegmentEntry>);
static_assert(!CanMakeErasedSegment<
              detail::TypedStaticSegment<EvbSegmentEntry>,
              EvbSegmentEntry>);
static_assert(std::is_constructible_v<
              EvbDomainSegment,
              const std::tuple<GenericSegmentEntry>&,
              const std::shared_ptr<const std::array<HandlerId, 1>>&>);
static_assert(!CanMakeErasedSegment<EvbDomainSegment, GenericSegmentEntry>);
static_assert(CanBuildSegmentFactory<GenericSegmentEntry>);
static_assert(!CanBuildSegmentFactory<EvbSegmentEntry>);
static_assert(CanAddSegmentHandler<GenericSegmentHandler>);
static_assert(!CanAddSegmentHandler<EvbSegmentHandler>);
static_assert(CanFinishSegmentBuilder<GenericSegmentEntry>);
static_assert(!CanFinishSegmentBuilder<EvbSegmentEntry>);
static_assert(CanConstructEndpoints<
              BaseOnlyDomain,
              StaticHeadHandler,
              StaticTailHandler>);
static_assert(
    !HeadEndpointHandler<EvbHeadHandler, detail::StaticHandlerContext>);
static_assert(
    !TailEndpointHandler<EvbTailHandler, detail::StaticHandlerContext>);
static_assert(
    CanConstructEndpoints<EvbExecutionDomain, EvbHeadHandler, EvbTailHandler>);
static_assert(
    !CanConstructEndpoints<BaseOnlyDomain, EvbHeadHandler, StaticTailHandler>);
static_assert(
    !CanConstructEndpoints<BaseOnlyDomain, StaticHeadHandler, EvbTailHandler>);

HANDLER_TAG(inserted_static);

struct ReplaceSecondHandler {
  using Tags = std::tuple<decltype(second_static_tag)>;

  template <typename Builder>
  static auto add(
      Builder&& builder,
      decltype(second_static_tag) tag,
      std::vector<std::string>* trace,
      const char*) {
    return std::forward<Builder>(builder).template addNextDuplex<TraceHandler>(
        tag, trace, "replacement");
  }
};

struct InsertBeforeSecondHandler {
  using Tags = std::tuple<decltype(second_static_tag)>;

  template <typename Builder>
  static auto add(
      Builder&& builder,
      decltype(second_static_tag) tag,
      std::vector<std::string>* trace,
      const char* name) {
    return std::forward<Builder>(builder)
        .template addNextDuplex<TraceHandler>(
            inserted_static_tag, trace, "inserted")
        .template addNextDuplex<TraceHandler>(tag, trace, name);
  }
};

template <typename Overrides>
auto buildTracePipeline(
    folly::EventBase& eventBase,
    StaticHeadHandler& head,
    StaticTailHandler& tail,
    TestAllocator& allocator,
    std::vector<std::string>& trace) {
  return StaticPipelineBuilder<
             StaticHeadHandler,
             StaticTailHandler,
             TestAllocator>(EvbExecutionDomain(eventBase))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template withHandlerOverrides<Overrides>()
      .template addNextDuplex<TraceHandler>(first_static_tag, &trace, "first")
      .template addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
      .build();
}

TEST(StaticPipelineTest, HandlerOverridesReplaceHandlerWithSameTag) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline = buildTracePipeline<ReplaceSecondHandler>(
      eventBase, head, tail, allocator, trace);
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(pipeline->handlerCount(), Eq(2));
  EXPECT_THAT(
      trace,
      ElementsAre(
          "first.added",
          "replacement.added",
          "first.read",
          "replacement.read"));
}

TEST(StaticPipelineTest, HandlerOverridesInsertHandlerBesideReplacedOne) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline = buildTracePipeline<InsertBeforeSecondHandler>(
      eventBase, head, tail, allocator, trace);
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(pipeline->handlerCount(), Eq(3));
  EXPECT_THAT(
      trace,
      ElementsAre(
          "first.added",
          "inserted.added",
          "second.added",
          "first.read",
          "inserted.read",
          "second.read"));
}

struct RenameFirstAndSecondHandlers {
  using Tags =
      std::tuple<decltype(first_static_tag), decltype(second_static_tag)>;

  template <typename Builder, typename Tag>
  static auto add(
      Builder&& builder,
      Tag tag,
      std::vector<std::string>* trace,
      const char* name) {
    return std::forward<Builder>(builder).template addNextDuplex<TraceHandler>(
        tag, trace, std::string(name) + "-replacement");
  }
};

TEST(StaticPipelineTest, HandlerOverridesReplaceHandlersAroundAKeptOne) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .withHandlerOverrides<RenameFirstAndSecondHandlers>()
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "first")
          .addNextDuplex<TraceHandler>(inserted_static_tag, &trace, "kept")
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
          .build();
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(
      trace,
      ElementsAre(
          "first-replacement.added",
          "kept.added",
          "second-replacement.added",
          "first-replacement.read",
          "kept.read",
          "second-replacement.read"));
}

struct DoubleStatefulHandler {
  using Tags = std::tuple<decltype(state_static_tag)>;

  template <typename Builder>
  static auto add(Builder&& builder, decltype(state_static_tag) tag) {
    return std::forward<Builder>(builder)
        .template addNextDuplexTemplate<StatefulHandler>(inserted_static_tag)
        .template addNextDuplexTemplate<StatefulHandler>(tag);
  }
};

TEST(StaticPipelineTest, HandlerOverridesReplaceTemplateHandler) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addState<PipelineState>()
                      .withHandlerOverrides<DoubleStatefulHandler>()
                      .addNextDuplexTemplate<StatefulHandler>(state_static_tag)
                      .build();
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(pipeline->state<PipelineState>().reads, Eq(2));
}

TEST(StaticPipelineTest, HandlerOverridesStayOutOfPipelineType) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto plain =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "first")
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
          .build();
  auto withoutOverrides = buildTracePipeline<NoHandlerOverrides>(
      eventBase, head, tail, allocator, trace);
  auto replaced = buildTracePipeline<ReplaceSecondHandler>(
      eventBase, head, tail, allocator, trace);

  EXPECT_THAT(
      (std::is_same_v<decltype(plain), decltype(withoutOverrides)>), IsTrue());
  EXPECT_THAT((std::is_same_v<decltype(plain), decltype(replaced)>), IsTrue());
}

class ReplyingPolicyTail : public StaticTailHandler {
 public:
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
};

class ForwardingHeadEndpoint : public StaticHeadHandler {
 public:
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ++writes;
    return ctx.fireWrite(std::move(msg));
  }

  int writes{0};
};

TEST(StaticPipelineTest, TailWriteStartsAtHeadWhenThereAreNoHandlers) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  ForwardingHeadEndpoint head;
  ReplyingPolicyTail tail;
  auto pipeline =
      StaticPipelineBuilder<ForwardingHeadEndpoint, ReplyingPolicyTail>(
          EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();

  // The tail starts a write and the head's attempt to forward past itself
  // terminates it.
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Error);
  EXPECT_EQ(head.writes, 1);
}

TEST(StaticPipelineTest, StoragePoliciesSurviveStateAndHandlerRebinding) {
  OwnedStaticHead::reset();
  OwnedStaticAllocator::reset();
  staticTeardownLog().clear();
  folly::EventBase eventBase;
  ReplyingPolicyTail tail;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              first_erased_static_tag.id, &trace, "segment")
          .build());
  {
    auto pipeline =
        StaticPipelineBuilder<
            OwnedStaticHead,
            ReplyingPolicyTail,
            OwnedStaticAllocator>(EvbExecutionDomain(eventBase))
            .emplaceHead(42, std::string("owned"))
            .setTail(&tail)
            .emplaceAllocator()
            .addState<PipelineState>()
            .withHandlerOverrides<DoubleStatefulHandler>()
            .addNextDuplexTemplate<StatefulHandler>(state_static_tag)
            .addStaticSegments(std::move(segments))
            .addNextDuplex<TraceHandler>(second_static_tag, &trace, "after")
            .build();
    trace.clear();

    EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
    EXPECT_EQ(pipeline->state<PipelineState>().reads, 2);
    EXPECT_THAT(
        trace,
        ElementsAre(
            "segment.read", "after.read", "after.write", "segment.write"));
    EXPECT_EQ(OwnedStaticHead::constructions, 1);
    EXPECT_EQ(OwnedStaticAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
  ASSERT_FALSE(staticTeardownLog().empty());
  EXPECT_EQ(staticTeardownLog().back(), "allocator");
}

TEST(StaticPipelineTest, TypedRefsDistinguishDifferentDomains) {
  folly::EventBase firstEventBase;
  folly::EventBase secondEventBase;
  SimpleBufferAllocator allocator;
  StaticHeadHandler firstHead;
  StaticTailHandler firstTail;
  StaticHeadHandler secondHead;
  StaticTailHandler secondTail;
  auto build = [&allocator](auto& eventBase, auto& head, auto& tail) {
    return GateBuilder<PrivateEventBaseDomain>(
               PrivateEventBaseDomain(eventBase))
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator)
        .build();
  };
  auto first = build(firstEventBase, firstHead, firstTail);
  auto second = build(secondEventBase, secondHead, secondTail);
  EXPECT_NE(
      PipelineRef(*first).executionDomain<PrivateEventBaseDomain>(),
      PipelineRef(*second).executionDomain<PrivateEventBaseDomain>());
}

struct DomainTrace {
  std::vector<PrivateEventBaseDomain*> domains;
  int posted = 0;
};

class DomainTraceHandler : public TraceHandler {
 public:
  DomainTraceHandler(
      std::vector<std::string>* trace,
      std::string name,
      DomainTrace* domainTrace)
      : TraceHandler(trace, std::move(name)), domainTrace_(domainTrace) {}

  template <typename Context>
  void handlerAdded(Context& context) noexcept {
    if constexpr (requires { context.executionDomain(); }) {
      static_assert(std::same_as<
                    decltype(context.executionDomain()),
                    PrivateEventBaseDomain&>);
      domainTrace_->domains.push_back(&context.executionDomain());
    } else {
      domainTrace_->domains.push_back(
          &context.pipeline()
               .template executionDomain<PrivateEventBaseDomain>());
    }
    EXPECT_FALSE(context.inRunningDomainThread());
    context.post(
        [&context, trace = domainTrace_, count = std::make_unique<int>(1)] {
          EXPECT_TRUE(context.inRunningDomainThread());
          trace->posted += *count;
        });
    TraceHandler::handlerAdded(context);
  }

 private:
  DomainTrace* domainTrace_;
};

template <typename Context>
class DomainSegmentTraceHandler : public DomainTraceHandler {
 public:
  using DomainTraceHandler::DomainTraceHandler;
};

class DomainTailHandler : public StaticTailHandler {
 public:
  explicit DomainTailHandler(PrivateEventBaseDomain*& domain) noexcept
      : domain_(domain) {}

  template <typename Context>
  Result onRead(Context& context, TypeErasedBox&& message) noexcept {
    static_assert(std::same_as<
                  decltype(context.executionDomain()),
                  PrivateEventBaseDomain&>);
    domain_ = &context.executionDomain();
    return StaticTailHandler::onRead(context, std::move(message));
  }

 private:
  PrivateEventBaseDomain*& domain_;
};

TEST(StaticPipelineTest, ConcreteDomainSurvivesRebindingAndSegmentErasure) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  PrivateEventBaseDomain* tailDomain = nullptr;
  DomainTailHandler tail(tailDomain);
  TestAllocator allocator;
  std::vector<std::string> trace;
  DomainTrace domainTrace;

  auto factory =
      StaticSegmentBuilder()
          .addHandler<DomainSegmentTraceHandler>(
              second_erased_static_tag.id, &trace, "segment", &domainTrace)
          .seal();
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(makeErasedStaticHandlerSegment(
      detail::makeErasedStaticHandler<DomainTraceHandler>(
          first_erased_static_tag.id, &trace, "erased", &domainTrace)));
  segments.push_back(factory.build());
  auto pipeline = [&] {
    auto builder = StaticPipelineBuilder<
                       StaticHeadHandler,
                       DomainTailHandler,
                       TestAllocator>::
                       forExecutionDomain(PrivateEventBaseDomain(eventBase))
                           .setHead(&head)
                           .setTail(&tail)
                           .setAllocator(&allocator);
    return std::move(builder)
        .addState<int>(7)
        .withHandlerOverrides<NoHandlerOverrides>()
        .addNextDuplex<DomainTraceHandler>(
            first_static_tag, &trace, "typed", &domainTrace)
        .addStaticSegments(std::move(segments))
        .build();
  }();

  ASSERT_EQ(domainTrace.domains.size(), 3);
  for (auto* domain : domainTrace.domains) {
    EXPECT_EQ(domain, &pipeline->executionDomain());
  }
  EXPECT_EQ(
      &pipeline->context(first_static_tag)->executionDomain(),
      &pipeline->executionDomain());
  EXPECT_EQ(pipeline->executionDomain(), PrivateEventBaseDomain(eventBase));
  EXPECT_EQ(pipeline->state<int>(), 7);
  EXPECT_EQ(domainTrace.posted, 0);
  eventBase.loopOnce();
  EXPECT_EQ(domainTrace.posted, 3);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(tailDomain, &pipeline->executionDomain());
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

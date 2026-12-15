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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>

#include <unistd.h>

#include <folly/portability/GTest.h>

#include <thread>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

class PrivateEventBaseDomain {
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

HANDLER_TAG(pipeline_ref_handler);

struct ValueEvent : EventTag<int> {};

struct Counts {
  int reads{0};
  int writes{0};
  int exceptions{0};
  int active{0};
  int inactive{0};
  int removed{0};
  int eventValue{0};
};

class RefHead {
 public:
  explicit RefHead(Counts& counts) noexcept : counts_(counts) {}

  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&&) noexcept {
    ++counts_.writes;
    return Result::Success;
  }

  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

 private:
  Counts& counts_;
};

class RefTail {
 public:
  explicit RefTail(Counts& counts) noexcept : counts_(counts) {}

  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    ++counts_.reads;
    return Result::Success;
  }

  void onException(folly::exception_wrapper&&) noexcept {
    ++counts_.exceptions;
  }
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

 private:
  Counts& counts_;
};

template <typename Context>
class RefHandler {
 public:
  using SubscribedEvents = Events<ValueEvent>;

  explicit RefHandler(Counts* counts) noexcept : counts_(counts) {}

  void handlerAdded(Context&) noexcept {}
  void handlerRemoved(Context&) noexcept { ++counts_->removed; }
  void onPipelineActive(Context&) noexcept { ++counts_->active; }
  void onPipelineInactive(Context&) noexcept { ++counts_->inactive; }
  void onReadReady(Context&) noexcept {}
  void onWriteReady(Context&) noexcept {}

  Result onRead(Context& ctx, TypeErasedBox&& message) noexcept {
    return ctx.fireRead(std::move(message));
  }

  Result onWrite(Context& ctx, TypeErasedBox&& message) noexcept {
    return ctx.fireWrite(std::move(message));
  }

  void onException(
      Context& ctx, folly::exception_wrapper&& exception) noexcept {
    ctx.fireException(std::move(exception));
  }

  template <PipelineEvent E>
    requires std::same_as<E, ValueEvent>
  void on(Context&, const int& value) noexcept {
    counts_->eventValue = value;
  }

 private:
  Counts* counts_;
};

template <typename P>
void exerciseRef(P& pipeline, Counts& counts, folly::EventBase& eventBase) {
  PipelineRef ref(pipeline);
  EXPECT_TRUE(ref);
  EXPECT_EQ(
      ref.executionDomain<EvbExecutionDomain>().getExecutor(), &eventBase);
  EXPECT_EQ(
      &ref.executionDomain<EvbExecutionDomain>(), &pipeline.executionDomain());
  EXPECT_FALSE(ref.inRunningDomainThread());
  ref.executionDomain<EvbExecutionDomain>().post(
      [&] { EXPECT_TRUE(ref.inRunningDomainThread()); });
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_FALSE(ref.inRunningDomainThread());

  bool submittedRan = false;
  ref.executionDomain<EvbExecutionDomain>().post([&] {
    EXPECT_TRUE(ref.inRunningDomainThread());
    EXPECT_EQ(ref.fireRead(TypeErasedBox{1}), Result::Success);
    EXPECT_EQ(ref.fireWrite(TypeErasedBox{2}), Result::Success);
    ref.fireException({});
    ref.activate();
    ref.deactivate();
    ref.onReadReady();
    ref.onWriteReady();
    EXPECT_GE(ref.allocate(8)->capacity(), 8);

    auto publisher = ref.bindEvents<Events<ValueEvent>>();
    publisher.fire<ValueEvent>(42);
    submittedRan = true;
  });
  EXPECT_FALSE(submittedRan);
  EXPECT_EQ(counts.reads, 0);
  std::thread nextTurn([&] { eventBase.loopOnce(EVLOOP_NONBLOCK); });
  nextTurn.join();
  EXPECT_TRUE(submittedRan);
  EXPECT_FALSE(ref.inRunningDomainThread());

  EXPECT_EQ(eventBase.getNotificationQueueSize(), 0);
  EXPECT_EQ(counts.reads, 1);
  EXPECT_EQ(counts.writes, 1);
  EXPECT_EQ(counts.exceptions, 1);
  EXPECT_EQ(counts.active, 1);
  EXPECT_EQ(counts.inactive, 1);
  EXPECT_EQ(counts.eventValue, 42);
  ref.close();
  EXPECT_EQ(counts.removed, 1);
}

TEST(PipelineRefTest, ErasesDynamicPipeline) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);

  auto pipeline = PipelineBuilder<RefHead, RefTail>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextDuplex<RefHandler<detail::ContextImpl>>(
                          pipeline_ref_handler_tag, &counts)
                      .build();

  EXPECT_DEATH_IF_SUPPORTED(
      (void)PipelineRef(*pipeline).executionDomain<InlineExecution>(),
      "execution domain type does not match pipeline");
  exerciseRef(*pipeline, counts, eventBase);
  pipeline.reset();
  EXPECT_EQ(counts.removed, 1);
}

TEST(PipelineRefTest, ErasesStaticPipeline) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);

  auto pipeline =
      StaticPipelineBuilder<RefHead, RefTail>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &counts)
          .build();

  EXPECT_DEATH_IF_SUPPORTED(
      (void)PipelineRef(*pipeline).executionDomain<InlineExecution>(),
      "execution domain type does not match pipeline");
  exerciseRef(*pipeline, counts, eventBase);
  pipeline.reset();
  EXPECT_EQ(counts.removed, 1);
}

template <typename P>
void expectGuardDefersDestruction(typename P::Ptr pipeline, Counts& counts) {
  PipelineRef ref(*pipeline);
  auto guard = ref.guard();
  pipeline.reset();
  EXPECT_EQ(counts.removed, 0);
  guard.reset();
  EXPECT_EQ(counts.removed, 1);
}

TEST(PipelineRefTest, GuardDefersDynamicPipelineDestruction) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);
  auto pipeline = PipelineBuilder<RefHead, RefTail>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextDuplex<RefHandler<detail::ContextImpl>>(
                          pipeline_ref_handler_tag, &counts)
                      .build();
  expectGuardDefersDestruction<PipelineImpl>(std::move(pipeline), counts);
}

TEST(PipelineRefTest, GuardDefersStaticPipelineDestruction) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);
  auto pipeline =
      StaticPipelineBuilder<RefHead, RefTail>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &counts)
          .build();
  using Pipeline = std::remove_reference_t<decltype(*pipeline)>;
  expectGuardDefersDestruction<Pipeline>(std::move(pipeline), counts);
}

template <typename P>
void expectOwnerDestroysPipeline(typename P::Ptr pipeline, Counts& counts) {
  {
    PipelineOwner owner;
    owner = std::move(pipeline);
    EXPECT_TRUE(owner);
    EXPECT_TRUE(owner.ref());

    PipelineOwner moved(std::move(owner));
    EXPECT_TRUE(moved);
    moved.reset();
    EXPECT_FALSE(moved);
  }
  EXPECT_EQ(counts.removed, 1);
}

TEST(PipelineRefTest, OwnerErasesDynamicPipeline) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);
  auto pipeline = PipelineBuilder<RefHead, RefTail>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextDuplex<RefHandler<detail::ContextImpl>>(
                          pipeline_ref_handler_tag, &counts)
                      .build();
  expectOwnerDestroysPipeline<PipelineImpl>(std::move(pipeline), counts);
}

TEST(PipelineRefTest, OwnerErasesStaticPipeline) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);
  auto pipeline =
      StaticPipelineBuilder<RefHead, RefTail>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &counts)
          .build();
  using Pipeline = std::remove_reference_t<decltype(*pipeline)>;
  expectOwnerDestroysPipeline<Pipeline>(std::move(pipeline), counts);
}

TEST(PipelineRefTest, ConcreteDomainSurvivesOwnerReferenceAndGuard) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);
  auto pipeline =
      StaticPipelineBuilder<RefHead, RefTail>::forExecutionDomain(
          PrivateEventBaseDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &counts)
          .build();
  auto* domain = &pipeline->executionDomain();
  PipelineOwner owner(std::move(pipeline));
  auto ref = owner.ref();
  static_assert(std::same_as<
                decltype(ref.executionDomain<PrivateEventBaseDomain>()),
                PrivateEventBaseDomain&>);
  EXPECT_EQ(&ref.executionDomain<PrivateEventBaseDomain>(), domain);
  EXPECT_EQ(
      ref.executionDomain<PrivateEventBaseDomain>(),
      PrivateEventBaseDomain(eventBase));
  EXPECT_EQ(ref.fireRead(TypeErasedBox{1}), Result::Success);
  auto publisher = ref.bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(42);
  EXPECT_EQ(counts.eventValue, 42);
  auto guard = ref.guard();
  owner.reset();
  EXPECT_EQ(counts.removed, 0);
  guard.reset();
  EXPECT_EQ(counts.removed, 1);
}

struct ScopedTestTimeout {
  explicit ScopedTestTimeout(unsigned seconds) noexcept { alarm(seconds); }
  ~ScopedTestTimeout() { alarm(0); }
};

TEST(PipelineRefTest, FusorFusesStaticSameDomainAndInvalidatesOnClose) {
  ScopedTestTimeout timeout(30);

  folly::EventBase evb1;
  folly::EventBase evb2;
  SimpleBufferAllocator allocator;
  Counts c1;
  Counts c2;
  RefHead h1(c1);
  RefTail t1(c1);
  RefHead h2(c2);
  RefTail t2(c2);

  auto p1 =
      StaticPipelineBuilder<RefHead, RefTail>(EvbExecutionDomain(evb1))
          .setHead(&h1)
          .setTail(&t1)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &c1)
          .build();
  auto p2 =
      StaticPipelineBuilder<RefHead, RefTail>(EvbExecutionDomain(evb2))
          .setHead(&h2)
          .setTail(&t2)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &c2)
          .build();

  PipelineOwner owner1(std::move(p1));
  PipelineOwner owner2(std::move(p2));

  auto readLink = PipelineFusor::fuseRead(owner1.ref());
  auto writeLink = PipelineFusor::fuseWrite(owner1.ref());
  auto eventLink = PipelineFusor::fuseEvent<ValueEvent>(owner1.ref());
  EXPECT_TRUE(readLink.isFused());
  EXPECT_TRUE(writeLink.isFused());
  EXPECT_TRUE(eventLink.isFused());

  // Cross-EventBase negotiation falls back to unfused guarded dispatch.
  auto crossRead = PipelineFusor::fuseRead(owner1.ref(), owner2.ref());
  EXPECT_FALSE(crossRead.isFused());
  EXPECT_EQ(crossRead.fire(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(c2.reads, 1);

  // Move into a vector (forcing reallocation) preserves close-link tracking.
  std::vector<FusedReadLink> links;
  links.push_back(std::move(readLink));
  for (int i = 0; i < 16; ++i) {
    links.push_back(PipelineFusor::fuseRead(owner1.ref()));
  }
  EXPECT_TRUE(links[0].isFused());
  EXPECT_EQ(links[0].fire(TypeErasedBox{7}), Result::Success);
  {
    FusedDispatchScope scope;
    EXPECT_EQ(links[0].fireWithinScope(TypeErasedBox{8}), Result::Success);
    EXPECT_EQ(writeLink.fireWithinScope(TypeErasedBox{9}), Result::Success);
    eventLink.fireWithinScope(99);
  }
  EXPECT_EQ(c1.reads, 2);
  EXPECT_EQ(c1.writes, 1);
  EXPECT_EQ(c1.eventValue, 99);

  // Closing the target immediately swaps every fused link to closedFn.
  owner1->close();
  EXPECT_FALSE(links[0]);
  EXPECT_FALSE(writeLink);
  EXPECT_FALSE(eventLink);
  EXPECT_EQ(links[0].fire(TypeErasedBox{1}), Result::Error);
  EXPECT_EQ(writeLink.fire(TypeErasedBox{1}), Result::Error);
  eventLink.fire(123);
  EXPECT_EQ(c1.eventValue, 99);

  // Fusing to an already-closed pipeline yields a closed link immediately.
  auto lateLink = PipelineFusor::fuseRead(owner1.ref());
  EXPECT_FALSE(lateLink);
  EXPECT_FALSE(lateLink.isFused());
  EXPECT_EQ(lateLink.fire(TypeErasedBox{1}), Result::Error);
}

TEST(PipelineRefTest, FusorFallsBackOnDynamicPipeline) {
  ScopedTestTimeout timeout(30);

  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  RefTail tail(counts);
  auto dyn = PipelineBuilder<RefHead, RefTail>()
                 .setExecutionDomain(EvbExecutionDomain(evb))
                 .setHead(&head)
                 .setTail(&tail)
                 .setAllocator(&allocator)
                 .addNextDuplex<RefHandler<detail::ContextImpl>>(
                     pipeline_ref_handler_tag, &counts)
                 .build();
  PipelineOwner owner(std::move(dyn));

  auto r = PipelineFusor::fuseRead(owner.ref());
  auto w = PipelineFusor::fuseWrite(owner.ref());
  auto e = PipelineFusor::fuseEvent<ValueEvent>(owner.ref());
  EXPECT_FALSE(r.isFused());
  EXPECT_FALSE(w.isFused());
  EXPECT_FALSE(e.isFused());
  EXPECT_EQ(r.fire(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(w.fire(TypeErasedBox{2}), Result::Success);
  e.fire(55);
  EXPECT_EQ(counts.reads, 1);
  EXPECT_EQ(counts.writes, 1);
  EXPECT_EQ(counts.eventValue, 55);
}

struct ReentrantDestroyingTail {
  PipelineOwner* owner{nullptr};
  int reads{0};
  bool destroyedDuringRead{false};

  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    ++reads;
    if (owner != nullptr) {
      owner->reset();
    }
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

TEST(PipelineRefTest, FusedDispatchDefersReentrantPipelineDestruction) {
  ScopedTestTimeout timeout(30);

  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  Counts counts;
  RefHead head(counts);
  ReentrantDestroyingTail tail;
  auto pipeline =
      StaticPipelineBuilder<RefHead, ReentrantDestroyingTail>(
          EvbExecutionDomain(evb))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplexTemplate<RefHandler>(pipeline_ref_handler_tag, &counts)
          .build();
  PipelineOwner owner(std::move(pipeline));
  tail.owner = &owner;

  auto link = PipelineFusor::fuseRead(owner.ref());
  ASSERT_TRUE(link.isFused());

  // Inside link.fire(), tail resets `owner` while StaticPipelineImpl is still
  // executing. FusedDispatchScope defers delete until link.fire() unwinds.
  EXPECT_EQ(link.fire(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(tail.reads, 1);
  EXPECT_EQ(counts.removed, 1);
  EXPECT_FALSE(link);
  EXPECT_EQ(link.fire(TypeErasedBox{2}), Result::Error);
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

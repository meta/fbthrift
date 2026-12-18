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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineSpec.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineBindTestAdapters.h>

#include <memory>
#include <tuple>
#include <utility>
#include <vector>

#include <folly/Utility.h>
#include <folly/io/async/EventBase.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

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

template <typename Domain, bool kCounted = false>
class DomainRestrictedAdapter
    : public CountBase<DomainRestrictedAdapter<Domain, kCounted>, kCounted> {
 public:
  using ExecutionDomainType = Domain;

  Result adaptRead(TypeErasedBox&&) noexcept {
    ++readCount;
    return Result::Success;
  }
  Result adaptWrite(TypeErasedBox&&) noexcept {
    ++writeCount;
    return Result::Success;
  }
  int readCount{0};
  int writeCount{0};
};

struct EmptyAdapterTaskState {};

struct StaticAdapterSource {
  static auto build(
      folly::EventBase& evb,
      ForwardingStaticHead& head,
      ForwardingStaticTail& tail,
      SimpleBufferAllocator& allocator) {
    return StaticPipelineBuilder<ForwardingStaticHead, ForwardingStaticTail>(
               EvbExecutionDomain(evb))
        .withBinding()
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator)
        .build();
  }

  template <typename Owner>
  static auto ref(Owner& owner) {
    return PipelineRef(*owner);
  }
};

struct InstanceAdapterSource {
  static auto build(
      folly::EventBase&,
      ForwardingStaticHead&,
      ForwardingStaticTail&,
      SimpleBufferAllocator&) {
    return PipelineSpec()
        .state(EmptyAdapterTaskState{})
        .add<CountingDuplex>(counter_tag)
        .build();
  }

  template <typename Owner>
  static auto ref(Owner& owner) {
    return owner.ref();
  }
};

struct ExternalAdapterState {
  int constructed{0};
  int destroyed{0};
  int calls{0};
  Result result{Result::Success};
  std::unique_ptr<int> received;
};

template <bool kCounted>
struct ExternalAdapterT : std::conditional_t<
                              kCounted,
                              IntrusiveRefCounter<ExternalAdapterT<kCounted>>,
                              folly::NonCopyableNonMovable> {
  ExternalAdapterT(ExternalAdapterState& state, std::unique_ptr<int> resource)
      : state(state), resource(std::move(resource)) {
    ++state.constructed;
  }
  ~ExternalAdapterT() { ++state.destroyed; }

  Result adaptRead(TypeErasedBox&& msg) noexcept {
    ++state.calls;
    state.received = msg.take<std::unique_ptr<int>>();
    return state.result;
  }
  Result adaptWrite(TypeErasedBox&& msg) noexcept {
    return adaptRead(std::move(msg));
  }

  ExternalAdapterState& state;
  std::unique_ptr<int> resource;
};

using ExternalAdapter = ExternalAdapterT<false>;
using CountedExternalAdapter = ExternalAdapterT<true>;

static_assert(ReadAdapter<ExternalAdapter>);
static_assert(WriteAdapter<ExternalAdapter>);
static_assert(!std::move_constructible<ExternalAdapter>);

struct InstanceForwardingAdapter {
  PipelineRef destination;
  Result adaptRead(TypeErasedBox&& msg) noexcept {
    return destination.fireRead(std::move(msg));
  }
  Result adaptWrite(TypeErasedBox&& msg) noexcept {
    return destination.fireWrite(std::move(msg));
  }
};

template <typename Source>
class PipelineAdapterReferenceTest : public testing::Test {
 protected:
  auto build() { return Source::build(evb_, head_, tail_, allocator_); }

  folly::EventBase evb_;
  SimpleBufferAllocator allocator_;
  ForwardingStaticHead head_;
  ForwardingStaticTail tail_;
};

using AdapterSources =
    testing::Types<StaticAdapterSource, InstanceAdapterSource>;
TYPED_TEST_SUITE(PipelineAdapterReferenceTest, AdapterSources);

template <typename P, typename A>
concept AcceptsTemporaryReadAdapter = requires(P& pipeline) {
  pipeline.template adaptRead<A>(std::declval<A>());
};

template <typename P, typename A>
concept AcceptsTemporaryWriteAdapter = requires(P& pipeline) {
  pipeline.template adaptWrite<A>(std::declval<A>());
};

template <typename P, typename A>
concept AcceptsBorrowedReadAdapter =
    requires(P& pipeline, A& adapter) { pipeline.adaptRead(adapter); };

template <typename P, typename A>
concept AcceptsPtrReadAdapter = requires(P& pipeline, IntrusivePtr<A> adapter) {
  pipeline.adaptRead(std::move(adapter));
};

template <typename P, typename A>
concept AcceptsBorrowedWriteAdapter =
    requires(P& pipeline, A& adapter) { pipeline.adaptWrite(adapter); };

template <typename P, typename A>
concept AcceptsPtrWriteAdapter =
    requires(P& pipeline, IntrusivePtr<A> adapter) {
      pipeline.adaptWrite(std::move(adapter));
    };

// The owning binds take only a type with one count base, and the borrowing
// binds refuse every type with a count base. So the two concepts below check
// the owning binds with CountedA, a counted adapter in the execution domain
// of A.
template <typename P, typename A, typename CountedA>
concept AcceptsAdapterBindings =
    AcceptsBorrowedReadAdapter<P, A> && AcceptsPtrReadAdapter<P, CountedA> &&
    AcceptsBorrowedWriteAdapter<P, A> && AcceptsPtrWriteAdapter<P, CountedA> &&
    !AcceptsBorrowedReadAdapter<P, CountedA> &&
    !AcceptsBorrowedWriteAdapter<P, CountedA>;

template <typename P, typename A, typename CountedA>
concept RejectsAdapterBindings =
    !AcceptsBorrowedReadAdapter<P, A> && !AcceptsPtrReadAdapter<P, CountedA> &&
    !AcceptsBorrowedWriteAdapter<P, A> && !AcceptsPtrWriteAdapter<P, CountedA>;

// An owning bind needs a type that IntrusiveRefCounter counts.
static_assert(!AcceptsPtrReadAdapter<PipelineRef, ExternalAdapter>);
static_assert(!AcceptsPtrWriteAdapter<PipelineRef, ExternalAdapter>);

// An adapter whose calls are const, so that a const one is an adapter too.
template <bool kCounted>
struct ConstCallAdapterT : CountBase<ConstCallAdapterT<kCounted>, kCounted> {
  Result adaptRead(TypeErasedBox&&) const noexcept { return Result::Success; }
  Result adaptWrite(TypeErasedBox&&) const noexcept { return Result::Success; }
};

using ConstCallAdapter = ConstCallAdapterT<false>;
using CountedConstCallAdapter = ConstCallAdapterT<true>;

struct DerivedCountedAdapter : CountedConstCallAdapter {};

// Has the count base of its counted base, and a second one of its own.
struct TwoCountAdapter : CountedConstCallAdapter,
                         IntrusiveRefCounter<TwoCountAdapter> {};

// A borrowing bind refuses every type with a count base: a counted adapter,
// also when it is const, a type derived from one, and a type with two count
// bases. It takes a const adapter without a count.
static_assert(
    !AcceptsBorrowedReadAdapter<PipelineRef, const CountedConstCallAdapter>);
static_assert(
    !AcceptsBorrowedWriteAdapter<PipelineRef, const CountedConstCallAdapter>);
static_assert(!AcceptsBorrowedReadAdapter<PipelineRef, DerivedCountedAdapter>);
static_assert(!AcceptsBorrowedWriteAdapter<PipelineRef, DerivedCountedAdapter>);
static_assert(!AcceptsBorrowedReadAdapter<PipelineRef, TwoCountAdapter>);
static_assert(!AcceptsBorrowedWriteAdapter<PipelineRef, TwoCountAdapter>);
static_assert(AcceptsBorrowedReadAdapter<PipelineRef, const ConstCallAdapter>);

// An owning bind takes the counted form of that adapter.
static_assert(AcceptsPtrReadAdapter<PipelineRef, CountedConstCallAdapter>);
static_assert(AcceptsPtrWriteAdapter<PipelineRef, CountedConstCallAdapter>);

template <typename A>
concept StorageBorrowsRead =
    requires(A& adapter) { detail::AdapterStorage::forRead(adapter); };

template <typename A>
concept StorageBorrowsWrite =
    requires(A& adapter) { detail::AdapterStorage::forWrite(adapter); };

// The adapter storage refuses the same types for a borrowed adapter.
static_assert(!StorageBorrowsRead<const CountedConstCallAdapter>);
static_assert(!StorageBorrowsWrite<const CountedConstCallAdapter>);
static_assert(!StorageBorrowsRead<DerivedCountedAdapter>);
static_assert(!StorageBorrowsWrite<DerivedCountedAdapter>);
static_assert(!StorageBorrowsRead<TwoCountAdapter>);
static_assert(!StorageBorrowsWrite<TwoCountAdapter>);
static_assert(StorageBorrowsRead<ConstCallAdapter>);
static_assert(StorageBorrowsWrite<ConstCallAdapter>);

template <typename P>
concept AcceptsRawAdapterBindings =
    requires(P& pipeline, detail::AdapterStorage adapter) {
      pipeline.bindReadAdapter(std::move(adapter));
    } || requires(P& pipeline, detail::AdapterStorage adapter) {
      pipeline.bindWriteAdapter(std::move(adapter));
    };

TYPED_TEST(
    PipelineAdapterReferenceTest, BorrowsImmovableAdaptersInBothDirections) {
  ExternalAdapterState reads;
  ExternalAdapterState writes;
  {
    ExternalAdapter readAdapter(reads, std::make_unique<int>(1));
    ExternalAdapter writeAdapter(writes, std::make_unique<int>(2));
    auto source = this->build();
    using Pipeline = std::remove_reference_t<decltype(*source.operator->())>;
    static_assert(!AcceptsTemporaryReadAdapter<Pipeline, ExternalAdapter>);
    static_assert(!AcceptsTemporaryWriteAdapter<Pipeline, ExternalAdapter>);
    static_assert(!AcceptsTemporaryReadAdapter<PipelineRef, ExternalAdapter>);
    static_assert(!AcceptsTemporaryWriteAdapter<PipelineRef, ExternalAdapter>);
    EXPECT_EQ(source->fireRead(TypeErasedBox{}), Result::Error);
    EXPECT_EQ(source->fireWrite(TypeErasedBox{}), Result::Error);
    ASSERT_TRUE(source->template adaptRead<ExternalAdapter>(readAdapter));
    ASSERT_TRUE(source->template adaptWrite<ExternalAdapter>(writeAdapter));
    source->activate();
    for (auto result : {Result::Success, Result::Backpressure, Result::Error}) {
      reads.result = result;
      writes.result = result;
      auto read = std::make_unique<int>(42);
      auto write = std::make_unique<int>(7);
      auto* readPtr = read.get();
      auto* writePtr = write.get();
      EXPECT_EQ(source->fireRead(erase_and_box(std::move(read))), result);
      EXPECT_EQ(source->fireWrite(erase_and_box(std::move(write))), result);
      EXPECT_EQ(reads.received.get(), readPtr);
      EXPECT_EQ(writes.received.get(), writePtr);
    }
    EXPECT_EQ(reads.constructed, 1);
    EXPECT_EQ(writes.constructed, 1);
    EXPECT_EQ(reads.calls, 3);
    EXPECT_EQ(writes.calls, 3);
    source->close();
    source.reset();
    EXPECT_EQ(reads.destroyed, 0);
    EXPECT_EQ(writes.destroyed, 0);
  }
  EXPECT_EQ(reads.destroyed, 1);
  EXPECT_EQ(writes.destroyed, 1);
}

TYPED_TEST(PipelineAdapterReferenceTest, AdaptsToSpecPipeline) {
  ExternalAdapterState reads;
  ExternalAdapterState writes;
  ExternalAdapter readAdapter(reads, std::make_unique<int>(1));
  ExternalAdapter writeAdapter(writes, std::make_unique<int>(2));
  auto destination = PipelineSpec()
                         .state(EmptyAdapterTaskState{})
                         .add<CountingDuplex>(counter_tag)
                         .build();
  ASSERT_TRUE(destination->adaptRead(readAdapter));
  ASSERT_TRUE(destination->adaptWrite(writeAdapter));
  InstanceForwardingAdapter forwarding{destination.ref()};
  auto source = this->build();
  ASSERT_TRUE(source->adaptRead(forwarding));
  ASSERT_TRUE(source->adaptWrite(forwarding));
  reads.result = Result::Backpressure;
  EXPECT_EQ(
      source->fireRead(erase_and_box(std::make_unique<int>(42))),
      Result::Backpressure);
  EXPECT_EQ(
      source->fireWrite(erase_and_box(std::make_unique<int>(7))),
      Result::Success);
  ASSERT_TRUE(reads.received);
  ASSERT_TRUE(writes.received);
  EXPECT_EQ(*reads.received, 42);
  EXPECT_EQ(*writes.received, 7);
}

TYPED_TEST(
    PipelineAdapterReferenceTest,
    DispatchUsesExternalAdapterAfterOwnerRelease) {
  ExternalAdapterState reads;
  ExternalAdapterState writes;
  {
    ExternalAdapter readAdapter(reads, std::make_unique<int>(1));
    ExternalAdapter writeAdapter(writes, std::make_unique<int>(2));
    auto source = this->build();
    auto ref = TypeParam::ref(source);
    ASSERT_TRUE(ref.adaptRead(readAdapter));
    ASSERT_TRUE(ref.adaptWrite(writeAdapter));
    auto guard = ref.guard();
    source.reset();
    EXPECT_EQ(
        ref.fireRead(erase_and_box(std::make_unique<int>(42))),
        Result::Success);
    EXPECT_EQ(
        ref.fireWrite(erase_and_box(std::make_unique<int>(7))),
        Result::Success);
    EXPECT_EQ(reads.calls, 1);
    EXPECT_EQ(writes.calls, 1);
    guard.reset();
    EXPECT_EQ(reads.destroyed, 0);
    EXPECT_EQ(writes.destroyed, 0);
  }
  EXPECT_EQ(reads.destroyed, 1);
  EXPECT_EQ(writes.destroyed, 1);
}

TYPED_TEST(PipelineAdapterReferenceTest, RejectsAndReplacesReferencesSafely) {
  ExternalAdapterState original;
  ExternalAdapterState candidate;
  ExternalAdapter originalAdapter(original, std::make_unique<int>(1));
  ExternalAdapter candidateAdapter(candidate, std::make_unique<int>(2));
  auto source = this->build();
  auto ref = TypeParam::ref(source);
  ASSERT_TRUE(ref.adaptRead(originalAdapter));
  ASSERT_TRUE(ref.adaptWrite(originalAdapter));
  auto guard = ref.guard();
  EXPECT_FALSE(ref.adaptRead(candidateAdapter));
  EXPECT_FALSE(ref.adaptWrite(candidateAdapter));
  EXPECT_EQ(
      ref.fireRead(erase_and_box(std::make_unique<int>(3))), Result::Success);
  EXPECT_EQ(
      ref.fireWrite(erase_and_box(std::make_unique<int>(4))), Result::Success);
  EXPECT_EQ(original.calls, 2);
  EXPECT_EQ(candidate.calls, 0);
  guard.reset();
  ASSERT_TRUE(ref.adaptRead(candidateAdapter));
  ASSERT_TRUE(ref.adaptWrite(candidateAdapter));
  source->activate();
  EXPECT_FALSE(ref.adaptRead(originalAdapter));
  EXPECT_FALSE(ref.adaptWrite(originalAdapter));
  EXPECT_EQ(
      ref.fireRead(erase_and_box(std::make_unique<int>(5))), Result::Success);
  EXPECT_EQ(
      ref.fireWrite(erase_and_box(std::make_unique<int>(6))), Result::Success);
  EXPECT_EQ(candidate.calls, 2);
  EXPECT_EQ(original.calls, 2);
  source->close();
  EXPECT_FALSE(ref.adaptRead(originalAdapter));
  EXPECT_FALSE(ref.adaptWrite(originalAdapter));
  EXPECT_EQ(ref.fireRead(TypeErasedBox{}), Result::Error);
  EXPECT_EQ(ref.fireWrite(TypeErasedBox{}), Result::Error);
  source.reset();
  EXPECT_EQ(original.destroyed, 0);
  EXPECT_EQ(candidate.destroyed, 0);
}

template <typename Owner, bool kCounted = false>
struct ReleasingExternalAdapter
    : CountBase<ReleasingExternalAdapter<Owner, kCounted>, kCounted> {
  ReleasingExternalAdapter(Owner& owner, ExternalAdapterState& state) noexcept
      : owner(owner), state(state) {}
  ~ReleasingExternalAdapter() { ++state.destroyed; }
  Result adaptRead(TypeErasedBox&&) noexcept {
    owner.reset();
    EXPECT_EQ(state.destroyed, 0);
    ++state.calls;
    return Result::Backpressure;
  }

  Owner& owner;
  ExternalAdapterState& state;
};

TYPED_TEST(
    PipelineAdapterReferenceTest, AdapterSurvivesOwnerReleaseInDispatch) {
  ExternalAdapterState state;
  auto source = this->build();
  {
    ReleasingExternalAdapter<decltype(source)> adapter{source, state};
    ASSERT_TRUE(source->adaptRead(adapter));
    auto ref = TypeParam::ref(source);
    EXPECT_EQ(ref.fireRead(TypeErasedBox{}), Result::Backpressure);
    EXPECT_FALSE(source);
    EXPECT_EQ(state.calls, 1);
    EXPECT_EQ(state.destroyed, 0);
  }
  EXPECT_EQ(state.destroyed, 1);
}

struct BidirectionalAdapter {
  PipelineRef source;
  PipelineRef destination;
  int reads{0};
  int writes{0};

  Result adaptRead(TypeErasedBox&& message) noexcept {
    ++reads;
    return destination.fireRead(std::move(message));
  }
  Result adaptWrite(TypeErasedBox&& message) noexcept {
    ++writes;
    return source.fireWrite(std::move(message));
  }
};

TYPED_TEST(
    PipelineAdapterReferenceTest, OneExternalAdapterConnectsBothDirections) {
  ExternalAdapterState requests;
  ExternalAdapterState replies;
  ExternalAdapter requestSink(requests, std::make_unique<int>(1));
  ExternalAdapter replySink(replies, std::make_unique<int>(2));
  auto destination = PipelineSpec()
                         .state(EmptyAdapterTaskState{})
                         .add<CountingDuplex>(counter_tag)
                         .build();
  auto source = this->build();
  auto sourceRef = TypeParam::ref(source);
  BidirectionalAdapter adapter{sourceRef, destination.ref()};
  ASSERT_TRUE(sourceRef.adaptRead(adapter));
  ASSERT_TRUE(destination->adaptWrite(adapter));
  ASSERT_TRUE(destination->adaptRead(requestSink));
  ASSERT_TRUE(sourceRef.adaptWrite(replySink));
  source->activate();
  destination->activate();
  requests.result = Result::Backpressure;
  replies.result = Result::Backpressure;
  auto request = std::make_unique<int>(42);
  auto reply = std::make_unique<int>(7);
  auto* requestPtr = request.get();
  auto* replyPtr = reply.get();
  EXPECT_EQ(
      sourceRef.fireRead(erase_and_box(std::move(request))),
      Result::Backpressure);
  EXPECT_EQ(
      destination->fireWrite(erase_and_box(std::move(reply))),
      Result::Backpressure);
  EXPECT_EQ(adapter.reads, 1);
  EXPECT_EQ(adapter.writes, 1);
  EXPECT_EQ(requests.received.get(), requestPtr);
  EXPECT_EQ(replies.received.get(), replyPtr);
  source.reset();
  destination.reset();
}

TYPED_TEST(
    PipelineAdapterReferenceTest, OwnsAdaptersThroughGuardedDestruction) {
  ExternalAdapterState reads;
  ExternalAdapterState writes;
  auto source = this->build();
  auto ref = TypeParam::ref(source);
  ASSERT_TRUE(source->template adaptRead<CountedExternalAdapter>(
      makeIntrusive<CountedExternalAdapter>(reads, std::make_unique<int>(1))));
  ASSERT_TRUE(ref.adaptWrite(
      makeIntrusive<CountedExternalAdapter>(writes, std::make_unique<int>(2))));
  auto guard = ref.guard();
  source.reset();
  for (auto result : {Result::Success, Result::Backpressure, Result::Error}) {
    reads.result = result;
    writes.result = result;
    auto read = std::make_unique<int>(42);
    auto write = std::make_unique<int>(7);
    auto* readPtr = read.get();
    auto* writePtr = write.get();
    EXPECT_EQ(ref.fireRead(erase_and_box(std::move(read))), result);
    EXPECT_EQ(ref.fireWrite(erase_and_box(std::move(write))), result);
    EXPECT_EQ(reads.received.get(), readPtr);
    EXPECT_EQ(writes.received.get(), writePtr);
  }
  ref.close();
  EXPECT_EQ(reads.destroyed, 0);
  EXPECT_EQ(writes.destroyed, 0);
  guard.reset();
  EXPECT_EQ(reads.constructed, 1);
  EXPECT_EQ(writes.constructed, 1);
  EXPECT_EQ(reads.destroyed, 1);
  EXPECT_EQ(writes.destroyed, 1);
}

TYPED_TEST(PipelineAdapterReferenceTest, RejectsOwnedCandidatesSafely) {
  ExternalAdapterState original;
  ExternalAdapterState candidate;
  auto source = this->build();
  auto ref = TypeParam::ref(source);
  ASSERT_TRUE(ref.adaptRead(
      makeIntrusive<CountedExternalAdapter>(
          original, std::make_unique<int>(1))));
  ASSERT_TRUE(source->adaptWrite(
      makeIntrusive<CountedExternalAdapter>(
          original, std::make_unique<int>(2))));
  EXPECT_FALSE(ref.adaptRead(IntrusivePtr<CountedExternalAdapter>()));
  EXPECT_FALSE(source->adaptWrite(IntrusivePtr<CountedExternalAdapter>()));
  auto rejectCandidates = [&] {
    EXPECT_FALSE(source->adaptRead(
        makeIntrusive<CountedExternalAdapter>(
            candidate, std::make_unique<int>(3))));
    EXPECT_FALSE(ref.adaptWrite(
        makeIntrusive<CountedExternalAdapter>(
            candidate, std::make_unique<int>(4))));
  };
  auto guard = ref.guard();
  rejectCandidates();
  EXPECT_EQ(candidate.destroyed, 2);
  guard.reset();
  ref.activate();
  rejectCandidates();
  EXPECT_EQ(candidate.destroyed, 4);
  EXPECT_EQ(
      ref.fireRead(erase_and_box(std::make_unique<int>(5))), Result::Success);
  EXPECT_EQ(
      ref.fireWrite(erase_and_box(std::make_unique<int>(6))), Result::Success);
  EXPECT_EQ(original.calls, 2);
  EXPECT_EQ(candidate.calls, 0);
  ref.close();
  rejectCandidates();
  EXPECT_EQ(candidate.destroyed, 6);
  EXPECT_EQ(original.destroyed, 0);
  source.reset();
  EXPECT_EQ(original.destroyed, 2);
}

TYPED_TEST(PipelineAdapterReferenceTest, PtrKeepsAReplacedAdapterAlive) {
  ExternalAdapterState original;
  ExternalAdapterState replacement;
  auto source = this->build();
  auto ref = TypeParam::ref(source);
  auto kept = makeIntrusive<CountedExternalAdapter>(original, nullptr);
  ASSERT_TRUE(ref.adaptRead(kept));

  ASSERT_TRUE(ref.adaptRead(
      makeIntrusive<CountedExternalAdapter>(replacement, nullptr)));
  const int destroyedWhileKept = original.destroyed;
  kept.reset();

  EXPECT_THAT(
      std::tuple(destroyedWhileKept, original.destroyed, replacement.destroyed),
      Eq(std::tuple(0, 1, 0)));
}

TYPED_TEST(PipelineAdapterReferenceTest, ReplacesOwnedAndBorrowedAdapters) {
  ExternalAdapterState original;
  ExternalAdapterState replacement;
  ExternalAdapterState borrowed;
  ExternalAdapter adapter(borrowed, std::make_unique<int>(1));
  auto source = this->build();
  auto ref = TypeParam::ref(source);
  ASSERT_TRUE(source->adaptRead(
      makeIntrusive<CountedExternalAdapter>(
          original, std::make_unique<int>(2))));
  ASSERT_TRUE(ref.adaptWrite(
      makeIntrusive<CountedExternalAdapter>(
          original, std::make_unique<int>(3))));
  ASSERT_TRUE(ref.adaptRead(adapter));
  EXPECT_EQ(original.destroyed, 1);
  EXPECT_EQ(
      ref.fireRead(erase_and_box(std::make_unique<int>(4))), Result::Success);
  EXPECT_EQ(borrowed.calls, 1);
  ASSERT_TRUE(ref.adaptRead(
      makeIntrusive<CountedExternalAdapter>(
          replacement, std::make_unique<int>(5))));
  ASSERT_TRUE(source->adaptWrite(
      makeIntrusive<CountedExternalAdapter>(
          replacement, std::make_unique<int>(6))));
  EXPECT_EQ(original.destroyed, 2);
  EXPECT_EQ(borrowed.destroyed, 0);
  EXPECT_EQ(
      ref.fireRead(erase_and_box(std::make_unique<int>(7))), Result::Success);
  EXPECT_EQ(
      ref.fireWrite(erase_and_box(std::make_unique<int>(8))), Result::Success);
  EXPECT_EQ(replacement.calls, 2);
  source.reset();
  EXPECT_EQ(replacement.destroyed, 2);
  EXPECT_EQ(borrowed.destroyed, 0);
}

TYPED_TEST(
    PipelineAdapterReferenceTest, OwnedAdapterSurvivesOwnerReleaseInDispatch) {
  ExternalAdapterState state;
  auto source = this->build();
  using Adapter = ReleasingExternalAdapter<decltype(source), true>;
  ASSERT_TRUE(source->adaptRead(makeIntrusive<Adapter>(source, state)));
  auto ref = TypeParam::ref(source);
  EXPECT_EQ(ref.fireRead(TypeErasedBox{}), Result::Backpressure);
  EXPECT_FALSE(source);
  EXPECT_EQ(state.calls, 1);
  EXPECT_EQ(state.destroyed, 1);
}

template <typename Owner>
struct ReleasingAdapterDestructor
    : IntrusiveRefCounter<ReleasingAdapterDestructor<Owner>> {
  ReleasingAdapterDestructor(Owner& owner, ExternalAdapterState& state) noexcept
      : owner(owner), state(state) {}
  ~ReleasingAdapterDestructor() {
    owner.reset();
    ++state.destroyed;
  }
  Result adaptRead(TypeErasedBox&&) noexcept { return Result::Error; }

  Owner& owner;
  ExternalAdapterState& state;
};

TYPED_TEST(
    PipelineAdapterReferenceTest, ReplacementGuardsAgainstDestructorReentry) {
  ExternalAdapterState original;
  ExternalAdapterState replacement;
  auto source = this->build();
  using Adapter = ReleasingAdapterDestructor<decltype(source)>;
  ASSERT_TRUE(source->adaptRead(makeIntrusive<Adapter>(source, original)));
  auto ref = TypeParam::ref(source);
  EXPECT_TRUE(ref.adaptRead(
      makeIntrusive<CountedExternalAdapter>(
          replacement, std::make_unique<int>(1))));
  EXPECT_FALSE(source);
  EXPECT_EQ(original.destroyed, 1);
  EXPECT_EQ(replacement.destroyed, 1);
}

struct OwnedBidirectionalAdapter
    : IntrusiveRefCounter<OwnedBidirectionalAdapter> {
  explicit OwnedBidirectionalAdapter(
      PipelineRef source, PipelineRef destination, int& destroyed)
      : inner{source, destination}, destroyed(&destroyed) {}
  ~OwnedBidirectionalAdapter() { ++*destroyed; }

  Result adaptRead(TypeErasedBox&& message) noexcept {
    return inner.adaptRead(std::move(message));
  }
  Result adaptWrite(TypeErasedBox&& message) noexcept {
    return inner.adaptWrite(std::move(message));
  }

  BidirectionalAdapter inner;
  int* destroyed;
};

TYPED_TEST(
    PipelineAdapterReferenceTest,
    OnePipelineOwnsAdapterAndAnotherBorrowsItsMember) {
  ExternalAdapterState requests;
  ExternalAdapterState replies;
  ExternalAdapter requestSink(requests, std::make_unique<int>(1));
  ExternalAdapter replySink(replies, std::make_unique<int>(2));
  auto destination = PipelineSpec()
                         .state(EmptyAdapterTaskState{})
                         .add<CountingDuplex>(counter_tag)
                         .build();
  auto source = this->build();
  auto sourceRef = TypeParam::ref(source);
  int destroyed{0};
  auto adapter = makeIntrusive<OwnedBidirectionalAdapter>(
      sourceRef, destination.ref(), destroyed);

  // The source borrows a member of the adapter, which has no count.
  BidirectionalAdapter* const borrowed = &adapter->inner;
  ASSERT_TRUE(destination->adaptWrite(std::move(adapter)));
  ASSERT_TRUE(sourceRef.adaptRead(*borrowed));
  ASSERT_TRUE(destination->adaptRead(requestSink));
  ASSERT_TRUE(sourceRef.adaptWrite(replySink));
  EXPECT_EQ(
      sourceRef.fireRead(erase_and_box(std::make_unique<int>(42))),
      Result::Success);
  EXPECT_EQ(
      destination->fireWrite(erase_and_box(std::make_unique<int>(7))),
      Result::Success);
  EXPECT_EQ(borrowed->reads, 1);
  EXPECT_EQ(borrowed->writes, 1);
  ASSERT_TRUE(requests.received);
  ASSERT_TRUE(replies.received);
  EXPECT_EQ(*requests.received, 42);
  EXPECT_EQ(*replies.received, 7);
  auto guard = destination->guard();
  source.reset();
  destination.reset();
  EXPECT_EQ(destroyed, 0);
  guard.reset();
  EXPECT_EQ(destroyed, 1);
}

TEST(StaticPipelineBindTest, UnboundPipelineRejectsAndDestroysOwnedAdapter) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  ForwardingStaticHead head;
  ForwardingStaticTail tail;
  auto pipeline =
      StaticPipelineBuilder<ForwardingStaticHead, ForwardingStaticTail>(
          EvbExecutionDomain(evb))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  ExternalAdapterState state;
  PipelineRef ref(*pipeline);
  EXPECT_FALSE(ref.adaptRead(
      makeIntrusive<CountedExternalAdapter>(state, std::make_unique<int>(1))));
  EXPECT_FALSE(ref.adaptWrite(
      makeIntrusive<CountedExternalAdapter>(state, std::make_unique<int>(2))));
  EXPECT_EQ(state.destroyed, 2);
}

struct AdapterLifetimeHead : ForwardingStaticHead {
  explicit AdapterLifetimeHead(ExternalAdapterState* state) : state(state) {}
  ~AdapterLifetimeHead() { EXPECT_EQ(state->destroyed, 0); }
  ExternalAdapterState* state;
};

struct AdapterLifetimeTail : ForwardingStaticTail {
  explicit AdapterLifetimeTail(ExternalAdapterState* state) : state(state) {}
  ~AdapterLifetimeTail() { EXPECT_EQ(state->destroyed, 0); }
  ExternalAdapterState* state;
};

struct AdapterLifetimeAllocator : SimpleBufferAllocator {
  explicit AdapterLifetimeAllocator(ExternalAdapterState* state)
      : state(state) {}
  ~AdapterLifetimeAllocator() { EXPECT_EQ(state->destroyed, 2); }
  ExternalAdapterState* state;
};

TEST(
    StaticPipelineBindTest,
    OwnedEndpointsOutliveDispatchAndAdaptersOutliveEndpoints) {
  folly::EventBase evb;
  ExternalAdapterState state;
  auto pipeline = StaticPipelineBuilder<
                      AdapterLifetimeHead,
                      AdapterLifetimeTail,
                      AdapterLifetimeAllocator>(EvbExecutionDomain(evb))
                      .withBinding()
                      .emplaceHead(&state)
                      .emplaceTail(&state)
                      .emplaceAllocator(&state)
                      .build();
  ASSERT_TRUE(pipeline->adaptRead(
      makeIntrusive<CountedExternalAdapter>(state, std::make_unique<int>(1))));
  ASSERT_TRUE(pipeline->adaptWrite(
      makeIntrusive<CountedExternalAdapter>(state, std::make_unique<int>(2))));
  pipeline.reset();
  EXPECT_EQ(state.destroyed, 2);
}

struct AdapterSignal : EventTag<> {};
struct AdapterPayload : EventTag<int> {};
struct UnsubscribedAdapterSignal : EventTag<> {};

struct AdapterNotifications {
  int added{0};
  int removed{0};
  int active{0};
  int inactive{0};
  int signals{0};
  int readReady{0};
  int writeReady{0};
  int exceptions{0};
  const int* payload{nullptr};
};

struct EventAdapter {
  using SubscribedEvents = Events<AdapterSignal, AdapterPayload>;
  AdapterNotifications& state;

  Result adaptRead(TypeErasedBox&&) noexcept { return Result::Backpressure; }
  Result adaptWrite(TypeErasedBox&&) noexcept { return Result::Success; }
  void handlerAdded() noexcept { ++state.added; }
  void handlerRemoved() noexcept { ++state.removed; }
  void onPipelineActive() noexcept { ++state.active; }
  void onPipelineInactive() noexcept { ++state.inactive; }
  void onReadReady() noexcept { ++state.readReady; }
  void onWriteReady() noexcept { ++state.writeReady; }
  void onException(folly::exception_wrapper&&) noexcept { ++state.exceptions; }

  template <typename E>
    requires std::same_as<E, AdapterSignal>
  void on() noexcept {
    ++state.signals;
  }

  template <typename E>
    requires std::same_as<E, AdapterPayload>
  void on(const int& payload) noexcept {
    state.payload = &payload;
  }
};

TYPED_TEST(
    PipelineAdapterReferenceTest, SharesContextFreeEventsAcrossPipelines) {
  AdapterNotifications state;
  EventAdapter adapter{state};
  auto first = this->build();
  auto second = this->build();
  auto firstRef = TypeParam::ref(first);
  auto secondRef = TypeParam::ref(second);
  ASSERT_TRUE(firstRef.adaptRead(adapter));
  ASSERT_TRUE(secondRef.adaptWrite(adapter));
  auto publisher =
      secondRef.template bindEvents<EventAdapter::SubscribedEvents>();
  if constexpr (std::same_as<TypeParam, StaticAdapterSource>) {
    first->template fireEvent<AdapterSignal>();
  } else {
    auto events = TypeParam::ref(first)
                      .template bindEvents<EventAdapter::SubscribedEvents>();
    events.template fire<AdapterSignal>();
  }
  publisher.template fire<AdapterSignal>();
  EXPECT_EQ(state.signals, 2);
  int payload = 42;
  publisher.template fire<AdapterPayload>(payload);
  EXPECT_EQ(state.payload, &payload);
  auto otherEvents =
      firstRef.template bindEvents<Events<UnsubscribedAdapterSignal>>();
  otherEvents.template fire<UnsubscribedAdapterSignal>();
  EXPECT_EQ(state.signals, 2);
  first->activate();
  second->activate();
  EXPECT_EQ(state.added, 2);
  EXPECT_EQ(state.active, 2);
  first->close();
  second->close();
  publisher.template fire<AdapterSignal>();
  EXPECT_EQ(state.signals, 2);
  EXPECT_EQ(state.inactive, 2);
  EXPECT_EQ(state.removed, 2);
}

TYPED_TEST(PipelineAdapterReferenceTest, DuplexBindingNotifiesOncePerPipeline) {
  AdapterNotifications state;
  EventAdapter adapter{state};
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  ASSERT_TRUE(ref.adaptRead(adapter));
  ASSERT_TRUE(ref.adaptWrite(adapter));
  ASSERT_TRUE(ref.adaptRead(adapter));
  EXPECT_EQ(state.added, 1);
  pipeline->activate();
  if constexpr (std::same_as<TypeParam, StaticAdapterSource>) {
    pipeline->template fireEvent<AdapterSignal>();
  } else {
    auto events = TypeParam::ref(pipeline)
                      .template bindEvents<EventAdapter::SubscribedEvents>();
    events.template fire<AdapterSignal>();
  }
  pipeline->onReadReady();
  pipeline->onWriteReady();
  EXPECT_EQ(state.active, 1);
  EXPECT_EQ(state.signals, 1);
  EXPECT_EQ(state.readReady, 1);
  EXPECT_EQ(state.writeReady, 1);
  pipeline->close();
  pipeline.reset();
  EXPECT_EQ(state.inactive, 1);
  EXPECT_EQ(state.removed, 1);
}

struct PartialHookAdapter {
  AdapterNotifications& state;
  Result adaptRead(TypeErasedBox&&) noexcept { return Result::Backpressure; }
  Result adaptWrite(TypeErasedBox&&) noexcept { return Result::Success; }
  void handlerAdded() noexcept { ++state.added; }
  void onReadReady() noexcept { ++state.readReady; }
};

void exercisePartialHooks(PipelineRef pipeline, AdapterNotifications& state) {
  pipeline.activate();
  EXPECT_EQ(pipeline.fireRead(TypeErasedBox{}), Result::Backpressure);
  EXPECT_EQ(pipeline.fireWrite(TypeErasedBox{}), Result::Success);
  pipeline.onReadReady();
  pipeline.onWriteReady();
  pipeline.deactivate();
  pipeline.close();
  EXPECT_EQ(state.added, 1);
  EXPECT_EQ(state.readReady, 1);
  EXPECT_EQ(state.writeReady, 0);
  EXPECT_EQ(state.active, 0);
  EXPECT_EQ(state.inactive, 0);
  EXPECT_EQ(state.removed, 0);
}

TYPED_TEST(PipelineAdapterReferenceTest, BorrowedAdapterHasPartialHooks) {
  AdapterNotifications state;
  PartialHookAdapter adapter{state};
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  ASSERT_TRUE(ref.adaptRead(adapter));
  ASSERT_TRUE(ref.adaptWrite(adapter));
  exercisePartialHooks(ref, state);
}

struct OwnedPartialHookAdapter : IntrusiveRefCounter<OwnedPartialHookAdapter> {
  OwnedPartialHookAdapter(AdapterNotifications& state, int& destroyed) noexcept
      : inner{state}, destroyed(destroyed) {}
  ~OwnedPartialHookAdapter() { ++destroyed; }

  Result adaptRead(TypeErasedBox&& message) noexcept {
    return inner.adaptRead(std::move(message));
  }
  Result adaptWrite(TypeErasedBox&& message) noexcept {
    return inner.adaptWrite(std::move(message));
  }
  void handlerAdded() noexcept { inner.handlerAdded(); }
  void onReadReady() noexcept { inner.onReadReady(); }

  PartialHookAdapter inner;
  int& destroyed;
};

TYPED_TEST(PipelineAdapterReferenceTest, OwnedAdapterHasPartialHooks) {
  AdapterNotifications state;
  int destroyed = 0;
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  auto adapter = makeIntrusive<OwnedPartialHookAdapter>(state, destroyed);
  ASSERT_TRUE(ref.adaptRead(adapter));
  ASSERT_TRUE(ref.adaptWrite(std::move(adapter)));
  exercisePartialHooks(ref, state);
  EXPECT_EQ(destroyed, 0);
  pipeline.reset();
  EXPECT_EQ(destroyed, 1);
}

// The read side owns a counted object, and the write side borrows a member of
// it, which has no count. They are two objects, so each gets its own
// handlerAdded().
TYPED_TEST(
    PipelineAdapterReferenceTest,
    OwnedObjectAndItsBorrowedMemberAreTwoObjects) {
  AdapterNotifications state;
  int destroyed = 0;
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  auto adapter = makeIntrusive<OwnedPartialHookAdapter>(state, destroyed);
  PartialHookAdapter& member = adapter->inner;

  ASSERT_TRUE(ref.adaptRead(std::move(adapter)));
  ASSERT_TRUE(ref.adaptWrite(member));

  EXPECT_THAT(state.added, Eq(2));
}

template <typename Owner>
struct ReleasingActiveAdapter
    : IntrusiveRefCounter<ReleasingActiveAdapter<Owner>> {
  ReleasingActiveAdapter(Owner& owner, std::vector<int>& order) noexcept
      : owner(owner), order(order) {}
  Result adaptRead(TypeErasedBox&&) noexcept { return Result::Success; }
  void onPipelineActive() noexcept {
    order.push_back(1);
    owner.reset();
    order.push_back(2);
  }
  void onPipelineInactive() noexcept { order.push_back(3); }
  void handlerRemoved() noexcept { order.push_back(4); }
  ~ReleasingActiveAdapter() { order.push_back(5); }

  Owner& owner;
  std::vector<int>& order;
};

TYPED_TEST(PipelineAdapterReferenceTest, OwnedActiveHookSurvivesOwnerRelease) {
  std::vector<int> order;
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  using Adapter = ReleasingActiveAdapter<decltype(pipeline)>;
  ASSERT_TRUE(ref.adaptRead(makeIntrusive<Adapter>(pipeline, order)));
  ref.activate();
  EXPECT_FALSE(pipeline);
  EXPECT_EQ(order, (std::vector<int>{1, 2, 3, 4, 5}));
}

TYPED_TEST(PipelineAdapterReferenceTest, ReplacementKeepsOtherSideSubscribed) {
  AdapterNotifications originalState;
  AdapterNotifications replacementState;
  EventAdapter original{originalState};
  EventAdapter replacement{replacementState};
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  ASSERT_TRUE(ref.adaptRead(original));
  ASSERT_TRUE(ref.adaptWrite(original));
  ASSERT_TRUE(ref.adaptRead(replacement));
  EXPECT_EQ(originalState.removed, 0);
  EXPECT_EQ(replacementState.added, 1);
  if constexpr (std::same_as<TypeParam, StaticAdapterSource>) {
    pipeline->template fireEvent<AdapterSignal>();
  } else {
    auto events = TypeParam::ref(pipeline)
                      .template bindEvents<EventAdapter::SubscribedEvents>();
    events.template fire<AdapterSignal>();
  }
  EXPECT_EQ(originalState.signals, 1);
  EXPECT_EQ(replacementState.signals, 1);
  ASSERT_TRUE(ref.adaptWrite(replacement));
  EXPECT_EQ(originalState.removed, 1);
  EXPECT_EQ(replacementState.added, 1);
  if constexpr (std::same_as<TypeParam, StaticAdapterSource>) {
    pipeline->template fireEvent<AdapterSignal>();
  } else {
    auto events = TypeParam::ref(pipeline)
                      .template bindEvents<EventAdapter::SubscribedEvents>();
    events.template fire<AdapterSignal>();
  }
  EXPECT_EQ(originalState.signals, 1);
  EXPECT_EQ(replacementState.signals, 2);
  pipeline->activate();
  EXPECT_FALSE(ref.adaptRead(original));
  EXPECT_EQ(originalState.added, 1);
  pipeline->close();
  EXPECT_EQ(replacementState.removed, 1);
}

template <typename Owner>
struct ReleasingEventAdapter
    : IntrusiveRefCounter<ReleasingEventAdapter<Owner>> {
  using SubscribedEvents = Events<AdapterSignal>;
  ReleasingEventAdapter(Owner& owner, std::vector<int>& order) noexcept
      : owner(owner), order(order) {}
  Result adaptRead(TypeErasedBox&&) noexcept { return Result::Success; }
  template <typename E>
  void on() noexcept {
    order.push_back(1);
    owner.reset();
    order.push_back(2);
  }
  void handlerRemoved() noexcept { order.push_back(3); }
  ~ReleasingEventAdapter() { order.push_back(4); }

  Owner& owner;
  std::vector<int>& order;
};

TYPED_TEST(PipelineAdapterReferenceTest, OwnedSubscriberSurvivesOwnerRelease) {
  std::vector<int> order;
  auto pipeline = this->build();
  using Adapter = ReleasingEventAdapter<decltype(pipeline)>;
  ASSERT_TRUE(pipeline->adaptRead(makeIntrusive<Adapter>(pipeline, order)));
  if constexpr (std::same_as<TypeParam, StaticAdapterSource>) {
    pipeline->template fireEvent<AdapterSignal>();
  } else {
    auto events = TypeParam::ref(pipeline)
                      .template bindEvents<EventAdapter::SubscribedEvents>();
    events.template fire<AdapterSignal>();
  }
  EXPECT_FALSE(pipeline);
  EXPECT_EQ(order, (std::vector<int>{1, 2, 3, 4}));
}

struct ClosingRemovalAdapter : EventAdapter {
  PipelineRef pipeline;
  void handlerRemoved() noexcept {
    EventAdapter::handlerRemoved();
    pipeline.close();
  }
};

TYPED_TEST(
    PipelineAdapterReferenceTest, RemovalCanCloseBeforeReplacementAttaches) {
  AdapterNotifications originalState;
  AdapterNotifications candidateState;
  auto pipeline = this->build();
  auto ref = TypeParam::ref(pipeline);
  ClosingRemovalAdapter original{{originalState}, ref};
  EventAdapter candidate{candidateState};
  ASSERT_TRUE(ref.adaptRead(original));
  EXPECT_FALSE(ref.adaptRead(candidate));
  EXPECT_EQ(originalState.removed, 1);
  EXPECT_EQ(candidateState.added, 0);
  EXPECT_EQ(candidateState.removed, 0);
  EXPECT_EQ(ref.fireRead(TypeErasedBox{}), Result::Error);
}

struct PublishingAdapter {
  using SubscribedEvents = Events<AdapterSignal>;
  using PublishedEvents = Events<AdapterPayload>;
  PipelineEventPublisherRef<PublishedEvents> destination;
  int payload{42};
  Result adaptRead(TypeErasedBox&&) noexcept { return Result::Success; }
  template <typename E>
  void on() noexcept {
    destination.fire<AdapterPayload>(payload);
  }
};

TYPED_TEST(
    PipelineAdapterReferenceTest, AdapterChoosesDestinationForPublication) {
  AdapterNotifications sourceState;
  AdapterNotifications destinationState;
  EventAdapter sourceSink{sourceState};
  EventAdapter destinationSink{destinationState};
  auto source = this->build();
  auto destination = this->build();
  auto sourceRef = TypeParam::ref(source);
  auto destinationRef = TypeParam::ref(destination);
  PublishingAdapter bridge{
      destinationRef.template bindEvents<Events<AdapterPayload>>()};
  ASSERT_TRUE(sourceRef.adaptRead(bridge));
  ASSERT_TRUE(sourceRef.adaptWrite(sourceSink));
  ASSERT_TRUE(destinationRef.adaptRead(destinationSink));
  auto publisher = sourceRef.template bindEvents<Events<AdapterSignal>>();
  publisher.template fire<AdapterSignal>();
  EXPECT_EQ(sourceState.signals, 1);
  EXPECT_EQ(sourceState.payload, nullptr);
  EXPECT_EQ(destinationState.signals, 0);
  EXPECT_EQ(destinationState.payload, &bridge.payload);
}

TEST(StaticPipelineBindTest, ExternalAdaptersReplaceBothTypedEndpoints) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  AdapterNotifications state;
  EventAdapter adapter{state};
  auto pipeline = StaticPipelineBuilder<NoPipelineEndpoint, NoPipelineEndpoint>(
                      EvbExecutionDomain(evb))
                      .withBinding()
                      .setAllocator(&allocator)
                      .addNextDuplex<CountingDuplex>(counter_tag)
                      .build();
  auto ref = PipelineRef(*pipeline);
  EXPECT_EQ(ref.fireRead(TypeErasedBox{}), Result::Error);
  EXPECT_EQ(ref.fireWrite(TypeErasedBox{}), Result::Error);
  ASSERT_TRUE(ref.adaptRead(adapter));
  ASSERT_TRUE(ref.adaptWrite(adapter));
  pipeline->activate();
  EXPECT_EQ(ref.fireRead(TypeErasedBox{}), Result::Backpressure);
  EXPECT_EQ(ref.fireWrite(TypeErasedBox{}), Result::Success);
  EXPECT_EQ(pipeline->handler(counter_tag).readCount(), 2);
  ref.fireException(folly::exception_wrapper{});
  pipeline->onReadReady();
  pipeline->onWriteReady();
  EXPECT_EQ(state.exceptions, 1);
  EXPECT_EQ(state.readReady, 1);
  EXPECT_EQ(state.writeReady, 1);
  pipeline->close();
  EXPECT_EQ(state.active, 1);
  EXPECT_EQ(state.inactive, 1);
  EXPECT_EQ(state.removed, 1);
}

TEST(StaticPipelineBindTest, ExternalTailKeepsTypedTransportEndpoint) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  PlainStaticHead head;
  AdapterNotifications state;
  EventAdapter adapter{state};
  auto pipeline = StaticPipelineBuilder<PlainStaticHead, NoPipelineEndpoint>(
                      EvbExecutionDomain(evb))
                      .withBinding()
                      .setHead(&head)
                      .setAllocator(&allocator)
                      .build();
  ASSERT_TRUE(pipeline->adaptRead(adapter));
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{}), Result::Backpressure);
  EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{}), Result::Success);
  pipeline->fireException(folly::exception_wrapper{});
  EXPECT_EQ(state.exceptions, 1);
  pipeline->close();
  EXPECT_EQ(state.removed, 1);
}

// A counted adapter in the execution domain of PeerForwardingAdapter.
struct CountedPeerForwardingAdapter
    : IntrusiveRefCounter<CountedPeerForwardingAdapter> {
  Result adaptRead(TypeErasedBox&& msg) noexcept {
    return inner.adaptRead(std::move(msg));
  }
  Result adaptWrite(TypeErasedBox&& msg) noexcept {
    return inner.adaptWrite(std::move(msg));
  }

  PeerForwardingAdapter inner;
};

TEST(StaticPipelineBindTest, RestrictedAdaptersRequireTypedMatchingDomains) {
  folly::EventBase eventBase;
  auto native = StaticPipelineBuilder<NoPipelineEndpoint, NoPipelineEndpoint>(
                    EvbExecutionDomain(eventBase))
                    .withBinding()
                    .emplaceAllocator()
                    .build();
  auto other = StaticPipelineBuilder<NoPipelineEndpoint, NoPipelineEndpoint>::
                   forExecutionDomain(PrivateEventBaseDomain(eventBase))
                       .withBinding()
                       .emplaceAllocator()
                       .build();
  using NativePipeline = std::remove_reference_t<decltype(*native)>;
  using OtherPipeline = std::remove_reference_t<decltype(*other)>;
  using NativeAdapter = DomainRestrictedAdapter<EvbExecutionDomain>;
  using CountedNativeAdapter =
      DomainRestrictedAdapter<EvbExecutionDomain, true>;
  using OtherAdapter = DomainRestrictedAdapter<PrivateEventBaseDomain>;
  using CountedOtherAdapter =
      DomainRestrictedAdapter<PrivateEventBaseDomain, true>;
  static_assert(AcceptsAdapterBindings<
                NativePipeline,
                NativeAdapter,
                CountedNativeAdapter>);
  static_assert(!AcceptsBorrowedReadAdapter<
                NativePipeline,
                const CountedConstCallAdapter>);
  static_assert(!AcceptsBorrowedWriteAdapter<
                NativePipeline,
                const CountedConstCallAdapter>);
  static_assert(
      !AcceptsBorrowedReadAdapter<NativePipeline, DerivedCountedAdapter>);
  static_assert(
      !AcceptsBorrowedWriteAdapter<NativePipeline, DerivedCountedAdapter>);
  static_assert(!AcceptsBorrowedReadAdapter<NativePipeline, TwoCountAdapter>);
  static_assert(!AcceptsBorrowedWriteAdapter<NativePipeline, TwoCountAdapter>);
  static_assert(
      AcceptsBorrowedReadAdapter<NativePipeline, const ConstCallAdapter>);
  static_assert(
      AcceptsAdapterBindings<OtherPipeline, OtherAdapter, CountedOtherAdapter>);
  static_assert(RejectsAdapterBindings<
                NativePipeline,
                OtherAdapter,
                CountedOtherAdapter>);
  static_assert(RejectsAdapterBindings<
                OtherPipeline,
                NativeAdapter,
                CountedNativeAdapter>);
  static_assert(
      RejectsAdapterBindings<PipelineRef, NativeAdapter, CountedNativeAdapter>);
  static_assert(
      RejectsAdapterBindings<PipelineRef, OtherAdapter, CountedOtherAdapter>);
  static_assert(AcceptsAdapterBindings<
                PipelineRef,
                PeerForwardingAdapter,
                CountedPeerForwardingAdapter>);
  static_assert(!AcceptsRawAdapterBindings<NativePipeline>);
  static_assert(!AcceptsRawAdapterBindings<OtherPipeline>);

  NativeAdapter nativeAdapter;
  OtherAdapter otherAdapter;
  ASSERT_TRUE(native->adaptRead(nativeAdapter));
  ASSERT_TRUE(other->adaptWrite(otherAdapter));
  EXPECT_EQ(native->fireRead(TypeErasedBox{}), Result::Success);
  EXPECT_EQ(other->fireWrite(TypeErasedBox{}), Result::Success);
  EXPECT_EQ(nativeAdapter.readCount, 1);
  EXPECT_EQ(otherAdapter.writeCount, 1);
  native->close();
  other->close();
}

} // namespace

TEST(StaticPipelineBindTest, ExternalReadAdapterForwardsBetweenTypedPipelines) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  PlainStaticHead sourceHead;
  ForwardingStaticTail sourceTail;
  PlainStaticHead peerHead;
  PlainStaticTail peerTail;
  auto peer = StaticPipelineBuilder<PlainStaticHead, PlainStaticTail>::
                  forExecutionDomain(PrivateEventBaseDomain(eventBase))
                      .setHead(&peerHead)
                      .setTail(&peerTail)
                      .setAllocator(&allocator)
                      .addNextDuplex<CountingDuplex>(counter_tag)
                      .build();
  PeerForwardingAdapter adapter{PipelineRef(*peer)};
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>::
                    forExecutionDomain(PrivateEventBaseDomain(eventBase))
                        .withBinding()
                        .setHead(&sourceHead)
                        .setTail(&sourceTail)
                        .setAllocator(&allocator)
                        .build();

  EXPECT_NE(&source->executionDomain(), &peer->executionDomain());
  EXPECT_EQ(source->executionDomain(), peer->executionDomain());
  ASSERT_TRUE(source->adaptRead(adapter));
  EXPECT_EQ(source->fireRead(erase_and_box(Ping{1})), Result::Success);
  EXPECT_EQ(peer->handler(counter_tag).readCount(), 1);
}

TEST(StaticPipelineBindTest, TypedRefsDistinguishDifferentDomains) {
  folly::EventBase sourceEventBase;
  folly::EventBase peerEventBase;
  SimpleBufferAllocator allocator;
  PlainStaticHead sourceHead;
  ForwardingStaticTail sourceTail;
  PlainStaticHead peerHead;
  PlainStaticTail peerTail;
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>::
                    forExecutionDomain(PrivateEventBaseDomain(sourceEventBase))
                        .setHead(&sourceHead)
                        .setTail(&sourceTail)
                        .setAllocator(&allocator)
                        .build();
  auto peer = StaticPipelineBuilder<PlainStaticHead, PlainStaticTail>::
                  forExecutionDomain(PrivateEventBaseDomain(peerEventBase))
                      .setHead(&peerHead)
                      .setTail(&peerTail)
                      .setAllocator(&allocator)
                      .build();
  PipelineRef sourceRef(*source);
  PipelineRef peerRef(*peer);
  EXPECT_NE(
      sourceRef.executionDomain<PrivateEventBaseDomain>(),
      peerRef.executionDomain<PrivateEventBaseDomain>());
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::test

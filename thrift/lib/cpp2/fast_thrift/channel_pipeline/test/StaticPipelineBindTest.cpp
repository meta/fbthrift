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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineBindTestAdapters.h>

#include <utility>

#include <folly/io/async/EventBase.h>
#include <folly/portability/GTest.h>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

class RecordingStaticTail : public PlainStaticTail {
 public:
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&& msg) noexcept {
    value_ = msg.get<Ping>().value;
    return Result::Success;
  }
  int value() const noexcept { return value_; }

 private:
  int value_{0};
};

struct OwnedPeerAdapter {
  PipelineOwner peer;
  Result adaptRead(TypeErasedBox&& msg) noexcept {
    return peer->fireRead(std::move(msg));
  }
};

struct DoublingReadAdapter {
  PipelineRef peer;
  Result adaptRead(TypeErasedBox&& msg) noexcept {
    return peer.fireRead(erase_and_box(Ping{msg.get<Ping>().value * 2}));
  }
};

struct DoublingWriteAdapter {
  PipelineRef peer;
  Result adaptWrite(TypeErasedBox&& msg) noexcept {
    return peer.fireWrite(erase_and_box(Ping{msg.get<Ping>().value * 2}));
  }
};

// Build a dynamic peer whose tail/head callbacks the tests inspect.
auto makePeer(
    folly::EventBase& evb,
    SimpleBufferAllocator& allocator,
    MockHeadHandler& head,
    MockTailHandler& tail) {
  return PipelineBuilder<MockHeadHandler, MockTailHandler>()
      .setExecutionDomain(EvbExecutionDomain(evb))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .build();
}

} // namespace

// A static pipeline whose tail propagates past itself with nothing bound has no
// downstream, so the past-tail read reports an error.
TEST(StaticPipelineBindTest, UnboundTailForwardReturnsError) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  PlainStaticHead head;
  ForwardingStaticTail tail;
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                    EvbExecutionDomain(evb))
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();

  EXPECT_EQ(source->fireRead(erase_and_box(Ping{1})), Result::Error);
  EXPECT_EQ(tail.onReadCount(), 1); // the tail still ran
}

// Once a peer is bound, the tail's past-tail read crosses into the peer, which
// delivers it to the peer's own tail; the peer's Result propagates back.
TEST(StaticPipelineBindTest, BindTailForwardsPastTailToPeer) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;

  MockHeadHandler peerHead;
  MockTailHandler peerTail;
  int received = 0;
  peerTail.setOnReadCallback([&](TypeErasedBox&&) noexcept {
    ++received;
    return Result::Success;
  });
  auto peer = makePeer(evb, allocator, peerHead, peerTail);

  PlainStaticHead head;
  ForwardingStaticTail tail;
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                    EvbExecutionDomain(evb))
                    .withBinding()
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();
  PeerForwardingAdapter adapter{PipelineRef(*peer)};
  ASSERT_TRUE(source->adaptRead(adapter));

  EXPECT_EQ(source->fireRead(erase_and_box(Ping{1})), Result::Success);
  EXPECT_EQ(received, 1);
}

// Binding changes nothing about how the pipeline's handlers and tail run — only
// where the tail's past-tail read goes. The same source run unbound then bound
// executes its handler and tail identically both times; only the destination of
// the past-tail read differs (error vs. the peer).
TEST(StaticPipelineBindTest, HandlersRunRegardlessOfBind) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;

  MockHeadHandler peerHead;
  MockTailHandler peerTail;
  int received = 0;
  peerTail.setOnReadCallback([&](TypeErasedBox&&) noexcept {
    ++received;
    return Result::Success;
  });
  auto peer = makePeer(evb, allocator, peerHead, peerTail);

  PlainStaticHead head;
  ForwardingStaticTail tail;
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                    EvbExecutionDomain(evb))
                    .withBinding()
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .addNextDuplex<CountingDuplex>(counter_tag)
                    .build();
  auto* handler = &source->handler(counter_tag);

  // Unbound: handler and tail run; the past-tail read has nowhere to go.
  EXPECT_EQ(source->fireRead(erase_and_box(Ping{1})), Result::Error);
  EXPECT_EQ(handler->readCount(), 1);
  EXPECT_EQ(tail.onReadCount(), 1);
  EXPECT_EQ(received, 0);

  // Bound: handler and tail run identically; only the past-tail read now
  // crosses into the peer.
  PeerForwardingAdapter adapter{PipelineRef(*peer)};
  ASSERT_TRUE(source->adaptRead(adapter));
  EXPECT_EQ(source->fireRead(erase_and_box(Ping{2})), Result::Success);
  EXPECT_EQ(handler->readCount(), 2);
  EXPECT_EQ(tail.onReadCount(), 2);
  EXPECT_EQ(received, 1);
}

// Outbound mirror of UnboundTailForwardReturnsError: a head that propagates
// past itself with nothing bound has no downstream, so the past-head write
// errors.
TEST(StaticPipelineBindTest, UnboundHeadForwardReturnsError) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  ForwardingStaticHead head;
  PlainStaticTail tail;
  auto source = StaticPipelineBuilder<ForwardingStaticHead, PlainStaticTail>(
                    EvbExecutionDomain(evb))
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();

  EXPECT_EQ(source->fireWrite(erase_and_box(Ping{1})), Result::Error);
  EXPECT_EQ(head.onWriteCount(), 1); // the head still ran
}

// The outbound continuation forwards the head endpoint's write into the peer.
TEST(StaticPipelineBindTest, BindHeadForwardsPastHeadToPeer) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;

  MockHeadHandler peerHead;
  MockTailHandler peerTail;
  int received = 0;
  peerHead.setOnWriteCallback([&](TypeErasedBox&&) noexcept {
    ++received;
    return Result::Success;
  });
  auto peer = makePeer(evb, allocator, peerHead, peerTail);

  ForwardingStaticHead head;
  PlainStaticTail tail;
  auto source = StaticPipelineBuilder<ForwardingStaticHead, PlainStaticTail>(
                    EvbExecutionDomain(evb))
                    .withBinding()
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();
  PeerForwardingAdapter adapter{PipelineRef(*peer)};
  ASSERT_TRUE(source->adaptWrite(adapter));

  EXPECT_EQ(source->fireWrite(erase_and_box(Ping{2})), Result::Success);
  EXPECT_EQ(received, 1);
}

TEST(StaticPipelineBindTest, ExternalAdapterRetainsPeerAfterSourceDestruction) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;

  MockHeadHandler peerHead;
  MockTailHandler peerTail;
  auto peer = makePeer(evb, allocator, peerHead, peerTail);

  PlainStaticHead head;
  ForwardingStaticTail tail;
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                    EvbExecutionDomain(evb))
                    .withBinding()
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();
  OwnedPeerAdapter adapter{PipelineOwner(std::move(peer))};
  ASSERT_TRUE(source->adaptRead(adapter));

  EXPECT_EQ(peerTail.handlerRemovedCount(), 0);
  source.reset();
  EXPECT_EQ(peerTail.handlerRemovedCount(), 0);
  adapter.peer.reset();
  EXPECT_EQ(peerTail.handlerRemovedCount(), 1);
}

// The read adapter converts and forwards the message into its peer.
TEST(StaticPipelineBindTest, BindTailAppliesAdapterConversion) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;

  MockHeadHandler peerHead;
  MockTailHandler peerTail;
  int received = 0;
  peerTail.setOnReadCallback([&](TypeErasedBox&& msg) noexcept {
    received = msg.get<Ping>().value;
    return Result::Success;
  });
  auto peer = makePeer(evb, allocator, peerHead, peerTail);

  PlainStaticHead head;
  ForwardingStaticTail tail;
  auto source = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                    EvbExecutionDomain(evb))
                    .withBinding()
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();
  DoublingReadAdapter adapter{PipelineRef(*peer)};
  ASSERT_TRUE(source->adaptRead(adapter));

  EXPECT_EQ(source->fireRead(erase_and_box(Ping{21})), Result::Success);
  EXPECT_EQ(received, 42);
}

// The outbound mirror: a head bind's adapter converts the past-head write.
TEST(StaticPipelineBindTest, BindHeadAppliesAdapterConversion) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;

  MockHeadHandler peerHead;
  MockTailHandler peerTail;
  int received = 0;
  peerHead.setOnWriteCallback([&](TypeErasedBox&& msg) noexcept {
    received = msg.get<Ping>().value;
    return Result::Success;
  });
  auto peer = makePeer(evb, allocator, peerHead, peerTail);

  ForwardingStaticHead head;
  PlainStaticTail tail;
  auto source = StaticPipelineBuilder<ForwardingStaticHead, PlainStaticTail>(
                    EvbExecutionDomain(evb))
                    .withBinding()
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();
  DoublingWriteAdapter adapter{PipelineRef(*peer)};
  ASSERT_TRUE(source->adaptWrite(adapter));

  EXPECT_EQ(source->fireWrite(erase_and_box(Ping{21})), Result::Success);
  EXPECT_EQ(received, 42);
}

TEST(StaticPipelineBindTest, BindingStorageIsOptInWithDefaultStaticPeer) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  PlainStaticHead peerHead;
  RecordingStaticTail peerTail;
  auto peer = StaticPipelineBuilder<PlainStaticHead, RecordingStaticTail>(
                  EvbExecutionDomain(evb))
                  .setHead(&peerHead)
                  .setTail(&peerTail)
                  .setAllocator(&allocator)
                  .build();

  PlainStaticHead head;
  ForwardingStaticTail unboundTail;
  ForwardingStaticTail boundTail;
  auto unbound = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                     EvbExecutionDomain(evb))
                     .setHead(&head)
                     .setTail(&unboundTail)
                     .setAllocator(&allocator)
                     .build();
  auto bound = StaticPipelineBuilder<PlainStaticHead, ForwardingStaticTail>(
                   EvbExecutionDomain(evb))
                   .withBinding()
                   .setHead(&head)
                   .setTail(&boundTail)
                   .setAllocator(&allocator)
                   .build();
  constexpr auto bindingSize = 2 * sizeof(detail::AdapterStorage);
  EXPECT_EQ(sizeof(*bound), sizeof(*unbound) + bindingSize);

  EXPECT_EQ(unbound->fireRead(erase_and_box(Ping{7})), Result::Error);
  EXPECT_EQ(unboundTail.onReadCount(), 1);
  EXPECT_EQ(peerTail.value(), 0);

  PeerForwardingAdapter adapter{PipelineRef(*peer)};
  ASSERT_TRUE(bound->adaptRead(adapter));
  EXPECT_EQ(bound->fireRead(erase_and_box(Ping{42})), Result::Success);
  EXPECT_EQ(boundTail.onReadCount(), 1);
  EXPECT_EQ(peerTail.value(), 42);
}
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

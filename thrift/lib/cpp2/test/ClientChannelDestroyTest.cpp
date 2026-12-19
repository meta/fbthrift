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

#include <atomic>
#include <chrono>
#include <deque>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/ScopeGuard.h>
#include <folly/container/F14Map.h>
#include <folly/coro/Baton.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/Baton.h>

#include <thrift/lib/cpp/concurrency/PosixThreadFactory.h>
#include <thrift/lib/cpp2/async/HTTPClientChannel.h>
#include <thrift/lib/cpp2/async/HeaderClientChannel.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/SecureRocketClientChannel.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/test/gen-cpp2/TestService.h>
#include <thrift/lib/cpp2/transport/http2/common/HTTP2RoutingHandler.h>
#include <thrift/lib/cpp2/transport/rocket/client/RocketClientLogger.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

using namespace apache::thrift;
using namespace apache::thrift::test;

namespace {

class EchoHandler : public ServiceHandler<TestService> {
 public:
  folly::coro::movable_task<int32_t> co_echoInt(int32_t req) override {
    if (req == kDelayedEcho) {
      delayedEchoReceived().post();
      co_await delayedEchoRelease();
    }
    co_return req;
  }

  static folly::Baton<>& delayedEchoReceived() {
    static folly::Baton<> received;
    return received;
  }

  static folly::coro::Baton& delayedEchoRelease() {
    static folly::coro::Baton release;
    return release;
  }

  // Answered only after delayedEchoRelease() is posted, so that it is still in
  // flight when the client's EventBase is destroyed.
  static constexpr int32_t kDelayedEcho = -1;
};

// Serves Rocket, Header and HTTP/2 on one port.
std::shared_ptr<ThriftServer> createServer() {
  auto server = std::make_shared<ThriftServer>();
  server->setAddress({"::1", 0});
  server->setInterface(std::make_shared<EchoHandler>());
  server->setNumIOWorkerThreads(1);
  server->setThreadFactory(std::make_shared<concurrency::PosixThreadFactory>());
  server->setThreadManagerType(ThriftServer::ThreadManagerType::SIMPLE);
  auto h2Options = std::make_unique<proxygen::HTTPServerOptions>();
  h2Options->threads = 1;
  h2Options->idleTimeout = server->getIdleTimeout();
  server->addRoutingHandler(
      std::make_unique<HTTP2RoutingHandler>(
          std::move(h2Options), server->getThriftProcessor(), *server));
  return server;
}

struct CloseRecord {
  std::atomic<bool> recorded{false};
  std::thread::id closingThread{};
  folly::Baton<> closed{};
};

class ConnectWaiter : public folly::AsyncSocket::ConnectCallback {
 public:
  void connectSuccess() noexcept override { done.post(); }
  void connectErr(const folly::AsyncSocketException&) noexcept override {
    done.post();
  }

  folly::Baton<> done;
};

class CloseRecordingSocket : public folly::AsyncSocket {
 public:
  CloseRecordingSocket(
      folly::EventBase* evb,
      const folly::SocketAddress& address,
      CloseRecord& record,
      ConnectWaiter& connectWaiter)
      : folly::AsyncSocket(evb), record_(record) {
    connect(&connectWaiter, address);
  }

  void closeNow() override {
    recordClose();
    folly::AsyncSocket::closeNow();
  }

  void closeWithReset() override {
    recordClose();
    folly::AsyncSocket::closeWithReset();
  }

 private:
  void recordClose() {
    // `closed` publishes `closingThread`.
    if (!record_.recorded.exchange(true, std::memory_order_relaxed)) {
      record_.closingThread = std::this_thread::get_id();
      record_.closed.post();
    }
  }

  CloseRecord& record_;
};

class ThreadRecordingCloseCallback : public CloseCallback {
 public:
  void channelClosed() override {
    closingThread = std::this_thread::get_id();
    closed.post();
  }

  std::thread::id closingThread{};
  folly::Baton<> closed{};
};

class EventBaseRecordingCloseCallback : public CloseCallback {
 public:
  explicit EventBaseRecordingCloseCallback(RequestChannel& channel)
      : channel_(&channel) {}

  void channelClosed() override {
    eventBaseSeen = channel_->getEventBase();
    closed.post();
  }

  folly::EventBase* eventBaseSeen{nullptr};
  folly::Baton<> closed{};

 private:
  RequestChannel* channel_{nullptr};
};

struct DestructionRecord {
  std::thread::id destroyingThread{};
  folly::Baton<> destroyed{};
};

// Given to a channel in its onDetachable callback, which the channel drops on
// the thread that tears it down.
class DestructionRecorder {
 public:
  explicit DestructionRecorder(DestructionRecord& record) : record_(record) {}

  ~DestructionRecorder() {
    record_.destroyingThread = std::this_thread::get_id();
    record_.destroyed.post();
  }

 private:
  DestructionRecord& record_;
};

class NoopRocketClientLogger : public rocket::RocketClientLogger {
 public:
  void logSecurityPolicies(
      const folly::F14FastMap<std::string, std::string>&) override {}
  void logException(const transport::TTransportException&) override {}
};

struct ChannelType {
  std::string_view name{};
  RequestChannel::Ptr (*newChannel)(folly::AsyncTransport::UniquePtr){nullptr};
  bool sendsFirstRequest{true};
  // HeaderClientChannel::getEventBase() reads its transport's EventBase.
  bool reportsWatchedEventBase{true};
  // A Rocket channel has a ClientChannel watch only once it is closed.
  bool watchedOnlyWhenClosed{false};
};

const ChannelType kRocket{
    "Rocket",
    [](folly::AsyncTransport::UniquePtr socket) {
      return RequestChannel::Ptr(
          RocketClientChannel::newChannel(std::move(socket)));
    },
    /*sendsFirstRequest=*/true,
    /*reportsWatchedEventBase=*/true,
    /*watchedOnlyWhenClosed=*/true};

const ChannelType kSecureRocket{
    "SecureRocket",
    [](folly::AsyncTransport::UniquePtr socket) {
      return RequestChannel::Ptr(
          SecureRocketClientChannel::newChannel(
              std::move(socket), std::make_shared<NoopRocketClientLogger>()));
    },
    /*sendsFirstRequest=*/true,
    /*reportsWatchedEventBase=*/true,
    /*watchedOnlyWhenClosed=*/true};

const ChannelType kHeaderWithRocketUpgrade{
    "HeaderWithRocketUpgrade", [](folly::AsyncTransport::UniquePtr socket) {
      return RequestChannel::Ptr(
          HeaderClientChannel::newChannel(std::move(socket)));
    }};

// The upgrade starts with the first request, so without one the channel stays
// on Header, as it does after a failed upgrade.
const ChannelType kHeaderUpgradeNotStarted{
    "HeaderUpgradeNotStarted",
    kHeaderWithRocketUpgrade.newChannel,
    /*sendsFirstRequest=*/false};

const ChannelType kHeader{
    "Header",
    [](folly::AsyncTransport::UniquePtr socket) {
      return RequestChannel::Ptr(
          HeaderClientChannel::newChannel(
              HeaderClientChannel::WithoutRocketUpgrade{}, std::move(socket)));
    },
    /*sendsFirstRequest=*/true,
    /*reportsWatchedEventBase=*/false};

const ChannelType kHttp2{
    "Http2", [](folly::AsyncTransport::UniquePtr socket) {
      return RequestChannel::Ptr(
          HTTPClientChannel::newHTTP2Channel(std::move(socket)));
    }};

std::string channelTypeName(const testing::TestParamInfo<ChannelType>& info) {
  return std::string(info.param.name);
}

class ClientChannelDestroyTest : public testing::TestWithParam<ChannelType> {
 protected:
  // `eb` must be running on another thread.
  std::unique_ptr<Client<TestService>> createConnectedClientOn(
      folly::EventBase& eb) {
    RequestChannel::Ptr channel;
    eb.runInEventBaseThreadAndWait([&] { channel = newChannel(eb); });
    auto client = std::make_unique<Client<TestService>>(std::move(channel));
    if (GetParam().sendsFirstRequest) {
      EXPECT_EQ(client->semifuture_echoInt(1).get(), 1);
    } else {
      // A connecting transport cannot be detached.
      EXPECT_TRUE(
          connectWaiters_.back().done.try_wait_for(std::chrono::seconds(5)));
    }
    return client;
  }

  // `eb` must not be running.
  std::unique_ptr<Client<TestService>> createConnectedClientDrivingLoop(
      folly::EventBase& eb) {
    auto client = std::make_unique<Client<TestService>>(newChannel(eb));
    EXPECT_EQ(client->sync_echoInt(1), 1);
    return client;
  }

  CloseRecord closeRecord_;

 private:
  RequestChannel::Ptr newChannel(folly::EventBase& eb) {
    return GetParam().newChannel(
        folly::AsyncSocket::UniquePtr(new CloseRecordingSocket(
            &eb,
            runner_.getAddress(),
            closeRecord_,
            connectWaiters_.emplace_back())));
  }

  std::deque<ConnectWaiter> connectWaiters_;

  ScopedServerInterfaceThread runner_{createServer()};
};

// Channel types that close through a RocketClientChannel.
using RocketBackedClientChannelDestroyTest = ClientChannelDestroyTest;

// Destroying a detached HTTPClientChannel dereferences the missing EventBase
// in proxygen, with or without this change.
using DetachableClientChannelDestroyTest = ClientChannelDestroyTest;

// Closed channel types that can be detached after their EventBase is destroyed;
// plain Header's Cpp2Channel::detachEventBase() reads its own EventBase.
using DetachableClosedClientChannelDestroyTest = ClientChannelDestroyTest;

// Header channel types, which a closed Cpp2Channel must keep movable.
using MovableClosedClientChannelDestroyTest = ClientChannelDestroyTest;

// Channel types whose EventBase pointer a ClientChannel watch clears: Header
// and HTTP/2 always, Rocket once closed.
using WatchedClientChannelDestroyTest = ClientChannelDestroyTest;

// Channel types that support interactions.
using InteractionClientChannelDestroyTest = ClientChannelDestroyTest;

// Channel types whose first request starts the upgrade to Rocket.
using UpgradingClientChannelTest = ClientChannelDestroyTest;

// Destroying a connected Header or HTTP/2 channel after its EventBase reads the
// destroyed EventBase in the transport, with or without this change, so these
// channels are closed first.
using ClosedClientChannelDestroyTest = ClientChannelDestroyTest;

} // namespace

TEST_P(ClientChannelDestroyTest, DestroyOffEventBaseClosesOnEventBaseThread) {
  folly::ScopedEventBaseThread evbThread;
  auto& eb = *evbThread.getEventBase();
  DestructionRecord channelDestruction;
  auto client = createConnectedClientOn(eb);
  eb.runInEventBaseThreadAndWait([&] {
    dynamic_cast<ClientChannel*>(client->getChannel())
        ->setOnDetachable([recorder = std::make_unique<DestructionRecorder>(
                               channelDestruction)] {});
  });

  client.reset();
  eb.runInEventBaseThreadAndWait([] {});

  ASSERT_TRUE(closeRecord_.closed.ready());
  EXPECT_EQ(closeRecord_.closingThread, evbThread.getThreadId())
      << "socket closed off its EventBase thread";
  ASSERT_TRUE(channelDestruction.destroyed.ready());
  EXPECT_EQ(channelDestruction.destroyingThread, evbThread.getThreadId())
      << "channel torn down off its EventBase thread";
}

TEST_P(
    ClientChannelDestroyTest,
    DestroyOffEventBaseRunsBeforeEventBaseDestructionCallbacks) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto& eb = *evbThread->getEventBase();
  const auto evbThreadId = evbThread->getThreadId();
  bool closedBeforeDestructionCallbacks = false;
  eb.runInEventBaseThreadAndWait([&] {
    eb.runOnDestruction([&] {
      closedBeforeDestructionCallbacks = closeRecord_.closed.ready();
    });
  });
  auto client = createConnectedClientOn(eb);
  folly::Baton<> loopBlocked;
  folly::Baton<> destroyQueued;
  // The loop stops before it reaches the queued destroy, so only the
  // EventBase destructor can run it.
  eb.runInEventBaseThread([&] {
    loopBlocked.post();
    destroyQueued.wait();
    eb.terminateLoopSoon();
  });
  loopBlocked.wait();

  client.reset();
  destroyQueued.post();
  evbThread.reset();

  EXPECT_TRUE(closedBeforeDestructionCallbacks);
  ASSERT_TRUE(closeRecord_.closed.ready());
  EXPECT_EQ(closeRecord_.closingThread, evbThreadId)
      << "socket closed off its EventBase thread";
}

TEST_P(ClientChannelDestroyTest, DestroyWithStoppedEventBaseIsSynchronous) {
  folly::EventBase eb;
  auto client = createConnectedClientDrivingLoop(eb);

  std::thread([&] {
    client.reset();
    EXPECT_TRUE(closeRecord_.closed.ready());
    EXPECT_EQ(closeRecord_.closingThread, std::this_thread::get_id());
  }).join();
}

TEST_P(ClientChannelDestroyTest, DestroyWithStoppedStrictEventBaseIsQueued) {
  folly::EventBase eb;
  auto client = createConnectedClientDrivingLoop(eb);
  eb.setStrictLoopThread();

  client.reset();
  EXPECT_FALSE(closeRecord_.closed.ready());
  eb.loopOnce();

  ASSERT_TRUE(closeRecord_.closed.ready());
  EXPECT_EQ(closeRecord_.closingThread, std::this_thread::get_id());
}

TEST_P(ClientChannelDestroyTest, DestroyOnEventBaseThreadIsSynchronous) {
  folly::ScopedEventBaseThread evbThread;
  auto client = createConnectedClientOn(*evbThread.getEventBase());

  evbThread.getEventBase()->runInEventBaseThreadAndWait([&] {
    client.reset();
    EXPECT_TRUE(closeRecord_.closed.ready());
  });
}

TEST_P(
    DetachableClientChannelDestroyTest, DestroyDetachedChannelIsSynchronous) {
  folly::ScopedEventBaseThread evbThread;
  auto& eb = *evbThread.getEventBase();
  auto client = createConnectedClientOn(eb);
  eb.runInEventBaseThreadAndWait([&] {
    auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
    ASSERT_TRUE(channel->isDetachable());
    channel->detachEventBase();
  });

  client.reset();

  EXPECT_TRUE(closeRecord_.closed.ready());
  EXPECT_EQ(closeRecord_.closingThread, std::this_thread::get_id());
}

TEST_P(
    RocketBackedClientChannelDestroyTest,
    DestroyOffEventBaseRunsCloseCallbackOnEventBaseThread) {
  folly::ScopedEventBaseThread evbThread;
  auto& eb = *evbThread.getEventBase();
  ThreadRecordingCloseCallback closeCallback;
  auto client = createConnectedClientOn(eb);
  eb.runInEventBaseThreadAndWait(
      [&] { client->getChannel()->setCloseCallback(&closeCallback); });

  client.reset();
  eb.runInEventBaseThreadAndWait([] {});

  ASSERT_TRUE(closeCallback.closed.ready());
  EXPECT_EQ(closeCallback.closingThread, evbThread.getThreadId())
      << "channelClosed() ran off the EventBase thread";
}

TEST_P(
    RocketBackedClientChannelDestroyTest,
    DetachableNotificationDuringEventBaseDestructionSeesTheEventBase) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto& eb = *evbThread->getEventBase();
  const folly::EventBase* const evb = &eb;
  auto client = createConnectedClientOn(eb);
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  int notifications = 0;
  folly::EventBase* eventBaseSeen = nullptr;
  eb.runInEventBaseThreadAndWait([&] {
    channel->setOnDetachable([&] {
      ++notifications;
      eventBaseSeen = channel->getEventBase();
    });
  });
  // Failing it when the EventBase is destroyed makes the channel detachable.
  EchoHandler::delayedEchoReceived().reset();
  EchoHandler::delayedEchoRelease().reset();
  // Posted on every exit, or the server could not shut down.
  SCOPE_EXIT {
    EchoHandler::delayedEchoRelease().post();
  };
  auto inFlight = client->semifuture_echoInt(EchoHandler::kDelayedEcho);
  // Bounded so that a lost request fails the test instead of hanging it.
  ASSERT_TRUE(
      EchoHandler::delayedEchoReceived().try_wait_for(std::chrono::seconds(5)));

  evbThread.reset();

  EXPECT_TRUE(std::move(inFlight).getTry().hasException());
  ASSERT_GE(notifications, 1);
  EXPECT_EQ(eventBaseSeen, evb)
      << "onDetachable during EventBase destruction lost the EventBase";
  client.reset();
}

TEST_P(RocketBackedClientChannelDestroyTest, DestroyAfterEventBaseIsDestroyed) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto& eb = *evbThread->getEventBase();
  const folly::EventBase* const evb = &eb;
  auto client = createConnectedClientOn(eb);
  auto& channel = *client->getChannel();
  EventBaseRecordingCloseCallback closeCallback(channel);
  eb.runInEventBaseThreadAndWait(
      [&] { channel.setCloseCallback(&closeCallback); });

  evbThread.reset();

  ASSERT_TRUE(closeCallback.closed.ready());
  EXPECT_EQ(closeCallback.eventBaseSeen, evb)
      << "channelClosed() during EventBase destruction lost the EventBase";
  EXPECT_EQ(channel.getEventBase(), nullptr)
      << "channel kept its destroyed EventBase";
  client.reset();
  EXPECT_TRUE(closeRecord_.closed.ready());
}

TEST_P(
    RocketBackedClientChannelDestroyTest,
    DestroyAfterReattachedEventBaseIsDestroyed) {
  folly::ScopedEventBaseThread firstEvbThread;
  auto secondEvbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto client = createConnectedClientOn(*firstEvbThread.getEventBase());
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  EventBaseRecordingCloseCallback closeCallback(*channel);
  firstEvbThread.getEventBase()->runInEventBaseThreadAndWait([&] {
    channel->setCloseCallback(&closeCallback);
    channel->detachEventBase();
  });
  auto& secondEvb = *secondEvbThread->getEventBase();
  const folly::EventBase* const evb = &secondEvb;
  secondEvb.runInEventBaseThreadAndWait(
      [&] { channel->attachEventBase(&secondEvb); });

  secondEvbThread.reset();

  ASSERT_TRUE(closeCallback.closed.ready());
  EXPECT_EQ(closeCallback.eventBaseSeen, evb)
      << "channelClosed() during EventBase destruction lost the EventBase";
  EXPECT_EQ(channel->getEventBase(), nullptr)
      << "channel kept its destroyed EventBase";
  client.reset();
  EXPECT_TRUE(closeRecord_.closed.ready());
}

TEST_P(
    RocketBackedClientChannelDestroyTest,
    DestroyChannelClosedBeforeReattachAfterEventBaseIsDestroyed) {
  auto firstEvbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto secondEvbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto client = createConnectedClientOn(*firstEvbThread->getEventBase());
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  firstEvbThread->getEventBase()->runInEventBaseThreadAndWait([&] {
    channel->closeNow();
    channel->detachEventBase();
  });
  auto& secondEvb = *secondEvbThread->getEventBase();
  secondEvb.runInEventBaseThreadAndWait(
      [&] { channel->attachEventBase(&secondEvb); });

  firstEvbThread.reset();
  EXPECT_EQ(channel->getEventBase(), &secondEvb)
      << "destroying the former EventBase cleared the current one";
  secondEvbThread.reset();

  EXPECT_EQ(channel->getEventBase(), nullptr)
      << "channel kept its destroyed EventBase";
  client.reset();
}

TEST_P(
    InteractionClientChannelDestroyTest, InteractionAfterEventBaseIsDestroyed) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto client = createConnectedClientOn(*evbThread->getEventBase());
  auto* channel = client->getChannel();

  evbThread.reset();

  ASSERT_EQ(channel->getEventBase(), nullptr);
  auto interaction = channel->registerInteraction("interaction", 1);
  channel->terminateInteraction(std::move(interaction));
  client.reset();
}

TEST_P(UpgradingClientChannelTest, SendFromAnotherThreadDuringUpgrade) {
  folly::ScopedEventBaseThread evbThread;
  auto client = createConnectedClientOn(*evbThread.getEventBase());

  std::thread([&] {
    auto* channel = client->getChannel();
    // Only ends the loop below; it publishes nothing. The loop spins on
    // purpose: a wait or notify would order this thread after the upgrade and
    // hide the race from TSan.
    std::atomic<bool> upgradeDone{false};
    client->echoInt(
        [&](ClientReceiveState&&) {
          upgradeDone.store(true, std::memory_order_relaxed);
        },
        0);
    std::vector<folly::SemiFuture<int32_t>> responses;
    while (!upgradeDone.load(std::memory_order_relaxed)) {
      EXPECT_NE(channel->getEventBase(), nullptr);
      if (responses.size() < 64) {
        responses.push_back(
            client->semifuture_echoInt(static_cast<int32_t>(responses.size())));
      }
    }
    for (size_t i = 0; i < responses.size(); ++i) {
      auto response = std::move(responses[i]).getTry();
      ASSERT_TRUE(response.hasValue()) << response.exception().what();
      EXPECT_EQ(*response, static_cast<int32_t>(i));
    }
  }).join();
}

TEST_P(
    ClosedClientChannelDestroyTest,
    DestroyClosedChannelAfterEventBaseIsDestroyed) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto& eb = *evbThread->getEventBase();
  auto client = createConnectedClientOn(eb);
  eb.runInEventBaseThreadAndWait(
      [&] { dynamic_cast<ClientChannel*>(client->getChannel())->closeNow(); });
  ASSERT_TRUE(closeRecord_.closed.ready());

  evbThread.reset();

  if (GetParam().reportsWatchedEventBase) {
    EXPECT_EQ(client->getChannel()->getEventBase(), nullptr)
        << "channel kept its destroyed EventBase";
  }
  client.reset();
}

TEST_P(
    ClosedClientChannelDestroyTest,
    EventBaseIsVisibleToItsLaterDestructionCallbacks) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto& eb = *evbThread->getEventBase();
  const folly::EventBase* const evb = &eb;
  auto client = createConnectedClientOn(eb);
  auto* channel = client->getChannel();
  folly::EventBase* eventBaseSeen = nullptr;
  eb.runInEventBaseThreadAndWait([&] {
    dynamic_cast<ClientChannel*>(channel)->closeNow();
    eb.runOnDestruction([&] { eventBaseSeen = channel->getEventBase(); });
  });

  evbThread.reset();

  EXPECT_EQ(eventBaseSeen, evb)
      << "EventBase destruction callback saw the EventBase cleared";
  client.reset();
}

TEST_P(
    ClosedClientChannelDestroyTest,
    DestroyClosedChannelAfterReattachedEventBaseIsDestroyed) {
  folly::ScopedEventBaseThread firstEvbThread;
  auto secondEvbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto client = createConnectedClientOn(*firstEvbThread.getEventBase());
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  firstEvbThread.getEventBase()->runInEventBaseThreadAndWait([&] {
    ASSERT_TRUE(channel->isDetachable());
    channel->detachEventBase();
  });
  auto& secondEvb = *secondEvbThread->getEventBase();
  secondEvb.runInEventBaseThreadAndWait([&] {
    channel->attachEventBase(&secondEvb);
    channel->closeNow();
  });
  ASSERT_TRUE(closeRecord_.closed.ready());

  secondEvbThread.reset();

  if (GetParam().reportsWatchedEventBase) {
    EXPECT_EQ(channel->getEventBase(), nullptr)
        << "channel kept its destroyed EventBase";
  }
  client.reset();
}

TEST_P(
    RocketBackedClientChannelDestroyTest,
    OnDetachableHandsChannelToAnotherThreadDuringEventBaseDestruction) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  folly::ScopedEventBaseThread newEvbThread;
  auto& eb = *evbThread->getEventBase();
  auto& newEvb = *newEvbThread.getEventBase();
  auto client = createConnectedClientOn(eb);
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  bool moved = false;
  folly::Baton<> attached;
  eb.runInEventBaseThreadAndWait([&] {
    channel->setOnDetachable([&] {
      if (!std::exchange(moved, true)) {
        channel->detachEventBase();
        newEvb.runInEventBaseThread([&] {
          channel->attachEventBase(&newEvb);
          attached.post();
        });
      }
    });
  });
  // Failing it when the EventBase is destroyed makes the channel detachable.
  EchoHandler::delayedEchoReceived().reset();
  EchoHandler::delayedEchoRelease().reset();
  // Posted on every exit, or the server could not shut down.
  SCOPE_EXIT {
    EchoHandler::delayedEchoRelease().post();
  };
  auto inFlight = client->semifuture_echoInt(EchoHandler::kDelayedEcho);
  // Bounded so that a lost request fails the test instead of hanging it.
  ASSERT_TRUE(
      EchoHandler::delayedEchoReceived().try_wait_for(std::chrono::seconds(5)));

  evbThread.reset();

  EXPECT_TRUE(std::move(inFlight).getTry().hasException());
  ASSERT_TRUE(moved);
  // Bounded so that a lost handoff fails the test instead of hanging it.
  ASSERT_TRUE(attached.try_wait_for(std::chrono::seconds(5)));
  newEvb.runInEventBaseThreadAndWait([&] {
    EXPECT_EQ(channel->getEventBase(), &newEvb)
        << "destroying the former EventBase cleared the current one";
    client.reset();
  });
}

TEST_P(
    WatchedClientChannelDestroyTest,
    HandWatchedChannelToAnotherThreadDuringEventBaseDestruction) {
  const bool closedRocket = GetParam().watchedOnlyWhenClosed;
  folly::ScopedEventBaseThread firstEvbThread;
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  folly::ScopedEventBaseThread newEvbThread;
  auto& eb = *evbThread->getEventBase();
  auto& newEvb = *newEvbThread.getEventBase();
  ClientChannel* channel = nullptr;
  folly::Baton<> attached;
  // Registered before the channel's watch, so the move runs first in the
  // loop-callback pass, ahead of the watch's clear.
  eb.runInEventBaseThreadAndWait([&] {
    eb.runOnDestruction([&] {
      eb.runInLoop([&] {
        channel->detachEventBase();
        newEvb.runInEventBaseThread([&] {
          channel->attachEventBase(&newEvb);
          attached.post();
        });
      });
    });
  });
  std::unique_ptr<Client<TestService>> client;
  if (closedRocket) {
    // A closed Rocket channel is watched once it is attached again.
    auto& firstEvb = *firstEvbThread.getEventBase();
    client = createConnectedClientOn(firstEvb);
    channel = dynamic_cast<ClientChannel*>(client->getChannel());
    firstEvb.runInEventBaseThreadAndWait([&] {
      channel->closeNow();
      channel->detachEventBase();
    });
    eb.runInEventBaseThreadAndWait([&] { channel->attachEventBase(&eb); });
  } else {
    client = createConnectedClientOn(eb);
    channel = dynamic_cast<ClientChannel*>(client->getChannel());
  }

  evbThread.reset();

  // Bounded so that a lost handoff fails the test instead of hanging it.
  ASSERT_TRUE(attached.try_wait_for(std::chrono::seconds(5)));
  newEvb.runInEventBaseThreadAndWait([&] {
    if (GetParam().reportsWatchedEventBase) {
      EXPECT_EQ(channel->getEventBase(), &newEvb)
          << "destroying the former EventBase cleared the current one";
    }
    client.reset();
  });
}

TEST_P(
    DetachableClosedClientChannelDestroyTest,
    DetachClosedChannelAfterEventBaseIsDestroyed) {
  auto evbThread = std::make_unique<folly::ScopedEventBaseThread>();
  auto& eb = *evbThread->getEventBase();
  auto client = createConnectedClientOn(eb);
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  eb.runInEventBaseThreadAndWait([&] { channel->closeNow(); });

  evbThread.reset();

  ASSERT_EQ(channel->getEventBase(), nullptr);
  channel->detachEventBase();
  client.reset();
}

TEST_P(
    MovableClosedClientChannelDestroyTest,
    MoveClosedChannelToAnotherEventBase) {
  folly::ScopedEventBaseThread evbThread;
  folly::ScopedEventBaseThread newEvbThread;
  auto& eb = *evbThread.getEventBase();
  auto& newEvb = *newEvbThread.getEventBase();
  auto client = createConnectedClientOn(eb);
  auto* channel = dynamic_cast<ClientChannel*>(client->getChannel());
  eb.runInEventBaseThreadAndWait([&] {
    channel->closeNow();
    ASSERT_TRUE(channel->isDetachable());
    channel->detachEventBase();
  });
  EXPECT_EQ(channel->getTransport()->getEventBase(), nullptr);

  newEvb.runInEventBaseThreadAndWait([&] {
    channel->attachEventBase(&newEvb);
    EXPECT_EQ(channel->getTransport()->getEventBase(), &newEvb);
    client.reset();
  });
}

INSTANTIATE_TEST_SUITE_P(
    Channels,
    ClientChannelDestroyTest,
    testing::Values(
        kRocket, kSecureRocket, kHeaderWithRocketUpgrade, kHeader, kHttp2),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    RocketBackedClientChannelDestroyTest,
    testing::Values(kRocket, kSecureRocket, kHeaderWithRocketUpgrade),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    DetachableClientChannelDestroyTest,
    testing::Values(kRocket, kSecureRocket, kHeaderWithRocketUpgrade, kHeader),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    ClosedClientChannelDestroyTest,
    testing::Values(kRocket, kSecureRocket, kHeaderWithRocketUpgrade, kHttp2),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    DetachableClosedClientChannelDestroyTest,
    testing::Values(kRocket, kSecureRocket, kHeaderWithRocketUpgrade, kHttp2),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    MovableClosedClientChannelDestroyTest,
    testing::Values(kHeaderUpgradeNotStarted, kHeader),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    WatchedClientChannelDestroyTest,
    testing::Values(
        kRocket, kSecureRocket, kHeaderUpgradeNotStarted, kHeader, kHttp2),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    InteractionClientChannelDestroyTest,
    testing::Values(kRocket, kSecureRocket),
    channelTypeName);

INSTANTIATE_TEST_SUITE_P(
    Channels,
    UpgradingClientChannelTest,
    testing::Values(kHeaderUpgradeNotStarted),
    channelTypeName);

#ifdef NDEBUG
// In debug builds the transport's destructor checks the thread of its
// destroyed EventBase, with or without this change.
INSTANTIATE_TEST_SUITE_P(
    HeaderChannels,
    ClosedClientChannelDestroyTest,
    testing::Values(kHeaderUpgradeNotStarted, kHeader),
    channelTypeName);
#endif

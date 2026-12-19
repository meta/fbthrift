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
#include <future>
#include <latch>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <folly/ScopeGuard.h>
#include <folly/Try.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Error.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Sleep.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/GlobalExecutor.h>
#include <folly/synchronization/Baton.h>
#include <thrift/lib/cpp/TProcessorEventHandler.h>
#include <thrift/lib/cpp2/async/processor/SendResponse.h>
#include <thrift/lib/cpp2/server/ParallelConcurrencyController.h>
#include <thrift/lib/cpp2/server/ResourcePoolHandle.h>
#include <thrift/lib/cpp2/server/ServerModule.h>
#include <thrift/lib/cpp2/server/ServiceInterceptor.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/test/e2e/E2ETestFixture.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/Calculator.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestRequestResponseService.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

namespace apache::thrift {

namespace {

using Service = detail::test::TestRequestResponseService;
using detail::test::Calculator;

constexpr std::chrono::seconds kTimeout{5};

class SendResponseE2ETest : public test::E2ETestFixture {};

struct CleanupGate {
  void run() {
    started.post();
    release.wait();
    finished.post();
  }

  folly::Baton<> started;
  folly::Baton<> release;
  folly::Baton<> finished;
};

RpcOptions withTimeout() {
  RpcOptions options;
  options.setTimeout(kTimeout);
  return options;
}

class ExpensiveLocal {
 public:
  explicit ExpensiveLocal(CleanupGate& cleanup) : cleanup_{cleanup} {}
  ExpensiveLocal(const ExpensiveLocal&) = delete;
  ExpensiveLocal& operator=(const ExpensiveLocal&) = delete;
  ~ExpensiveLocal() { cleanup_.run(); }

 private:
  CleanupGate& cleanup_;
};

class SendAtReturnHandler : public ServiceHandler<Service> {
 public:
  folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
      RequestParams params, std::unique_ptr<std::string> message) override {
    ExpensiveLocal local{cleanup};
    sendResponse(params, std::move(message));
    co_return {};
  }

  CleanupGate cleanup;
};

class SendThenWorkHandler : public ServiceHandler<Service> {
 public:
  folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
      RequestParams params, std::unique_ptr<std::string> message) override {
    sendResponse(params, std::move(message));
    cleanup.run();
    co_return {};
  }

  CleanupGate cleanup;
};

class SendFromHelperHandler : public ServiceHandler<Service> {
 public:
  folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
      RequestParams params, std::unique_ptr<std::string> message) override {
    co_await sendAndCleanUp(params, std::move(message));
    co_return {};
  }

  CleanupGate cleanup;

 private:
  folly::coro::movable_task<void> sendAndCleanUp(
      RequestParams params, std::unique_ptr<std::string> message) {
    ExpensiveLocal local{cleanup};
    sendResponse(params, std::move(message));
    co_return;
  }
};

class VoidSendThenWorkHandler : public ServiceHandler<Service> {
 public:
  folly::coro::movable_task<void> co_voidMethod(RequestParams params) override {
    sendResponse(params);
    cleanup.run();
    co_return;
  }

  CleanupGate cleanup;
};

class ReplyInterceptor : public ServiceInterceptor<folly::Unit> {
 public:
  std::string getName() const override { return "Reply"; }

  folly::coro::movable_task<void> onResponse(
      folly::Unit*, folly::Unit*, ResponseInfo) override {
    co_return;
  }
};

class HeldReplyInterceptor : public ServiceInterceptor<folly::Unit> {
 public:
  std::string getName() const override { return "HeldReply"; }

  folly::coro::movable_task<void> onResponse(
      folly::Unit*, folly::Unit*, ResponseInfo) override {
    started.post();
    co_await release;
  }

  folly::Baton<> started;
  folly::coro::Baton release;
};

class FailFirstWrite : public TProcessorEventHandler {
 public:
  void preWrite(void*, std::string_view) override {
    if (!failed_.exchange(true, std::memory_order_relaxed)) {
      throw std::runtime_error{"write failed"};
    }
  }

 private:
  std::atomic<bool> failed_{false};
};

class TestModule : public ServerModule {
 public:
  explicit TestModule(std::shared_ptr<ServiceInterceptorBase> interceptor)
      : interceptors_{std::move(interceptor)} {}

  explicit TestModule(std::shared_ptr<TProcessorEventHandler> eventHandler)
      : eventHandlers_{std::move(eventHandler)} {}

  std::string getName() const override { return "SendResponseTest"; }

  std::vector<std::shared_ptr<ServiceInterceptorBase>> getServiceInterceptors()
      override {
    return interceptors_;
  }

  std::vector<std::shared_ptr<TProcessorEventHandler>> getLegacyEventHandlers()
      override {
    return eventHandlers_;
  }

 private:
  std::vector<std::shared_ptr<ServiceInterceptorBase>> interceptors_;
  std::vector<std::shared_ptr<TProcessorEventHandler>> eventHandlers_;
};

folly::coro::movable_task<void> echo(Client<Service>& client) {
  auto options = withTimeout();
  EXPECT_EQ("reply", co_await client.co_echo(options, "reply"));
}

folly::coro::movable_task<void> expectReplyBeforeCleanup(
    folly::coro::movable_task<void> request, CleanupGate& cleanup) {
  auto releaseCleanup = folly::makeGuard([&] { cleanup.release.post(); });

  co_await std::move(request);

  EXPECT_TRUE(cleanup.started.try_wait_for(kTimeout));
  EXPECT_FALSE(cleanup.finished.try_wait());
  releaseCleanup.dismiss();
  cleanup.release.post();
  EXPECT_TRUE(cleanup.finished.try_wait_for(kTimeout));
}

} // namespace

CO_TEST_F(SendResponseE2ETest, SendAtReturnRepliesBeforeLocalsAreDestroyed) {
  auto handler = std::make_shared<SendAtReturnHandler>();
  testConfig({handler});
  auto client = makeClient<Service>();

  co_await expectReplyBeforeCleanup(echo(*client), handler->cleanup);
}

CO_TEST_F(SendResponseE2ETest, SendThenWorkRepliesBeforeTheWorkFinishes) {
  auto handler = std::make_shared<SendThenWorkHandler>();
  testConfig({handler});
  auto client = makeClient<Service>();

  co_await expectReplyBeforeCleanup(echo(*client), handler->cleanup);
}

CO_TEST_F(SendResponseE2ETest, SendFromHelperRepliesBeforeTheHelperReturns) {
  auto handler = std::make_shared<SendFromHelperHandler>();
  testConfig({handler});
  auto client = makeClient<Service>();

  co_await expectReplyBeforeCleanup(echo(*client), handler->cleanup);
}

CO_TEST_F(SendResponseE2ETest, VoidSendThenWorkRepliesBeforeTheWorkFinishes) {
  auto handler = std::make_shared<VoidSendThenWorkHandler>();
  testConfig({handler});
  auto client = makeClient<Service>();
  auto options = withTimeout();

  co_await expectReplyBeforeCleanup(
      client->co_voidMethod(options), handler->cleanup);
}

CO_TEST_F(SendResponseE2ETest, ErrorAfterSendKeepsResponse) {
  struct Handler : public ServiceHandler<Service> {
    folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
        RequestParams params, std::unique_ptr<std::string> message) override {
      sendResponse(params, std::move(message));
      co_yield folly::coro::co_error(
          std::runtime_error{"failed after the response"});
    }
  };

  testConfig({std::make_shared<Handler>()});
  auto client = makeClient<Service>();

  EXPECT_EQ("kept", co_await client->co_echo("kept"));
}

CO_TEST_F(SendResponseE2ETest, SecondSendThrowsAndKeepsFirstResponse) {
  struct Handler : public ServiceHandler<Service> {
    folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
        RequestParams params, std::unique_ptr<std::string> message) override {
      sendResponse(params, std::move(message));
      co_await firstResponseReceived;
      secondSend = folly::makeTryWith([&] {
        sendResponse(params, std::make_unique<std::string>("second"));
      });
      secondSendDone.post();
      co_return {};
    }

    folly::coro::Baton firstResponseReceived;
    folly::Try<void> secondSend;
    folly::Baton<> secondSendDone;
  };

  auto handler = std::make_shared<Handler>();
  testConfig({handler});
  auto client = makeClient<Service>();

  EXPECT_EQ("first", co_await client->co_echo("first"));
  handler->firstResponseReceived.post();

  CO_ASSERT_TRUE(handler->secondSendDone.try_wait_for(kTimeout));
  EXPECT_TRUE(handler->secondSend.hasException<std::logic_error>());
}

CO_TEST_F(SendResponseE2ETest, ConcurrentSendsSendOneResponse) {
  struct Handler : public ServiceHandler<Service> {
    folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
        RequestParams params, std::unique_ptr<std::string>) override {
      std::latch bothReady{2};
      co_await folly::coro::collectAll(
          folly::coro::co_withExecutor(
              &executor, sendFrom(params, "a", bothReady)),
          folly::coro::co_withExecutor(
              &executor, sendFrom(params, "b", bothReady)));
      sendsDone.post();
      co_return {};
    }

    folly::coro::movable_task<void> sendFrom(
        RequestParams params, std::string message, std::latch& bothReady) {
      bothReady.arrive_and_wait();
      const auto sent = folly::makeTryWith([&] {
        sendResponse(params, std::make_unique<std::string>(std::move(message)));
      });
      (sent.hasException<std::logic_error>() ? rejected : accepted)
          .fetch_add(1, std::memory_order_relaxed);
      co_return;
    }

    folly::CPUThreadPoolExecutor executor{2};
    std::atomic<int> accepted{0};
    std::atomic<int> rejected{0};
    folly::Baton<> sendsDone;
  };

  auto handler = std::make_shared<Handler>();
  testConfig({handler});
  auto client = makeClient<Service>();

  const auto response = co_await client->co_echo("unused");

  CO_ASSERT_TRUE(handler->sendsDone.try_wait_for(kTimeout));
  EXPECT_TRUE(response == "a" || response == "b");
  EXPECT_EQ(1, handler->accepted.load(std::memory_order_relaxed));
  EXPECT_EQ(1, handler->rejected.load(std::memory_order_relaxed));
}

CO_TEST_F(SendResponseE2ETest, SendAfterHandlerReturnIsRejected) {
  struct Handler : public ServiceHandler<Service> {
    folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
        RequestParams params, std::unique_ptr<std::string> message) override {
      folly::coro::co_withExecutor(
          folly::getGlobalCPUExecutor(), sendLate(params))
          .start([](auto&&) noexcept {});
      co_return std::move(message);
    }

    folly::coro::movable_task<void> sendLate(RequestParams params) {
      co_await handlerReturned;
      lateSend = folly::makeTryWith(
          [&] { sendResponse(params, std::make_unique<std::string>("late")); });
      lateSendDone.post();
    }

    folly::coro::Baton handlerReturned;
    folly::Try<void> lateSend;
    folly::Baton<> lateSendDone;
  };

  auto handler = std::make_shared<Handler>();
  auto interceptor = std::make_shared<HeldReplyInterceptor>();
  testConfig({handler, [interceptor](ThriftServer& server) {
                server.addModule(std::make_unique<TestModule>(interceptor));
              }});
  auto client = makeClient<Service>();
  auto releaseReply = folly::makeGuard([&] { interceptor->release.post(); });
  folly::CPUThreadPoolExecutor clientExecutor{1};
  auto options = withTimeout();
  const std::string message{"returned"};

  auto response = folly::coro::co_withExecutor(
                      &clientExecutor, client->co_echo(options, message))
                      .start();
  CO_ASSERT_TRUE(interceptor->started.try_wait_for(kTimeout));
  handler->handlerReturned.post();
  CO_ASSERT_TRUE(handler->lateSendDone.try_wait_for(kTimeout));
  releaseReply.dismiss();
  interceptor->release.post();

  EXPECT_EQ("returned", co_await std::move(response));
  EXPECT_TRUE(handler->lateSend.hasException<std::logic_error>());
}

CO_TEST_F(SendResponseE2ETest, ErrorWhileSendingReachesHandler) {
  struct Handler : public ServiceHandler<Service> {
    folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
        RequestParams params, std::unique_ptr<std::string> message) override {
      sendResult =
          folly::makeTryWith([&] { sendResponse(params, std::move(message)); });
      sendDone.post();
      co_return std::make_unique<std::string>("unused");
    }

    folly::Try<void> sendResult;
    folly::Baton<> sendDone;
  };

  auto handler = std::make_shared<Handler>();
  testConfig(
      {handler, [](ThriftServer& server) {
         server.addModule(
             std::make_unique<TestModule>(std::make_shared<FailFirstWrite>()));
       }});
  auto client = makeClient<Service>();

  EXPECT_THROW(co_await client->co_echo("lost"), TApplicationException);
  CO_ASSERT_TRUE(handler->sendDone.try_wait_for(kTimeout));
  EXPECT_TRUE(handler->sendResult.hasException<std::runtime_error>());
}

CO_TEST_F(SendResponseE2ETest, SendFromNonCoroutineHandlerFailsRequest) {
  struct Handler : public ServiceHandler<Service> {
    folly::SemiFuture<std::unique_ptr<std::string>> semifuture_echo(
        std::unique_ptr<std::string> message) override {
      const RequestParams params{
          getRequestContext(), nullptr, getEventBase(), getHandlerExecutor()};
      sendResponse(params, std::make_unique<std::string>("from sendResponse"));
      return folly::makeSemiFuture(std::move(message));
    }
  };

  testConfig({std::make_shared<Handler>()});
  auto client = makeClient<Service>();

  EXPECT_THROW(
      co_await client->co_echo("from the handler"), TApplicationException);
}

CO_TEST_F(SendResponseE2ETest, CleanupAfterSendDoesNotHoldConcurrencySlot) {
  struct Handler : public ServiceHandler<Service> {
    folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
        RequestParams params, std::unique_ptr<std::string> message) override {
      ExpensiveLocal local{cleanup};
      sendResponse(params, std::move(message));
      co_return {};
    }

    folly::coro::movable_task<void> co_voidMethod() override { co_return; }

    CleanupGate cleanup;
  };

  auto handler = std::make_shared<Handler>();
  testConfig({handler, [](ThriftServer& server) {
                server.setNumCPUWorkerThreads(2);
              }});
  auto& pool = getThriftServer().resourcePoolSet().resourcePool(
      ResourcePoolHandle::defaultAsync());
  dynamic_cast<ParallelConcurrencyController&>(
      pool.concurrencyController().value().get())
      .setExecutionLimitRequests(1);
  auto client = makeClient<Service>();
  auto options = withTimeout();
  auto secondRequest = [&]() -> folly::coro::movable_task<void> {
    co_await client->co_echo(options, "first");
    co_await client->co_voidMethod(options);
  };

  co_await expectReplyBeforeCleanup(secondRequest(), handler->cleanup);
}

CO_TEST_F(SendResponseE2ETest, SerialInteractionWaitsForCleanupAfterSend) {
  struct Handler : public ServiceHandler<Calculator> {
    struct SerialAddition
        : public ServiceHandler<Calculator>::SerialAdditionIf {
      explicit SerialAddition(Handler& handler) : handler_{handler} {}

      folly::coro::movable_task<void> co_accumulatePrimitive(
          RequestParams params, int32_t a) override {
        ExpensiveLocal local{handler_.cleanup};
        sum_ += a;
        sendResponse(params);
        co_return;
      }

      folly::coro::movable_task<int32_t> co_getPrimitive() override {
        handler_.getStartedAfterCleanup.store(
            handler_.cleanup.finished.try_wait(), std::memory_order_relaxed);
        co_return sum_;
      }

      Handler& handler_;
      int32_t sum_{0};
    };

    std::unique_ptr<SerialAdditionIf> createSerialAddition() override {
      return std::make_unique<SerialAddition>(*this);
    }

    CleanupGate cleanup;
    std::atomic<bool> getStartedAfterCleanup{false};
  };

  auto handler = std::make_shared<Handler>();
  testConfig({handler, [](ThriftServer& server) {
                server.setQueueTimeout(kTimeout);
              }});
  auto client = makeClient<Calculator>();
  auto adder = client->createSerialAddition();
  auto releaseCleanup =
      folly::makeGuard([&] { handler->cleanup.release.post(); });
  folly::CPUThreadPoolExecutor clientExecutor{1};
  auto options = withTimeout();

  co_await adder.co_accumulatePrimitive(options, 1);
  CO_ASSERT_TRUE(handler->cleanup.started.try_wait_for(kTimeout));
  auto sum = folly::coro::co_withExecutor(
                 &clientExecutor, adder.co_getPrimitive(options))
                 .start();
  co_await folly::coro::sleep(std::chrono::milliseconds{200});
  releaseCleanup.dismiss();
  handler->cleanup.release.post();

  EXPECT_EQ(1, co_await std::move(sum));
  EXPECT_TRUE(handler->getStartedAfterCleanup.load(std::memory_order_relaxed));
}

TEST_F(SendResponseE2ETest, ThrowsWhenNoRequestIsAttached) {
  EXPECT_THROW(
      sendResponse(RequestParams{}, std::make_unique<std::string>("direct")),
      std::logic_error);
  EXPECT_THROW(sendResponse(RequestParams{}), std::logic_error);
}

TEST_F(SendResponseE2ETest, ServerStopWaitsForCleanupAfterSend) {
  auto handler = std::make_shared<SendAtReturnHandler>();
  auto server = std::make_unique<ScopedServerInterfaceThread>(handler);
  auto releaseCleanup =
      folly::makeGuard([&] { handler->cleanup.release.post(); });
  {
    auto client = server->newClient<Client<Service>>();
    folly::coro::blockingWait(echo(*client));
  }
  ASSERT_TRUE(handler->cleanup.started.try_wait_for(kTimeout));

  auto stopped = std::async(std::launch::async, [&] { server.reset(); });

  EXPECT_EQ(
      std::future_status::timeout,
      stopped.wait_for(std::chrono::milliseconds{500}));
  releaseCleanup.dismiss();
  handler->cleanup.release.post();
  EXPECT_EQ(std::future_status::ready, stopped.wait_for(kTimeout));
}

} // namespace apache::thrift

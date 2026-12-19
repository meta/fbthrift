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

#include <gmock/gmock.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Invoke.h>
#include <folly/coro/Task.h>
#include <folly/executors/GlobalExecutor.h>
#include <folly/futures/Promise.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/testing/TestUtils.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/async/ClientCompressionFlags.h>
#include <thrift/lib/cpp2/async/RequestCallback.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestBiDiService.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestRequestResponseService.h>
#include <thrift/lib/cpp2/test/server/ThriftServerTestUtils.h>
#include <thrift/lib/cpp2/test/util/TestHandler.h>
#include <thrift/lib/cpp2/transport/rocket/compression/CustomCompressorRegistry.h>
#include <thrift/lib/cpp2/transport/rocket/server/RocketServerConnectionFactory.h>

THRIFT_FLAG_DECLARE_bool(thrift_server_compress_response_on_cpu);
THRIFT_FLAG_DECLARE_bool(thrift_server_custom_compression_cpu_offload_enabled);
THRIFT_FLAG_DECLARE_int64(thrift_server_min_cpu_compression_payload_size);

using namespace apache::thrift;
using namespace apache::thrift::test;

/*
 * This compressor does the following:
 * # Negotiation
 * 1. client uses payload to propose a prefix
 * 2. server sends back the final prefix
 *
 * # Compressor
 * 1. compress -> append the final prefix to the beginning
 * 2. uncompress -> strip the final prefix from the beginning
 */
class TestCustomCompressor : public rocket::CustomCompressor {
 public:
  enum class CompressBehavior {
    Success,
    Throw,
    ThrowOffEventBase,
    Unreachable,
  };
  enum class UncompressBehavior { Success, Throw, Unreachable };

  using Behaviors = std::tuple<CompressBehavior, UncompressBehavior>;

  explicit TestCustomCompressor(
      std::string const& prefix, Behaviors const& behaviors)
      : prefix_(prefix),
        compressBehavior_(std::get<0>(behaviors)),
        uncompressBehavior_(std::get<1>(behaviors)) {}

  std::unique_ptr<folly::IOBuf> compressBuffer(
      const folly::IOBuf* buffer) override {
    auto* evb = folly::EventBaseManager::get()->getExistingEventBase();
    compressOnEventBase_.push_back(evb && evb->isInEventBaseThread());
    switch (compressBehavior_) {
      case CompressBehavior::ThrowOffEventBase:
        if (!evb || !evb->isInEventBaseThread()) {
          throw std::runtime_error("error during compress off IO thread");
        }
        [[fallthrough]];
      case CompressBehavior::Success: {
        std::string bufferStr = buffer->toString();
        compressHistory_.emplace_back(bufferStr);
        std::string newBuffer = prefix_ + bufferStr;
        return folly::IOBuf::fromString(std::move(newBuffer));
      }
      case CompressBehavior::Throw: {
        throw std::runtime_error("error during compress");
      }
      case CompressBehavior::Unreachable: {
        LOG(FATAL) << "compress should not be called";
      }
    }
  }

  std::unique_ptr<folly::IOBuf> uncompressBuffer(
      const folly::IOBuf* buffer) override {
    switch (uncompressBehavior_) {
      case UncompressBehavior::Success: {
        std::string bufferStr = buffer->toString();
        EXPECT_EQ(bufferStr.substr(0, prefix_.size()), prefix_);
        uncompressHistory_.emplace_back(bufferStr);
        return folly::IOBuf::fromString(bufferStr.substr(prefix_.size()));
      }
      case UncompressBehavior::Throw: {
        throw std::runtime_error("error during uncompress");
      }
      case UncompressBehavior::Unreachable: {
        LOG(FATAL) << "uncompress should not be called";
      }
    }
  }

  std::vector<std::string> const& getCompressHistory() {
    LOG(INFO) << " getting compress history of " << this;
    return compressHistory_;
  }

  std::vector<std::string> const& getUncompressHistory() {
    LOG(INFO) << " getting uncompress history of " << this;
    return uncompressHistory_;
  }

  // Whether each compressBuffer() call ran on an EventBase (IO) thread.
  std::vector<bool> const& getCompressOnEventBase() {
    return compressOnEventBase_;
  }

 private:
  std::vector<bool> compressOnEventBase_;
  std::vector<std::string> compressHistory_;
  std::vector<std::string> uncompressHistory_;
  std::string prefix_;
  CompressBehavior compressBehavior_;
  UncompressBehavior uncompressBehavior_;
};

class TestCustomThriftCompressorFactory
    : public rocket::CustomCompressorFactory {
 public:
  enum class GetCustomCompressorNegotiationResponseBehavior {
    Success,
    Fail,
    Throw,
    Unreachable,
  };

  enum class ClientMakeBehavior {
    Success,
    Fail,
    Throw,
    Unreachable,
  };

  enum class ServerMakeBehavior {
    Success,
    Fail,
    Throw,
    Unreachable,
  };

  struct AutoRegistry {
    explicit AutoRegistry(
        std::shared_ptr<TestCustomThriftCompressorFactory> factory)
        : factory_(factory) {
      LOG(INFO) << "Registering compressor factory with name "
                << factory->getCompressorName();
      apache::thrift::rocket::CustomCompressorRegistry::registerFactory(
          factory);
    }

    AutoRegistry(AutoRegistry const&) = delete;
    AutoRegistry(AutoRegistry&&) = delete;
    AutoRegistry& operator=(AutoRegistry const&) = delete;
    AutoRegistry& operator=(AutoRegistry&&) = delete;

    ~AutoRegistry() {
      LOG(INFO) << "Unregistering compressor factory with name "
                << factory_->getCompressorName();
      apache::thrift::rocket::CustomCompressorRegistry::unregister(
          factory_->getCompressorName());
    }

    std::shared_ptr<TestCustomThriftCompressorFactory> getFactory() const {
      return factory_;
    }

   private:
    std::shared_ptr<TestCustomThriftCompressorFactory> factory_;
  };

  explicit TestCustomThriftCompressorFactory(
      std::string const& compressorName,
      GetCustomCompressorNegotiationResponseBehavior
          getCustomCompressorNegotiationResponseBehavior,
      ServerMakeBehavior serverMakeBehavior,
      ClientMakeBehavior clientMakeBehavior,
      TestCustomCompressor::Behaviors serverCompressBehaviors,
      TestCustomCompressor::Behaviors clientCompressBehaviors)
      : compressorName_(compressorName),
        getCustomCompressorNegotiationResponseBehavior_(
            getCustomCompressorNegotiationResponseBehavior),
        serverMakeBehavior_(serverMakeBehavior),
        clientMakeBehavior_(clientMakeBehavior),
        serverCompressBehaviors_(serverCompressBehaviors),
        clientCompressBehaviors_(clientCompressBehaviors) {}

  std::string getCompressorName() const override { return compressorName_; }

  std::optional<apache::thrift::CustomCompressionSetupResponse>
  createCustomCompressorNegotiationResponse(
      apache::thrift::CustomCompressionSetupRequest const& request)
      const override {
    switch (getCustomCompressorNegotiationResponseBehavior_) {
      case GetCustomCompressorNegotiationResponseBehavior::Success: {
        CustomCompressionSetupResponse res;
        res.compressorName() = *request.compressorName();
        res.payload() = *request.payload() + "_final_";
        return std::make_optional<CustomCompressionSetupResponse>(
            std::move(res));
      }
      case GetCustomCompressorNegotiationResponseBehavior::Fail: {
        return std::nullopt;
      }
      case GetCustomCompressorNegotiationResponseBehavior::Throw: {
        throw std::runtime_error(
            "exception during getCustomCompressorNegotiationResponse");
      }
      case GetCustomCompressorNegotiationResponseBehavior::Unreachable: {
        LOG(FATAL) << "Should not be reachable";
      }
    }
  }

  std::shared_ptr<apache::thrift::rocket::CustomCompressor> make(
      apache::thrift::CustomCompressionSetupRequest const& /*request*/,
      apache::thrift::CustomCompressionSetupResponse const& response,
      CustomCompressorFactory::CompressorLocation location) const override {
    switch (location) {
      case CustomCompressorFactory::CompressorLocation::CLIENT: {
        switch (clientMakeBehavior_) {
          case ClientMakeBehavior::Success: {
            clientCompressor_ = std::make_shared<TestCustomCompressor>(
                response.payload().value_or(""), clientCompressBehaviors_);
            return clientCompressor_;
          }
          case ClientMakeBehavior::Fail: {
            return nullptr;
          }
          case ClientMakeBehavior::Throw: {
            throw std::runtime_error("exception during client make");
          }
          case ClientMakeBehavior::Unreachable: {
            LOG(FATAL) << "Should not be reachable on client";
          }
        }
      }
      case CustomCompressorFactory::CompressorLocation::SERVER: {
        switch (serverMakeBehavior_) {
          case ServerMakeBehavior::Success: {
            serverCompressor_ = std::make_shared<TestCustomCompressor>(
                response.payload().value_or(""), serverCompressBehaviors_);
            return serverCompressor_;
          }
          case ServerMakeBehavior::Fail: {
            return nullptr;
          }
          case ServerMakeBehavior::Throw: {
            throw std::runtime_error("exception during server make");
          }
          case ServerMakeBehavior::Unreachable: {
            LOG(FATAL) << "Should not be reachable on server";
          }
        }
      }
    };
  }

  std::shared_ptr<TestCustomCompressor> getServerCompressor() const {
    return serverCompressor_;
  }

  std::shared_ptr<TestCustomCompressor> getClientCompressor() const {
    return clientCompressor_;
  }

 private:
  std::string compressorName_;
  GetCustomCompressorNegotiationResponseBehavior
      getCustomCompressorNegotiationResponseBehavior_;
  ServerMakeBehavior serverMakeBehavior_;
  ClientMakeBehavior clientMakeBehavior_;
  TestCustomCompressor::Behaviors serverCompressBehaviors_;
  TestCustomCompressor::Behaviors clientCompressBehaviors_;
  std::shared_ptr<TestCustomCompressor> mutable serverCompressor_;
  std::shared_ptr<TestCustomCompressor> mutable clientCompressor_;
};

class RocketCustomCompressionTest : public HeaderOrRocketTest {
 public:
  std::unique_ptr<TestCustomThriftCompressorFactory::AutoRegistry>
      compressorAutoRegistry = nullptr;

  void setupCommon() {
    compression = Compression::Custom; // need this to set up client channel
  }

  void TearDown() override { compressorAutoRegistry = nullptr; }

  std::unique_ptr<AsyncProcessorFactory> makeFactory() {
    return std::make_unique<TestHandler>();
  }
};

class RocketCustomCompressionSuccess : public RocketCustomCompressionTest {
  void SetUp() override {
    setupCommon();

    compressorAutoRegistry =
        std::make_unique<TestCustomThriftCompressorFactory::AutoRegistry>(
            std::make_shared<TestCustomThriftCompressorFactory>(
                getCustomCompressorNameForCurrentTestCase(),
                TestCustomThriftCompressorFactory::
                    GetCustomCompressorNegotiationResponseBehavior::Success,
                TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
                TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Success),
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Success)
                //
                ));
  }
};

TEST_F(RocketCustomCompressionSuccess, _) {
  folly::EventBase base;

  ScopedServerInterfaceThread runner(makeFactory());
  auto client = makeStickyClient(
      runner,
      &base); // use a sticky client to ensure we reuse the same connection
              // across requests
  std::string response;

  // first call establish a new connection and retains compression preference.
  // However, first call is not using custom compression itself
  // (request setup is piggy-backed with the first request for each
  // connection).
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  // second call uses custom compression on both server and client,
  // which results in two compress and two uncompress calls
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  {
    const auto& serverCompressor =
        compressorAutoRegistry->getFactory()->getServerCompressor();

    const auto& compressHistory = serverCompressor->getCompressHistory();
    EXPECT_EQ(compressHistory.size(), 1);

    const auto& uncompressHistory = serverCompressor->getUncompressHistory();
    EXPECT_EQ(uncompressHistory.size(), 1);
    for (const auto& buf : uncompressHistory) {
      EXPECT_TRUE(buf.starts_with("magic_prefix_final_"));
    }
  }

  {
    const auto& clientCompressor =
        compressorAutoRegistry->getFactory()->getClientCompressor();

    const auto& compressHistory = clientCompressor->getCompressHistory();
    EXPECT_EQ(compressHistory.size(), 1);

    const auto& uncompressHistory = clientCompressor->getUncompressHistory();
    EXPECT_EQ(uncompressHistory.size(), 1);
    for (const auto& buf : uncompressHistory) {
      EXPECT_TRUE(buf.starts_with("magic_prefix_final_"));
    }
  }
}

namespace {

class CapturingCallback : public RequestClientCallback {
 public:
  explicit CapturingCallback(folly::Promise<ClientReceiveState> promise)
      : promise_(std::move(promise)) {}

  void onResponse(ClientReceiveState&& state) noexcept override {
    promise_.setValue(std::move(state));
    delete this;
  }
  void onResponseError(folly::exception_wrapper ew) noexcept override {
    promise_.setException(std::move(ew));
    delete this;
  }
  bool isInlineSafe() const override { return true; }

 private:
  folly::Promise<ClientReceiveState> promise_;
};

// Calls sendResponse(size) straight on the channel, bypassing generated client
// code, which decompresses on its own.
ClientReceiveState sendRawSendResponse(
    RequestChannel& channel,
    folly::EventBase& evb,
    int64_t size,
    bool acceptsCompressed,
    bool flipPolicyAfterSend = false) {
  folly::IOBufQueue queue;
  CompactProtocolWriter writer;
  writer.setOutput(&queue);
  writer.writeStructBegin("");
  writer.writeFieldBegin("", protocol::T_I64, 1);
  writer.writeI64(size);
  writer.writeFieldEnd();
  writer.writeFieldStop();
  writer.writeStructEnd();

  auto header = std::make_shared<transport::THeader>();
  header->setProtocolId(protocol::T_COMPACT_PROTOCOL);
  header->setAcceptsCompressedResponse(acceptsCompressed);
  auto [promise, future] = folly::makePromiseContract<ClientReceiveState>();
  channel.sendRequestResponse(
      RpcOptions(),
      MethodMetadata("sendResponse"),
      SerializedRequest(queue.move()),
      header,
      RequestClientCallback::Ptr(new CapturingCallback(std::move(promise))),
      nullptr);
  if (flipPolicyAfterSend) {
    // The reply must use the request's snapshot, not these later policy values.
    header->setAcceptsCompressedResponse(!acceptsCompressed);
    THRIFT_FLAG_SET_MOCK(
        thrift_client_compress_request_on_cpu, !clientCompressRequestOnCpu());
  }
  return std::move(future).via(&evb).getVia(&evb);
}

// Reads the string result of sendResponse() from an envelope-free body.
std::string readSendResponseResult(const folly::IOBuf& body) {
  CompactProtocolReader reader;
  reader.setInput(&body);
  std::string name;
  protocol::TType type;
  int16_t id;
  reader.readStructBegin(name);
  reader.readFieldBegin(name, type, id);
  EXPECT_EQ(id, 0);
  EXPECT_EQ(type, protocol::T_STRING);
  std::string value;
  reader.readString(value);
  return value;
}

} // namespace

TEST_F(
    RocketCustomCompressionSuccess,
    CustomDecodeKillSwitchPreservesNormalUnpack) {
  SCOPE_EXIT {
    THRIFT_FLAG_UNMOCK(thrift_client_compress_request_on_cpu);
    THRIFT_FLAG_UNMOCK(
        thrift_client_decode_custom_response_when_skipping_decompression);
  };
  THRIFT_FLAG_SET_MOCK(thrift_client_compress_request_on_cpu, false);
  folly::EventBase base;
  ScopedServerInterfaceThread runner(makeFactory());
  auto client = makeStickyClient(runner, &base);
  std::string response;
  // Negotiates custom compression; this first call itself is not compressed.
  client->sync_sendResponse(response, 64);
  const auto& compressor =
      compressorAutoRegistry->getFactory()->getClientCompressor();
  struct Policy {
    bool forceDecode;
    bool accepts;
    bool cpu;
    bool decoded;
  };
  for (const auto& policy : {
           Policy{true, true, false, true},
           Policy{true, false, true, true},
           Policy{false, true, false, false},
           Policy{false, false, true, false},
           Policy{false, false, false, true},
       }) {
    SCOPED_TRACE(
        ::testing::Message()
        << "forceDecode=" << policy.forceDecode
        << ", accepts=" << policy.accepts << ", cpu=" << policy.cpu);
    THRIFT_FLAG_SET_MOCK(
        thrift_client_decode_custom_response_when_skipping_decompression,
        policy.forceDecode);
    THRIFT_FLAG_SET_MOCK(thrift_client_compress_request_on_cpu, policy.cpu);
    const auto before = compressor->getUncompressHistory().size();
    auto state =
        sendRawSendResponse(*client->getChannel(), base, 64, policy.accepts);
    ASSERT_FALSE(state.isException());
    ASSERT_TRUE(state.serializedResponse().buffer);
    ASSERT_EQ(
        policy.decoded ? CompressionAlgorithm::NONE
                       : CompressionAlgorithm::CUSTOM,
        state.header()->getResponseCompressionAlgorithm());
    EXPECT_EQ(
        before + (policy.decoded ? 1 : 0),
        compressor->getUncompressHistory().size());
    if (policy.decoded) {
      EXPECT_EQ(
          "test64", readSendResponseResult(*state.serializedResponse().buffer));
    } else {
      EXPECT_TRUE(
          state.serializedResponse().buffer->to<std::string>().starts_with(
              "magic_prefix_final_"));
    }
  }
}

TEST_F(RocketCustomCompressionSuccess, ChannelExposesNegotiatedCompressor) {
  folly::EventBase base;
  ScopedServerInterfaceThread runner(makeFactory());
  // Not newStickyClient(): that moves the channel to its own IO thread, and
  // getCustomCompressor() must be called on the channel's EventBase thread.
  auto channel =
      makeChannel(folly::AsyncSocket::newSocket(&base, runner.getAddress()));
  auto* rocketChannel = dynamic_cast<RocketClientChannel*>(channel.get());
  ASSERT_NE(nullptr, rocketChannel);

  EXPECT_EQ(nullptr, rocketChannel->getCustomCompressor());

  // The first request carries the compression setup.
  auto state = sendRawSendResponse(*channel, base, 64, false);
  ASSERT_FALSE(state.isException());

  EXPECT_NE(nullptr, rocketChannel->getCustomCompressor());
  EXPECT_EQ(
      compressorAutoRegistry->getFactory()->getClientCompressor(),
      rocketChannel->getCustomCompressor());
}

TEST_F(HeaderOrRocketTest, CapturesUnaryResponseDecompressionPolicy) {
  SCOPE_EXIT {
    THRIFT_FLAG_UNMOCK(thrift_client_compress_request_on_cpu);
  };
  folly::EventBase base;
  ScopedServerInterfaceThread runner(std::make_unique<TestHandler>());
  auto channel =
      makeChannel(folly::AsyncSocket::newSocket(&base, runner.getAddress()));
  struct Policy {
    bool accepts;
    bool cpu;
    CompressionAlgorithm expected;
  };
  for (const auto& policy : {
           Policy{true, false, CompressionAlgorithm::ZSTD},
           Policy{false, true, CompressionAlgorithm::ZSTD},
           Policy{false, false, CompressionAlgorithm::NONE},
       }) {
    SCOPED_TRACE(
        ::testing::Message()
        << "cpu=" << policy.cpu << ", accepts=" << policy.accepts);
    THRIFT_FLAG_SET_MOCK(thrift_client_compress_request_on_cpu, policy.cpu);
    auto state = sendRawSendResponse(
        *channel, base, 64, policy.accepts, /*flipPolicyAfterSend=*/true);
    ASSERT_FALSE(state.isException());
    ASSERT_EQ(
        policy.expected, state.header()->getResponseCompressionAlgorithm());
    if (policy.expected != CompressionAlgorithm::NONE) {
      channel->decompressResponse(state);
    }
    ASSERT_FALSE(state.isException());
    EXPECT_EQ(
        "test64", readSendResponseResult(*state.serializedResponse().buffer));
  }
}

class RocketCustomCompressionWithParams
    : public RocketCustomCompressionTest,
      public ::testing::WithParamInterface<std::tuple<
          TestCustomThriftCompressorFactory::
              GetCustomCompressorNegotiationResponseBehavior,
          TestCustomThriftCompressorFactory::ServerMakeBehavior,
          TestCustomThriftCompressorFactory::ClientMakeBehavior,
          TestCustomCompressor::Behaviors, /*server*/
          TestCustomCompressor::Behaviors, /*client*/
          std::string /*errorPattern*/
          >> {
 public:
  std::string errorPattern_;

  void SetUp() override {
    setupCommon();

    auto
        [negotiationResponseBehavior,
         serverMakeBehavior,
         clientMakeBehavior,
         serverCompressorBehavior,
         clientCompressorBehavior,
         errorPattern] = GetParam();
    errorPattern_ = errorPattern;

    compressorAutoRegistry =
        std::make_unique<TestCustomThriftCompressorFactory::AutoRegistry>(
            std::make_shared<TestCustomThriftCompressorFactory>(
                getCustomCompressorNameForCurrentTestCase(),
                negotiationResponseBehavior,
                serverMakeBehavior,
                clientMakeBehavior,
                serverCompressorBehavior,
                clientCompressorBehavior));
  }
};

class RocketCustomCompressionNegotiationCloseConnection
    : public RocketCustomCompressionWithParams {};

TEST_P(RocketCustomCompressionNegotiationCloseConnection, _) {
  folly::EventBase base;

  ScopedServerInterfaceThread runner(makeFactory());
  auto client = makeStickyClient(
      runner,
      &base); // use a sticky client to ensure we reuse the same connection
              // across requests
  std::string response;

  EXPECT_THROW_RE(
      client->sync_sendResponse(response, 64),
      apache::thrift::transport::TTransportException,
      errorPattern_);

  // channel will be broken after this
  EXPECT_THROW_RE(
      client->sync_sendResponse(response, 64),
      apache::thrift::transport::TTransportException,
      "Connection not open:");
}

INSTANTIATE_TEST_CASE_P(
    RocketCustomCompressionNegotiationCloseConnection,
    RocketCustomCompressionNegotiationCloseConnection,
    ::testing::Values(
        // When client fails to create custom compressor, server wouldn't know
        // it, and there is a potential mismatch between client and server,
        // and thus it is the safest option to close the connection.
        //
        // Technically speaking, the client can choose to use basic compression
        // in the remainer of the connection. However, that is not robust, and
        // is not going to help with server-initiated messages.
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Throw,
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"(Failed to make custom compressor on client due to: exception during client make)"),
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Fail,
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"(Failed to make custom compressor on client.)")));

class RocketCustomCompressionNegotiationGracefulFallback
    : public RocketCustomCompressionWithParams {};

TEST_P(RocketCustomCompressionNegotiationGracefulFallback, _) {
  folly::EventBase base;

  ScopedServerInterfaceThread runner(makeFactory());
  auto client = makeStickyClient(
      runner,
      &base); // use a sticky client to ensure we reuse the same connection
              // across requests

  std::string response;

  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  // subsequent requests on the same connection should still be successful,
  // using basic compression as fallback, even though the request is still
  // requesting 'CUSTOM' compression.
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");
}

INSTANTIATE_TEST_CASE_P(
    RocketCustomCompressionNegotiationGracefulFallback,
    RocketCustomCompressionNegotiationGracefulFallback,
    ::testing::Values(
        // When negotiation fails or throws, it means the server does not
        // recognize the custom compressor. It will fall back to basic
        // compression in that case.
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Fail,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Unreachable,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Unreachable,
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"()"),
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Throw,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Unreachable,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Unreachable,
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"()"),
        // When server fails to create a custom compressor (or throws),
        // it will behave as if it does not recognize the custom
        // compressor at all, so that client will just stick to basic
        // compression afterwards.
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Fail,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Unreachable,
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"()"),
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Throw,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Unreachable,
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"()")
        //
        ));

class RocketCustomCompressionCompressorClientFailures
    : public RocketCustomCompressionWithParams {};

TEST_P(RocketCustomCompressionCompressorClientFailures, _) {
  folly::EventBase base;

  ScopedServerInterfaceThread runner(makeFactory());
  auto client = makeStickyClient(
      runner,
      &base); // use a sticky client to ensure we reuse the same connection
              // across requests

  std::string response;

  // does negotiation successfully
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  // uses custom compression and fails in various ways
  EXPECT_THROW_RE(
      client->sync_sendResponse(response, 64),
      // payload packing / compression is a transport layer feature,
      // so TTransportException makes sense
      apache::thrift::transport::TTransportException,
      errorPattern_);
}

INSTANTIATE_TEST_CASE_P(
    RocketCustomCompressionCompressorClientFailures,
    RocketCustomCompressionCompressorClientFailures,
    ::testing::Values(
        // When client uncompress fails, it is able to get back that error
        // locally. Server wouldn't get anything.
        // But get the following?
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
            /*server*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            /*client*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Throw,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"(Failed to pack request payload: error during compress)"),
        // When client uncompress fails, it is able to get back that error
        // locally.
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
            /*server*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Success,
                TestCustomCompressor::UncompressBehavior::Success),
            /*client*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Success,
                TestCustomCompressor::UncompressBehavior::Throw),
            R"(Failed to unpack payload with custom compression: error during uncompress)")
        //
        ));

class RocketCustomCompressionCompressorServerFailures
    : public RocketCustomCompressionWithParams {};

TEST_P(RocketCustomCompressionCompressorServerFailures, _) {
  folly::EventBase base;

  ScopedServerInterfaceThread runner(makeFactory());
  auto client = makeStickyClient(
      runner,
      &base); // use a sticky client to ensure we reuse the same connection
              // across requests

  std::string response;

  // does negotiation successfully
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  // uses custom compression and fails in various ways
  EXPECT_THROW_RE(
      client->sync_sendResponse(response, 64),
      // It should have been a TTransportException.
      // However, 'RocketThriftRequests' will convert all exception to
      // TApplicationException. So we live with it for now.
      apache::thrift::TApplicationException,
      errorPattern_);
}

INSTANTIATE_TEST_CASE_P(
    RocketCustomCompressionCompressorServerFailures,
    RocketCustomCompressionCompressorServerFailures,
    ::testing::Values(
        // When server fails, it will get an exception, and will
        // attempt to send that exception back to client.
        // Exceptions are not compressed with custom compression, so
        // there is no risk of infinite recursion
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
            /*server*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Unreachable,
                TestCustomCompressor::UncompressBehavior::Throw),
            /*client*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Success,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"(std::runtime_error: error during uncompress)"),
        std::make_tuple(
            TestCustomThriftCompressorFactory::
                GetCustomCompressorNegotiationResponseBehavior::Success,
            TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
            TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
            /*server*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Throw,
                TestCustomCompressor::UncompressBehavior::Success),
            /*client*/
            std::make_tuple(
                TestCustomCompressor::CompressBehavior::Success,
                TestCustomCompressor::UncompressBehavior::Unreachable),
            R"(Failed to pack or send payload due to: error during compress)")
        //
        ));

// Stream payloads are packed on a noexcept path, so a compressor that cannot
// produce output must fail one stream rather than abort the process.
class StreamTestHandler : public TestHandler {
  apache::thrift::ServerStream<int32_t> range(
      int32_t from, int32_t to) override {
    for (int32_t i = from; i <= to; ++i) {
      co_yield int32_t(i);
    }
  }
};

// Reads `range(0, 3)` on the calling thread, failing the test on a stream
// error.
std::vector<int32_t> readRange(Client<TestService>& client) {
  std::vector<int32_t> received;
  std::move(client.sync_range(0, 3))
      .subscribeInline([&](folly::Try<int32_t>&& next) {
        if (next.hasValue()) {
          received.push_back(*next);
        } else if (next.hasException()) {
          ADD_FAILURE() << next.exception().what();
        }
      });
  return received;
}

class RocketCustomCompressionStreamCompressorServerFailure
    : public RocketCustomCompressionTest {
 public:
  std::unique_ptr<AsyncProcessorFactory> makeStreamFactory() {
    return std::make_unique<StreamTestHandler>();
  }

  void SetUp() override {
    setupCommon();

    compressorAutoRegistry =
        std::make_unique<TestCustomThriftCompressorFactory::AutoRegistry>(
            std::make_shared<TestCustomThriftCompressorFactory>(
                getCustomCompressorNameForCurrentTestCase(),
                TestCustomThriftCompressorFactory::
                    GetCustomCompressorNegotiationResponseBehavior::Success,
                TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
                TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
                /*server*/
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Throw,
                    TestCustomCompressor::UncompressBehavior::Success),
                /*client*/
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Unreachable)
                //
                ));
  }
};

TEST_F(RocketCustomCompressionStreamCompressorServerFailure, _) {
  folly::EventBase base;

  ScopedServerInterfaceThread runner(makeStreamFactory());
  auto client = makeStickyClient(runner, &base);

  // Negotiates custom compression on this connection.
  std::string response;
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  // The stream must fail. Reaching the end of the test is the liveness
  // assertion: an escaping throw would abort this binary with the server.
  bool gotError = false;
  try {
    std::move(client->sync_range(0, 10))
        .subscribeInline([&](folly::Try<int32_t>&& next) {
          if (next.hasException()) {
            gotError = true;
          }
        });
  } catch (const std::exception&) {
    // A first-response failure surfaces here, not through the stream.
    gotError = true;
  }
  EXPECT_TRUE(gotError);
}

// With thrift_server_compress_response_on_cpu, the server compresses CUSTOM
// responses on the thread that sends the reply rather than on the connection's
// IO thread. The parameter selects RefactoredRocketServerConnection.
class RocketCustomCompressionServerCompressOnCpu
    : public RocketCustomCompressionTest,
      public testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    THRIFT_FLAG_SET_MOCK(rocket_use_factored_server_connection, GetParam());
    THRIFT_FLAG_SET_MOCK(thrift_server_compress_response_on_cpu, true);
    setupCommon();
    registerCompressor(TestCustomCompressor::CompressBehavior::Success);
  }

  void registerCompressor(TestCustomCompressor::CompressBehavior behavior) {
    compressorAutoRegistry.reset();
    compressorAutoRegistry =
        std::make_unique<TestCustomThriftCompressorFactory::AutoRegistry>(
            std::make_shared<TestCustomThriftCompressorFactory>(
                getCustomCompressorNameForCurrentTestCase(),
                TestCustomThriftCompressorFactory::
                    GetCustomCompressorNegotiationResponseBehavior::Success,
                TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
                TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
                std::make_tuple(
                    behavior,
                    TestCustomCompressor::UncompressBehavior::Success),
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Success)));
  }

  void TearDown() override {
    THRIFT_FLAG_UNMOCK(rocket_use_factored_server_connection);
    THRIFT_FLAG_UNMOCK(thrift_server_compress_response_on_cpu);
    THRIFT_FLAG_UNMOCK(thrift_server_custom_compression_cpu_offload_enabled);
    RocketCustomCompressionTest::TearDown();
  }

  // The first request negotiates CUSTOM; the second gets a CUSTOM response.
  std::vector<bool> secondResponseCompressOnEventBase() {
    folly::EventBase base;
    ScopedServerInterfaceThread runner(makeFactory());
    auto client = makeStickyClient(runner, &base);

    std::string response;
    client->sync_sendResponse(response, 64);
    EXPECT_EQ(response, "test64");
    // The first response is sent before negotiation completes.
    EXPECT_TRUE(compressorAutoRegistry->getFactory()
                    ->getServerCompressor()
                    ->getCompressOnEventBase()
                    .empty());
    client->sync_sendResponse(response, 64);
    EXPECT_EQ(response, "test64");

    return compressorAutoRegistry->getFactory()
        ->getServerCompressor()
        ->getCompressOnEventBase();
  }
};

TEST_P(RocketCustomCompressionServerCompressOnCpu, CompressesOffIoThread) {
  EXPECT_EQ(secondResponseCompressOnEventBase(), std::vector<bool>{false});
}

// A failed CPU compression must leave the response intact for the IO thread,
// which compresses it again.
TEST_P(
    RocketCustomCompressionServerCompressOnCpu,
    CpuFailurePreservesResponseForIoFallback) {
  registerCompressor(TestCustomCompressor::CompressBehavior::ThrowOffEventBase);
  EXPECT_EQ(
      secondResponseCompressOnEventBase(), (std::vector<bool>{false, true}));
}

// The stream's first response goes through compressResponse() like a unary one.
TEST_P(RocketCustomCompressionServerCompressOnCpu, StreamFirstResponse) {
  folly::EventBase base;
  ScopedServerInterfaceThread runner(std::make_unique<StreamTestHandler>());
  auto client = makeStickyClient(runner, &base);

  std::string response;
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  EXPECT_EQ(readRange(*client), (std::vector<int32_t>{0, 1, 2, 3}));

  const auto onEventBase = compressorAutoRegistry->getFactory()
                               ->getServerCompressor()
                               ->getCompressOnEventBase();
  ASSERT_FALSE(onEventBase.empty());
  EXPECT_FALSE(onEventBase.front());
}

TEST_P(RocketCustomCompressionServerCompressOnCpu, KillSwitchCompressesOnIo) {
  THRIFT_FLAG_SET_MOCK(
      thrift_server_custom_compression_cpu_offload_enabled, false);
  EXPECT_EQ(secondResponseCompressOnEventBase(), std::vector<bool>{true});
}

// Declared exceptions are sent through the exception path, which bypasses
// compressResponse(); they must keep the IO thread's ZSTD fallback instead of
// being compressed with CUSTOM.
TEST_P(
    RocketCustomCompressionServerCompressOnCpu,
    DeclaredExceptionNotCustomCompressed) {
  struct Handler
      : public ServiceHandler<
            apache::thrift::detail::test::TestRequestResponseService> {
    void canThrow() override {
      throw apache::thrift::detail::test::RRDeclaredException{"declared error"};
    }
  };

  folly::EventBase base;
  ScopedServerInterfaceThread runner(std::make_shared<Handler>());
  auto client = runner.newStickyClient<
      Client<apache::thrift::detail::test::TestRequestResponseService>>(
      &base, [this](folly::AsyncSocket::UniquePtr socket) {
        return makeChannel(std::move(socket));
      });

  // The first request negotiates CUSTOM; the second is eligible for it.
  for (int i = 0; i < 2; ++i) {
    EXPECT_THROW(
        client->sync_canThrow(),
        apache::thrift::detail::test::RRDeclaredException);
  }
  EXPECT_TRUE(compressorAutoRegistry->getFactory()
                  ->getServerCompressor()
                  ->getCompressHistory()
                  .empty());
}

INSTANTIATE_TEST_SUITE_P(
    ,
    RocketCustomCompressionServerCompressOnCpu,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "RefactoredConnection" : "Connection";
    });

// Non-CUSTOM codecs must keep compressing responses through the folly codec
// path, now that the same function can also call a CustomCompressor.
class RocketStandardCodecServerCompressOnCpu
    : public HeaderOrRocketTest,
      public testing::WithParamInterface<CompressionAlgorithm> {
 protected:
  void SetUp() override {
    THRIFT_FLAG_SET_MOCK(thrift_server_compress_response_on_cpu, true);
    // Send even this small response to the CPU thread.
    THRIFT_FLAG_SET_MOCK(thrift_server_min_cpu_compression_payload_size, 0);
  }

  void TearDown() override {
    THRIFT_FLAG_UNMOCK(thrift_server_compress_response_on_cpu);
    THRIFT_FLAG_UNMOCK(thrift_server_min_cpu_compression_payload_size);
  }
};

TEST_P(RocketStandardCodecServerCompressOnCpu, ResponseIsCompressedAndDecodes) {
  folly::EventBase base;
  ScopedServerInterfaceThread runner(std::make_unique<TestHandler>());
  auto channel = RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&base, runner.getAddress()));
  CompressionConfig config;
  if (GetParam() == CompressionAlgorithm::ZSTD) {
    config.codecConfig().ensure().set_zstdConfig();
  } else {
    config.codecConfig().ensure().set_zlibConfig();
  }
  channel->setDesiredCompressionConfig(config);

  auto state =
      sendRawSendResponse(*channel, base, 64, /*acceptsCompressed=*/true);
  ASSERT_FALSE(state.isException());
  ASSERT_EQ(GetParam(), state.header()->getResponseCompressionAlgorithm());

  channel->decompressResponse(state);
  ASSERT_FALSE(state.isException());
  EXPECT_EQ(
      "test64", readSendResponseResult(*state.serializedResponse().buffer));
}

INSTANTIATE_TEST_SUITE_P(
    ,
    RocketStandardCodecServerCompressOnCpu,
    testing::Values(CompressionAlgorithm::ZSTD, CompressionAlgorithm::ZLIB),
    [](const testing::TestParamInfo<CompressionAlgorithm>& info) {
      return info.param == CompressionAlgorithm::ZSTD ? "Zstd" : "Zlib";
    });

// Calls THeader::setDesiredResponseCompressionConfig on every request
// (generated clients do not expose the header), then forwards to the real
// channel.
class ResponseCompressionConfigChannel : public RequestChannel {
 public:
  ResponseCompressionConfigChannel(
      ClientChannel::Ptr channel, CompressionConfig responseConfig)
      : channel_(std::move(channel)),
        responseConfig_(std::move(responseConfig)) {}

  void sendRequestResponse(
      const RpcOptions& rpcOptions,
      MethodMetadata&& methodMetadata,
      SerializedRequest&& request,
      std::shared_ptr<transport::THeader> header,
      RequestClientCallback::Ptr callback,
      std::unique_ptr<folly::IOBuf> frameworkMetadata) override {
    header->setDesiredResponseCompressionConfig(responseConfig_);
    channel_->sendRequestResponse(
        rpcOptions,
        std::move(methodMetadata),
        std::move(request),
        std::move(header),
        std::move(callback),
        std::move(frameworkMetadata));
  }

  void setCloseCallback(CloseCallback* callback) override {
    channel_->setCloseCallback(callback);
  }

  folly::EventBase* getEventBase() const override {
    return channel_->getEventBase();
  }

  uint16_t getProtocolId() override { return channel_->getProtocolId(); }

 private:
  ClientChannel::Ptr channel_;
  CompressionConfig responseConfig_;
};

// An empty response compression config asks the server not to compress the
// response. The client records the response size before and after
// decompression; they match only when the response was not compressed.
class EmptyResponseConfigTest : public RocketCustomCompressionTest {
 protected:
  void SetUp() override {
    // The size comparison needs the client to decompress on the IO thread.
    THRIFT_FLAG_SET_MOCK(thrift_client_compress_request_on_cpu, false);
    setupCommon();
    compressorAutoRegistry =
        std::make_unique<TestCustomThriftCompressorFactory::AutoRegistry>(
            std::make_shared<TestCustomThriftCompressorFactory>(
                getCustomCompressorNameForCurrentTestCase(),
                TestCustomThriftCompressorFactory::
                    GetCustomCompressorNegotiationResponseBehavior::Success,
                TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
                TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Success),
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Success)));
  }

  void TearDown() override {
    THRIFT_FLAG_UNMOCK(thrift_client_compress_request_on_cpu);
    RocketCustomCompressionTest::TearDown();
  }

  // The first request negotiates CUSTOM; the second is CUSTOM-compressed.
  static RpcTransportStats secondResponseStats(
      Client<TestService>& client, folly::EventBase& base) {
    std::string response;
    client.sync_sendResponse(response, 64);

    folly::Promise<RpcTransportStats> promise;
    auto stats = promise.getSemiFuture();
    client.sendResponse(
        std::make_unique<FunctionReplyCallback>(
            [&promise](ClientReceiveState&& state) {
              std::string result;
              EXPECT_FALSE(
                  Client<TestService>::recv_wrapped_sendResponse(
                      result, state));
              EXPECT_EQ(result, "test64");
              promise.setValue(state.getRpcTransportStats());
            }),
        64);
    return std::move(stats).via(&base).getVia(&base);
  }
};

// An empty response config gets an uncompressed response from a real server.
// Two clients are used: clientResponseCompressed is the control and
// clientResponsePlain the test.
// Both clients negotiate CUSTOM; only clientResponsePlain sets the empty
// response compression config. Wire size == decompressed size means no
// compression; the control proves the measurement can tell the difference.
TEST_F(EmptyResponseConfigTest, EmptyResponseConfigIsUncompressed) {
  folly::EventBase base;
  ScopedServerInterfaceThread runner(makeFactory());

  // No response config: the response follows the request codec (CUSTOM).
  auto clientResponseCompressed = runner.newStickyClient<Client<TestService>>(
      &base, [this](folly::AsyncSocket::UniquePtr socket) {
        return makeChannel(std::move(socket));
      });
  // Empty response config on every request.
  auto clientResponsePlain = runner.newStickyClient<Client<TestService>>(
      &base, [this](folly::AsyncSocket::UniquePtr socket) {
        return RequestChannel::Ptr(new ResponseCompressionConfigChannel(
            makeChannel(std::move(socket)), CompressionConfig{}));
      });

  // Control: the measurement detects a compressed response.
  auto compressed = secondResponseStats(*clientResponseCompressed, base);
  ASSERT_NE(
      compressed.responseWireSizeBytes, compressed.responseSerializedSizeBytes);

  auto plain = secondResponseStats(*clientResponsePlain, base);
  EXPECT_EQ(plain.responseWireSizeBytes, plain.responseSerializedSizeBytes);
}

#if FOLLY_HAS_COROUTINES

// Sink payloads are packed on a noexcept path, so a compressor that cannot
// produce output must fail one sink rather than abort the process.
class SinkTestHandler : public TestHandler {
  folly::coro::movable_task<SinkConsumer<int32_t, int32_t>> co_sumSink()
      override {
    SinkConsumer<int32_t, int32_t> sink;
    sink.consumer = [](folly::coro::AsyncGenerator<int32_t&&> gen)
        -> folly::coro::movable_task<int32_t> {
      int32_t sum = 0;
      while (auto val = co_await gen.next()) {
        sum += *val;
      }
      co_return sum;
    };
    sink.bufferSize = 10;
    co_return sink;
  }
};

class RocketCustomCompressionThrowingServerCompressor
    : public RocketCustomCompressionTest {
 public:
  void SetUp() override {
    setupCommon();

    compressorAutoRegistry =
        std::make_unique<TestCustomThriftCompressorFactory::AutoRegistry>(
            std::make_shared<TestCustomThriftCompressorFactory>(
                getCustomCompressorNameForCurrentTestCase(),
                TestCustomThriftCompressorFactory::
                    GetCustomCompressorNegotiationResponseBehavior::Success,
                TestCustomThriftCompressorFactory::ServerMakeBehavior::Success,
                TestCustomThriftCompressorFactory::ClientMakeBehavior::Success,
                /*server*/
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Throw,
                    TestCustomCompressor::UncompressBehavior::Success),
                /*client*/
                std::make_tuple(
                    TestCustomCompressor::CompressBehavior::Success,
                    TestCustomCompressor::UncompressBehavior::Unreachable)
                //
                ));
  }

  template <typename Service>
  auto makeCoroClient(ScopedServerInterfaceThread& runner) {
    // Callbacks are delivered on the global CPU executor so the interaction can
    // be driven from folly::coro::blockingWait.
    return runner.newStickyClient<Client<Service>>(
        folly::getGlobalCPUExecutor().get(),
        [&](auto socket) mutable { return makeChannel(std::move(socket)); });
  }
};

class RocketCustomCompressionSinkCompressorServerFailure
    : public RocketCustomCompressionThrowingServerCompressor {};

TEST_F(RocketCustomCompressionSinkCompressorServerFailure, _) {
  ScopedServerInterfaceThread runner(std::make_shared<SinkTestHandler>());
  auto client = makeCoroClient<TestService>(runner);

  // Negotiates custom compression on this connection. The first request on a
  // connection is not itself custom compressed.
  std::string response;
  client->sync_sendResponse(response, 64);
  EXPECT_EQ(response, "test64");

  // The sink must fail with the error the server encoded into the error frame.
  // Reaching the end of the test is an additional liveness assertion: an
  // escaping throw would abort this binary with the server.
  auto result = folly::coro::blockingWait(
      folly::coro::co_awaitTry([&]() -> folly::coro::movable_task<void> {
        auto consumer = co_await client->co_sumSink();
        co_await consumer.sink([]() -> folly::coro::AsyncGenerator<int32_t&&> {
          for (int32_t i = 1; i <= 5; ++i) {
            co_yield int32_t(i);
          }
        }());
      }()));

  ASSERT_TRUE(result.hasException<TApplicationException>());
  EXPECT_THAT(
      result.exception().what().toStdString(),
      testing::HasSubstr(
          "Failed to pack sink payload: std::runtime_error: error during compress"));
}

// BiDi payloads are packed on a noexcept path as well.
class BiDiTestHandler
    : public ServiceHandler<apache::thrift::detail::test::TestBiDiService> {
  folly::coro::movable_task<StreamTransformation<std::string, std::string>>
  co_echo() override {
    co_return StreamTransformation<std::string, std::string>{
        [](folly::coro::AsyncGenerator<std::string&&> input)
            -> folly::coro::AsyncGenerator<std::string&&> {
          while (auto item = co_await input.next()) {
            co_yield std::move(*item);
          }
        }};
  }
};

class RocketCustomCompressionBiDiCompressorServerFailure
    : public RocketCustomCompressionThrowingServerCompressor {};

TEST_F(RocketCustomCompressionBiDiCompressorServerFailure, _) {
  ScopedServerInterfaceThread runner(std::make_shared<BiDiTestHandler>());
  auto client =
      makeCoroClient<apache::thrift::detail::test::TestBiDiService>(runner);

  auto runEcho = [&]() -> folly::coro::movable_task<void> {
    auto stream = co_await client->co_echo();
    co_await std::move(stream.sink)
        .sink(
            folly::coro::co_invoke(
                []() -> folly::coro::AsyncGenerator<std::string&&> {
                  co_yield "hello";
                }));
    auto gen = std::move(stream.stream).toAsyncGenerator();
    while (co_await gen.next()) {
    }
  };

  // TestBiDiService has no unary method, so the first interaction performs the
  // custom compression negotiation.
  folly::coro::blockingWait(folly::coro::co_awaitTry(runEcho()));

  // The next one must fail with the error the server encoded into the error
  // frame. Reaching the end of the test is an additional liveness assertion: an
  // escaping throw would abort this binary with the server.
  auto result = folly::coro::blockingWait(folly::coro::co_awaitTry(runEcho()));

  ASSERT_TRUE(result.hasException<TApplicationException>());
  EXPECT_THAT(
      result.exception().what().toStdString(),
      testing::HasSubstr(
          "Failed to pack bidi payload: std::runtime_error: error during compress"));
}

#endif // FOLLY_HAS_COROUTINES

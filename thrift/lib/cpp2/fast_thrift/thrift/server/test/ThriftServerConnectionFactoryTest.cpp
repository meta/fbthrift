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

#include <thrift/lib/cpp2/fast_thrift/thrift/server/ThriftServerConnectionFactory.h>

#include <functional>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/EventBase.h>
#include <folly/logging/LogCategory.h>
#include <folly/logging/LogMessage.h>
#include <folly/logging/LoggerDB.h>
#include <folly/logging/testing/TestLogHandler.h>
#include <folly/portability/GMock.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineSpec.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/frame/FrameType.h>
#include <thrift/lib/cpp2/fast_thrift/frame/read/FrameParser.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/FrameHeaders.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/FrameWriter.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/handler/FragmentCompletionTracker.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/handler/InlineFrameFragmentationHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/common/RocketTransportLifecycle.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/server/RocketServerEventFactory.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/common/RequestMetadata.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/RocketServerPipeline.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ApplicationPipelineRequest.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/CachedEkmExtension.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/event_handler/Cpp2BridgeExtension.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/event_handler/Cpp2ContextAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/extension/ThriftConnectionExtension.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/extension/ThriftExtensionPipelineHandler.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/framework/FastServerModule.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponseMetadata.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponsePayloads.h>
#include <thrift/lib/cpp2/fast_thrift/transport/test/TestAsyncTransport.h>
#include <thrift/lib/cpp2/server/Cpp2ConnContext.h>

namespace {
struct EkmCaptureProbe {
  int captures{0};
  int adapters{0};
  bool failCapture{false};
  bool failCaptureAllocation{false};
};
EkmCaptureProbe* ekmCaptureProbe = nullptr;
constexpr folly::StringPiece kFactoryEkmLabel{"factory-ekm"};
constexpr uint16_t kFactoryEkmLength = 32;
} // namespace

namespace apache::thrift::detail {
THRIFT_PLUGGABLE_FUNC_SET_TEST(
    std::vector<EkmInfo>, populateCachedEkms, const folly::AsyncTransport&) {
  if (ekmCaptureProbe == nullptr) {
    return {};
  }
  ++ekmCaptureProbe->captures;
  if (ekmCaptureProbe->failCaptureAllocation) {
    throw std::bad_alloc{};
  }
  if (ekmCaptureProbe->failCapture) {
    throw std::runtime_error("test EKM capture failure");
  }
  std::vector<EkmInfo> entries;
  entries.push_back(
      EkmInfo{
          .label = kFactoryEkmLabel.str(),
          .length = kFactoryEkmLength,
          .buf = folly::IOBuf::copyBuffer("captured-ekm")});
  return entries;
}
} // namespace apache::thrift::detail

namespace apache::thrift::fast_thrift::thrift::server::test {
namespace {

using namespace testing;

class TestAppAdapterFactory final : public ThriftServerAppAdapterFactory {
 public:
  ThriftServerAppAdapter::Ptr getAppAdapter(
      std::shared_ptr<ThriftServerAppAdapterFactory>) override {
    return ThriftServerAppAdapter::Ptr{new ThriftServerAppAdapter()};
  }

  void populateMethodMetadata(
      ThriftServerMethodMetadataRegistry&) const override {}
};

struct LifecycleCounts {
  int builderCalls{0};
  int handlerAdded{0};
  int handlerRemoved{0};
  int handlerDestroyed{0};
  int transportStarted{0};
  int transportDisconnected{0};
  int transportDestroyed{0};
};

class TestTransportOwner {
 public:
  TestTransportOwner(
      folly::AsyncTransport::UniquePtr socket, LifecycleCounts& counts)
      : socket_(std::move(socket)), counts_(counts) {}

  ~TestTransportOwner() { ++counts_.transportDestroyed; }

  void start() noexcept { ++counts_.transportStarted; }

  void disconnect(folly::exception_wrapper&&) noexcept {
    ++counts_.transportDisconnected;
    socket_->close();
  }

 private:
  folly::AsyncTransport::UniquePtr socket_;
  LifecycleCounts& counts_;
};

class TestNegotiationHandler {
 public:
  explicit TestNegotiationHandler(LifecycleCounts& counts) : counts_(counts) {}
  ~TestNegotiationHandler() { ++counts_.handlerDestroyed; }

  void handlerAdded(channel_pipeline::detail::StaticHandlerContext&) noexcept {
    ++counts_.handlerAdded;
  }

  void handlerRemoved(
      channel_pipeline::detail::StaticHandlerContext&) noexcept {
    ++counts_.handlerRemoved;
  }

  void onPipelineActive(
      channel_pipeline::detail::StaticHandlerContext&) noexcept {}
  void onPipelineInactive(
      channel_pipeline::detail::StaticHandlerContext&) noexcept {}
  void onReadReady(channel_pipeline::detail::StaticHandlerContext&) noexcept {}
  channel_pipeline::Result onRead(
      channel_pipeline::detail::StaticHandlerContext& ctx,
      channel_pipeline::TypeErasedBox&& message) noexcept {
    return ctx.fireRead(std::move(message));
  }
  void onException(
      channel_pipeline::detail::StaticHandlerContext& ctx,
      folly::exception_wrapper&& error) noexcept {
    ctx.fireException(std::move(error));
  }

 private:
  LifecycleCounts& counts_;
};

folly::AsyncTransport::UniquePtr makeTransport(folly::EventBase& eventBase) {
  return folly::AsyncTransport::UniquePtr(
      new transport::test::TestAsyncTransport(&eventBase));
}

void injectFrame(
    transport::test::TestAsyncTransport& transport,
    std::unique_ptr<folly::IOBuf> frame) {
  const auto length = frame->computeChainDataLength();
  auto prefix = folly::IOBuf::create(frame::kMetadataLengthSize);
  auto* bytes = prefix->writableData();
  bytes[0] = static_cast<uint8_t>(length >> 16);
  bytes[1] = static_cast<uint8_t>(length >> 8);
  bytes[2] = static_cast<uint8_t>(length);
  prefix->append(frame::kMetadataLengthSize);
  prefix->appendChain(std::move(frame));
  transport.injectReadData(std::move(prefix));
}

ThriftServerConnectionFactoryConfig makeConfig() {
  ThriftServerConnectionFactoryConfig config;
  config.handler = std::make_shared<TestAppAdapterFactory>();
  return config;
}

struct ApplicationObservation {
  int activations{0};
  int deactivations{0};
  std::vector<std::string> requests;
  bool deferReply{false};
  std::optional<ApplicationPipelineRequestMessage> pendingRequest;
};

channel_pipeline::Result replyToApplicationRequest(
    ApplicationPipelineRequestMessage&& incoming) {
  auto metadata = std::make_unique<ResponseRpcMetadata>();
  fillSuccessResponseMetadata(*metadata);
  auto response = makeResponseMessage(
      incoming.request.streamId,
      folly::IOBuf::copyBuffer("reply"),
      std::move(metadata));
  response.requestContext = std::move(incoming.request.requestContext);
  return std::move(incoming.reply)
      .fireWrite(channel_pipeline::erase_and_box(std::move(response)));
}

class RecordingApplication {
 public:
  explicit RecordingApplication(ApplicationObservation& observation)
      : observation_(observation) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {
    ++observation_.activations;
  }
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {
    ++observation_.deactivations;
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onException(Context&, folly::exception_wrapper&&) noexcept {}

  template <typename Context>
  channel_pipeline::Result onRead(
      Context&, channel_pipeline::TypeErasedBox&& message) noexcept {
    auto incoming = message.take<ApplicationPipelineRequestMessage>();
    observation_.requests.emplace_back(
        incoming.request.requestContext->getMethodName());
    if (observation_.deferReply) {
      observation_.pendingRequest.emplace(std::move(incoming));
      return channel_pipeline::Result::Success;
    }
    return replyToApplicationRequest(std::move(incoming));
  }

 private:
  ApplicationObservation& observation_;
};

HANDLER_TAG(recording_application);

channel_pipeline::PipelineOwner buildRecordingApplication(
    channel_pipeline::EvbExecutionDomain domain,
    ApplicationObservation& observation) {
  return channel_pipeline::PipelineSpec()
      .add<RecordingApplication>(
          recording_application_tag, std::ref(observation))
      .build(std::move(domain));
}

class EkmCheckingAdapterFactory final : public ThriftServerAppAdapterFactory {
 public:
  EkmCheckingAdapterFactory(EkmCaptureProbe& probe, int expectedCaptures)
      : probe_(probe), expectedCaptures_(expectedCaptures) {}

  ThriftServerAppAdapter::Ptr getAppAdapter(
      std::shared_ptr<ThriftServerAppAdapterFactory>) override {
    ++probe_.adapters;
    EXPECT_EQ(probe_.captures, expectedCaptures_);
    return ThriftServerAppAdapter::Ptr{new ThriftServerAppAdapter()};
  }

  void populateMethodMetadata(
      ThriftServerMethodMetadataRegistry&) const override {}

 private:
  EkmCaptureProbe& probe_;
  int expectedCaptures_;
};

struct RequiresEkmExtension {
  static constexpr bool kUsesCachedEkms = true;
  RequestVerdict onRequest(const ThriftRequestView&) noexcept {
    return RequestVerdict::proceed();
  }
};

class EkmFactoryTest : public ::testing::Test {
 protected:
  void SetUp() override { ekmCaptureProbe = &probe_; }
  void TearDown() override { ekmCaptureProbe = nullptr; }

  ThriftServerConnectionFactoryConfig cacheConfig(int expectedCaptures) {
    auto config = makeConfig();
    config.handler =
        std::make_shared<EkmCheckingAdapterFactory>(probe_, expectedCaptures);
    config.requiresCachedEkms = true;
    ExtensionLayoutBuilder builder;
    builder.addOwned<CachedEkmExtension::ConnState>(CachedEkmExtension::kId);
    config.connExtensionLayout =
        std::make_shared<const ExtensionLayout>(std::move(builder).build());
    return config;
  }

  folly::EventBase eventBase_;
  EkmCaptureProbe probe_;
  const folly::SocketAddress address_{"127.0.0.1", 4321};
};

template <typename Factory>
class BridgeEkmFactoryTest : public EkmFactoryTest {};

using BridgeEkmFactoryTypes = ::testing::
    Types<ThriftServerConnectionFactory, DynamicThriftServerConnectionFactory>;
TYPED_TEST_SUITE(BridgeEkmFactoryTest, BridgeEkmFactoryTypes);

TYPED_TEST(BridgeEkmFactoryTest, BridgeOwnsCacheDespiteNativeRequirement) {
  for (const bool preregisterNativeCache : {false, true}) {
    SCOPED_TRACE(preregisterNativeCache);
    const int capturesBefore = this->probe_.captures;
    const int adaptersBefore = this->probe_.adapters;
    auto config = this->cacheConfig(capturesBefore);
    ExtensionLayoutBuilder builder;
    builder.add(Cpp2BridgeExtension::kId);
    if (preregisterNativeCache) {
      builder.addOwned<CachedEkmExtension::ConnState>(CachedEkmExtension::kId);
    }
    config.connExtensionLayout =
        std::make_shared<const ExtensionLayout>(std::move(builder).build());
    auto module = StaticFastServerModule("bridge_cache_requirement")
                      .addThriftExtension<RequiresEkmExtension>();
    config.thriftPipelineRegistrations.push_back(
        std::move(module).registration());
    TypeParam factory(std::move(config));

    EXPECT_EQ(factory.getPreStopTLSEkmCapture().capture, nullptr);
    auto connection = factory.getConnection(
        makeTransport(this->eventBase_), this->address_, nullptr);
    EXPECT_EQ(this->probe_.captures, capturesBefore);
    EXPECT_EQ(this->probe_.adapters, adaptersBefore + 1);
    EXPECT_TRUE(connection.connContext->extensionSlots().installed(
        Cpp2BridgeExtension::kId));
    EXPECT_FALSE(connection.connContext->extensionSlots().installed(
        CachedEkmExtension::kId));
    EXPECT_EQ(
        connection.connContext->template tryState<CachedEkmExtension>(),
        nullptr);
    EXPECT_EQ(
        connection.connContext->getCachedEkm(
            kFactoryEkmLabel, kFactoryEkmLength),
        nullptr);

    Cpp2ConnContextAdapter bridge(connection.connContext, {});
    EXPECT_EQ(this->probe_.captures, capturesBefore + 1);
    const ThriftConnectionView view(*connection.connContext);
    const std::string_view label(
        kFactoryEkmLabel.data(), kFactoryEkmLabel.size());
    auto cached = view.cachedEkm(label, kFactoryEkmLength);
    ASSERT_NE(cached, nullptr);
    EXPECT_EQ(cached->to<std::string>(), "captured-ekm");
    bridge.connectionClosed();
    EXPECT_EQ(bridge.get().getTransport(), nullptr);
    auto closed = view.cachedEkm(label, kFactoryEkmLength);
    ASSERT_NE(closed, nullptr);
    EXPECT_EQ(closed->data(), cached->data());
    EXPECT_EQ(this->probe_.captures, capturesBefore + 1);
  }
}

TEST_F(EkmFactoryTest, CapturesBeforeAdapterConstructionWithoutRequests) {
  ThriftServerConnectionFactory factory(cacheConfig(1));
  auto connection =
      factory.getConnection(makeTransport(eventBase_), address_, nullptr);

  EXPECT_EQ(probe_.captures, 1);
  EXPECT_EQ(probe_.adapters, 1);
  auto cached =
      connection.connContext->getCachedEkm(kFactoryEkmLabel, kFactoryEkmLength);
  ASSERT_NE(cached, nullptr);
  EXPECT_EQ(cached->to<std::string>(), "captured-ekm");
}

TEST_F(EkmFactoryTest, NoRequirementSkipsCaptureAndCacheStorage) {
  auto config = cacheConfig(0);
  config.requiresCachedEkms = false;
  ThriftServerConnectionFactory factory(std::move(config));
  auto connection =
      factory.getConnection(makeTransport(eventBase_), address_, nullptr);

  EXPECT_EQ(probe_.captures, 0);
  EXPECT_EQ(probe_.adapters, 1);
  EXPECT_EQ(connection.connContext->tryState<CachedEkmExtension>(), nullptr);
  EXPECT_EQ(factory.getPreStopTLSEkmCapture().capture, nullptr);
}

TEST_F(EkmFactoryTest, FactoryCaptureIsAdoptedWithoutAnotherExport) {
  ThriftServerConnectionFactory factory(cacheConfig(1));
  auto socket = makeTransport(eventBase_);
  auto capture = factory.getPreStopTLSEkmCapture();
  ASSERT_NE(capture.capture, nullptr);
  auto peer = std::make_unique<connection::PeerSecurityInfo>();
  peer->securityProtocol = "stopTLS";
  peer->capturedEkms.emplace(capture.capture(capture.owner, *socket));
  auto* original = peer->capturedEkms->front().buf.get();
  auto connection =
      factory.getConnection(std::move(socket), address_, std::move(peer));

  EXPECT_EQ(probe_.captures, 1);
  EXPECT_EQ(probe_.adapters, 1);
  const auto* cache = connection.connContext->tryState<CachedEkmExtension>();
  ASSERT_NE(cache, nullptr);
  ASSERT_NE(cache->begin(), cache->end());
  EXPECT_EQ(cache->begin()->buf.get(), original);
  EXPECT_EQ(connection.connContext->getSecurityProtocol(), "stopTLS");
}

TEST_F(EkmFactoryTest, CapturedEmptyCacheIsNotRecaptured) {
  ThriftServerConnectionFactory factory(cacheConfig(0));
  auto peer = std::make_unique<connection::PeerSecurityInfo>();
  peer->capturedEkms.emplace();
  auto connection = factory.getConnection(
      makeTransport(eventBase_), address_, std::move(peer));

  EXPECT_EQ(probe_.captures, 0);
  EXPECT_EQ(probe_.adapters, 1);
  const auto* cache = connection.connContext->tryState<CachedEkmExtension>();
  ASSERT_NE(cache, nullptr);
  EXPECT_EQ(cache->begin(), cache->end());
}

TEST_F(EkmFactoryTest, BorrowedCacheSlotDoesNotEnableCapture) {
  ExtensionLayoutBuilder builder;
  builder.add(CachedEkmExtension::kId);
  auto config = cacheConfig(0);
  config.connExtensionLayout =
      std::make_shared<const ExtensionLayout>(std::move(builder).build());
  ThriftServerConnectionFactory factory(std::move(config));
  auto connection =
      factory.getConnection(makeTransport(eventBase_), address_, nullptr);

  EXPECT_EQ(probe_.captures, 0);
  EXPECT_TRUE(connection.connContext->extensionSlots().installed(
      CachedEkmExtension::kId));
  EXPECT_EQ(connection.connContext->tryState<CachedEkmExtension>(), nullptr);
  EXPECT_EQ(factory.getPreStopTLSEkmCapture().capture, nullptr);
}

TEST_F(EkmFactoryTest, ExtensionRequirementNeedsExplicitCacheRegistration) {
  for (const bool registerCache : {false, true}) {
    SCOPED_TRACE(registerCache);
    const int expectedCaptures = probe_.captures + (registerCache ? 1 : 0);
    auto config = cacheConfig(expectedCaptures);
    if (!registerCache) {
      config.connExtensionLayout.reset();
    }
    config.requiresCachedEkms = false;
    auto registration = makeThriftExtensionHandlerFactory<RequiresEkmExtension>(
        channel_pipeline::fnv1a_hash("test_cache_extension"));
    EXPECT_TRUE(registration.requiresCachedEkms());
    config.thriftPipelineRegistrations.emplace_back(std::move(registration));
    ThriftServerConnectionFactory factory(std::move(config));
    auto connection =
        factory.getConnection(makeTransport(eventBase_), address_, nullptr);

    EXPECT_EQ(probe_.captures, expectedCaptures);
    EXPECT_EQ(
        connection.connContext->extensionSlots().installed(
            CachedEkmExtension::kId),
        registerCache);
    EXPECT_EQ(
        connection.connContext->tryState<CachedEkmExtension>() != nullptr,
        registerCache);
    EXPECT_EQ(
        factory.getPreStopTLSEkmCapture().capture != nullptr, registerCache);
  }
}

TEST_F(EkmFactoryTest, TypedSegmentRequirementDoesNotRegisterNativeCache) {
  auto config = cacheConfig(0);
  config.connExtensionLayout.reset();
  config.requiresCachedEkms = false;
  auto module = StaticFastServerModule("test_cache_segment")
                    .addThriftExtension<RequiresEkmExtension>();
  EXPECT_TRUE(module.requiresCachedEkms());
  auto registration = std::move(module).registration();
  EXPECT_TRUE(registration.requiresCachedEkms());
  config.thriftPipelineRegistrations.push_back(std::move(registration));
  ThriftServerConnectionFactory factory(std::move(config));
  auto connection =
      factory.getConnection(makeTransport(eventBase_), address_, nullptr);

  EXPECT_EQ(probe_.captures, 0);
  EXPECT_FALSE(connection.connContext->extensionSlots().installed(
      CachedEkmExtension::kId));
  EXPECT_EQ(connection.connContext->tryState<CachedEkmExtension>(), nullptr);
  EXPECT_EQ(factory.getPreStopTLSEkmCapture().capture, nullptr);
}

TEST_F(EkmFactoryTest, DynamicRawRequirementDoesNotRegisterNativeCache) {
  using Adapter = ThriftExtensionPipelineHandler<
      RequiresEkmExtension,
      ThriftPipelineHandlerContext>;
  auto config = cacheConfig(0);
  config.connExtensionLayout.reset();
  config.requiresCachedEkms = false;
  auto registration = ThriftPipelineHandlerFactory(
      [](ExtensionStateStore& store) {
        return channel_pipeline::detail::makeHandlerNode<Adapter>(
            channel_pipeline::fnv1a_hash("test_dynamic_cache_extension"),
            std::make_unique<Adapter>(store));
      },
      true);
  EXPECT_TRUE(registration.requiresCachedEkms());
  config.thriftPipelineRegistrations.emplace_back(std::move(registration));
  DynamicThriftServerConnectionFactory factory(std::move(config));
  auto connection =
      factory.getConnection(makeTransport(eventBase_), address_, nullptr);

  EXPECT_EQ(probe_.captures, 0);
  EXPECT_FALSE(connection.connContext->extensionSlots().installed(
      CachedEkmExtension::kId));
  EXPECT_EQ(connection.connContext->tryState<CachedEkmExtension>(), nullptr);
  EXPECT_EQ(factory.getPreStopTLSEkmCapture().capture, nullptr);
}

TEST_F(EkmFactoryTest, CaptureFailurePreventsAdapterConstruction) {
  ThriftServerConnectionFactory factory(cacheConfig(1));
  probe_.failCapture = true;
  EXPECT_THROW(
      factory.getConnection(makeTransport(eventBase_), address_, nullptr),
      connection::CachedEkmCaptureFailure);
  EXPECT_EQ(probe_.captures, 1);
  EXPECT_EQ(probe_.adapters, 0);
}

TEST_F(EkmFactoryTest, AcceptDropsConnectionOnCaptureAllocationFailure) {
  ThriftServerConnectionFactory factory(cacheConfig(3));
  probe_.failCaptureAllocation = true;

  EXPECT_FALSE(factory.tryGetConnectionForAccept(
      makeTransport(eventBase_), address_, nullptr));
  EXPECT_THROW(
      factory.getConnection(makeTransport(eventBase_), address_, nullptr),
      std::bad_alloc);
  EXPECT_EQ(probe_.captures, 2);
  EXPECT_EQ(probe_.adapters, 0);

  probe_.failCaptureAllocation = false;
  auto connection = factory.tryGetConnectionForAccept(
      makeTransport(eventBase_), address_, nullptr);
  ASSERT_TRUE(connection);
  EXPECT_EQ(probe_.adapters, 1);
  EXPECT_NE(connection->connContext->tryState<CachedEkmExtension>(), nullptr);
}

TEST(ThriftServerConnectionFactoryTest, DefaultBuildsNativeRocketTransport) {
  folly::EventBase eventBase;
  ThriftServerConnectionFactory factory(makeConfig());

  auto connection = factory.getConnection(
      makeTransport(eventBase),
      folly::SocketAddress("127.0.0.1", 1234),
      nullptr);

  const auto& rocketConnection =
      connection.thriftTransportAdapter->rocketConnection();
  EXPECT_NE(rocketConnection.transportHandler, nullptr);
  EXPECT_TRUE(rocketConnection.pipeline);
  EXPECT_FALSE(rocketConnection.transportLifecycle);
}

TEST(ThriftServerConnectionFactoryTest, RepliesFromApplicationPerConnection) {
  folly::EventBase firstEventBase;
  folly::EventBase secondEventBase;
  ApplicationObservation firstApplication;
  ApplicationObservation secondApplication;
  std::vector<folly::EventBase*> applicationEventBases;
  ThriftServerConnectionFactoryConfig config;
  config.enableCancellation = true;
  config.applicationPipelineFactory = [&](auto domain) {
    auto* eventBase = domain.getExecutor();
    applicationEventBases.push_back(eventBase);
    return buildRecordingApplication(
        std::move(domain),
        eventBase == &firstEventBase ? firstApplication : secondApplication);
  };
  ThriftServerConnectionFactory factory(std::move(config));
  const folly::SocketAddress peer("127.0.0.1", 1234);

  int closeCalls = 0;
  auto firstSocket = makeTransport(firstEventBase);
  auto& firstTransport =
      static_cast<transport::test::TestAsyncTransport&>(*firstSocket);
  auto first = factory.getConnection(std::move(firstSocket), peer, nullptr);
  auto second =
      factory.getConnection(makeTransport(secondEventBase), peer, nullptr);
  EXPECT_THAT(
      applicationEventBases, ElementsAre(&firstEventBase, &secondEventBase));
  EXPECT_EQ(firstApplication.activations, 0);
  EXPECT_EQ(secondApplication.activations, 0);

  first.start();
  EXPECT_EQ(firstApplication.activations, 1);
  EXPECT_EQ(secondApplication.activations, 0);

  injectFrame(
      firstTransport,
      frame::write::serialize(
          frame::write::SetupHeader{
              .majorVersion = 1,
              .minorVersion = 0,
              .keepaliveTime = 30000,
              .maxLifetime = 60000},
          nullptr,
          nullptr));
  firstEventBase.loopOnce(EVLOOP_NONBLOCK);
  firstTransport.clearWrittenData();

  constexpr uint32_t streamId = 1;
  RequestRpcMetadata metadata;
  metadata.protocol() = ProtocolId::COMPACT;
  metadata.kind() = RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE;
  metadata.name() = "handleOnEventBase";
  firstEventBase.runInLoop([&] {
    injectFrame(
        firstTransport,
        frame::write::serialize(
            frame::write::RequestResponseHeader{.streamId = streamId},
            serializeRequestMetadata(metadata),
            folly::IOBuf::copyBuffer("request")));
  });
  firstEventBase.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_THAT(firstApplication.requests, ElementsAre("handleOnEventBase"));
  EXPECT_TRUE(secondApplication.requests.empty());
  folly::IOBufQueue written(folly::IOBufQueue::cacheChainLength());
  written.append(firstTransport.getWrittenData());
  ASSERT_GT(written.chainLength(), frame::kMetadataLengthSize);
  written.trimStart(frame::kMetadataLengthSize);
  auto reply = frame::read::parseFrame(written.move());
  ASSERT_TRUE(reply.isValid());
  EXPECT_EQ(reply.type(), frame::FrameType::PAYLOAD);
  EXPECT_EQ(reply.streamId(), streamId);
  EXPECT_TRUE(reply.isComplete());
  ASSERT_EQ(reply.dataSize(), 5);
  EXPECT_EQ(reply.dataCursor().readFixedString(5), "reply");

  first.setCloseCallback([&] { ++closeCalls; });
  first.close();
  firstEventBase.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(closeCalls, 1);
}

TEST(
    ThriftServerConnectionFactoryTest,
    DestroyedBeforeStartGivesApplicationNoInactiveHook) {
  folly::EventBase eventBase;
  ApplicationObservation application;
  ThriftServerConnectionFactoryConfig config;
  config.applicationPipelineFactory = [&](auto domain) {
    return buildRecordingApplication(std::move(domain), application);
  };
  ThriftServerConnectionFactory factory(std::move(config));

  {
    auto connection = factory.getConnection(
        makeTransport(eventBase),
        folly::SocketAddress("127.0.0.1", 1234),
        nullptr);
  }

  EXPECT_THAT(application.activations, Eq(0));
  EXPECT_THAT(application.deactivations, Eq(0));
}

TEST(ThriftServerConnectionFactoryTest, ClosesApplicationConnectionOnce) {
  folly::EventBase eventBase;
  ApplicationObservation application;
  ThriftServerConnectionFactoryConfig config;
  config.applicationPipelineFactory = [&](auto domain) {
    return buildRecordingApplication(std::move(domain), application);
  };
  ThriftServerConnectionFactory factory(std::move(config));
  int closeCalls = 0;
  std::optional<ThriftServerConnection> source(factory.getConnection(
      makeTransport(eventBase),
      folly::SocketAddress("127.0.0.1", 1234),
      nullptr));
  std::optional<ThriftServerConnection> connection(std::move(*source));
  source.reset();
  connection->start();
  ASSERT_EQ(application.activations, 1);

  connection->setCloseCallback([&] {
    ++closeCalls;
    connection.reset();
  });
  connection->close();
  EXPECT_EQ(closeCalls, 0);
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(closeCalls, 1);
  EXPECT_FALSE(connection.has_value());
  EXPECT_EQ(application.deactivations, 1);
  if (connection) {
    connection->setCloseCallback({});
  }
}

TEST(ThriftServerConnectionFactoryTest, ReapsLateApplicationReply) {
  folly::EventBase eventBase;
  ApplicationObservation application;
  application.deferReply = true;
  ThriftServerConnectionFactoryConfig config;
  config.enableCancellation = false;
  config.applicationPipelineFactory = [&](auto domain) {
    return buildRecordingApplication(std::move(domain), application);
  };
  ThriftServerConnectionFactory factory(std::move(config));
  auto socket = makeTransport(eventBase);
  auto& transport = static_cast<transport::test::TestAsyncTransport&>(*socket);
  int closeCalls = 0;
  auto connection = factory.getConnection(
      std::move(socket), folly::SocketAddress("127.0.0.1", 1234), nullptr);
  connection.setCloseCallback([&] { ++closeCalls; });
  connection.start();
  transport.clearWrittenData();

  eventBase.runInLoop([&] {
    auto metadata = std::make_unique<RequestRpcMetadata>();
    metadata->protocol() = ProtocolId::COMPACT;
    metadata->kind() = RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE;
    metadata->name() = "deferred";
    ThriftServerRequestMessage request;
    request.streamId = 1;
    request.payload = ThriftServerRequestResponsePayload{
        .data = folly::IOBuf::create(0), .metadata = std::move(metadata)};
    ASSERT_EQ(
        connection.thriftPipeline->fireRead(
            channel_pipeline::erase_and_box(std::move(request))),
        channel_pipeline::Result::Success);
    connection.thriftPipeline->deactivate();
  });
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  ASSERT_TRUE(application.pendingRequest);
  EXPECT_EQ(closeCalls, 0);

  eventBase.runInLoop([&] {
    EXPECT_EQ(
        replyToApplicationRequest(std::move(*application.pendingRequest)),
        channel_pipeline::Result::Error);
    application.pendingRequest.reset();
  });
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(closeCalls, 1);
  const auto written = transport.getWrittenData();
  EXPECT_TRUE(!written || written->empty());
}

TEST(ThriftServerConnectionFactoryTest, ClearsPendingApplicationCloseCallback) {
  folly::EventBase eventBase;
  ApplicationObservation application;
  ThriftServerConnectionFactoryConfig config;
  config.applicationPipelineFactory = [&](auto domain) {
    return buildRecordingApplication(std::move(domain), application);
  };
  ThriftServerConnectionFactory factory(std::move(config));
  auto connection = factory.getConnection(
      makeTransport(eventBase),
      folly::SocketAddress("127.0.0.1", 1234),
      nullptr);
  connection.start();

  int closeCalls = 0;
  connection.setCloseCallback([&] { ++closeCalls; });
  connection.close();
  EXPECT_EQ(closeCalls, 0);
  connection.setCloseCallback({});
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(closeCalls, 0);
}

TEST(
    ThriftServerConnectionFactoryTest,
    DestructionCancelsApplicationCloseCallback) {
  folly::EventBase eventBase;
  ApplicationObservation application;
  ThriftServerConnectionFactoryConfig config;
  config.applicationPipelineFactory = [&](auto domain) {
    return buildRecordingApplication(std::move(domain), application);
  };
  ThriftServerConnectionFactory factory(std::move(config));

  int closeCalls = 0;
  {
    auto connection = factory.getConnection(
        makeTransport(eventBase),
        folly::SocketAddress("127.0.0.1", 1234),
        nullptr);
    connection.start();
    connection.setCloseCallback([&] { ++closeCalls; });
    connection.close();
    EXPECT_EQ(closeCalls, 0);
  }
  eventBase.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(closeCalls, 0);
}

TEST(ThriftServerConnectionFactoryTest, ZeroCopyWarningUsesFactoryLogCategory) {
  const auto logs = std::make_shared<folly::TestLogHandler>();
  folly::LoggerDB::get().getCategory("")->addHandler(logs);
  folly::EventBase eventBase;
  ThriftServerConnectionFactoryConfig config = makeConfig();
  config.zeroCopyThreshold = 1;
  ThriftServerConnectionFactory factory(std::move(config));

  // TestAsyncTransport refuses MSG_ZEROCOPY.
  const ThriftServerConnection connection = factory.getConnection(
      makeTransport(eventBase),
      folly::SocketAddress("127.0.0.1", 1234),
      nullptr);

  std::vector<std::string> warningCategories;
  for (const auto& [message, handlerCategory] : logs->getMessages()) {
    if (message.getMessage() == "MSG_ZEROCOPY not supported on this socket") {
      warningCategories.push_back(message.getCategory()->getName());
    }
  }
  // XLOG names the category after the source path, which starts with `xplat/`
  // in the xplat build.
  EXPECT_THAT(
      warningCategories,
      ElementsAre(
          EndsWith(".thrift.server.ThriftServerConnectionFactory.cpp")));
}

TEST(
    ThriftServerConnectionFactoryTest,
    CustomBuilderConnectionAndHandlerUseExistingOwnership) {
  folly::EventBase eventBase;
  LifecycleCounts counts;
  const folly::SocketAddress expectedClient("127.0.0.1", 4321);

  auto config = makeConfig();
  config.rocketConnectionBuilder = [&](folly::AsyncTransport::UniquePtr socket,
                                       const folly::SocketAddress& clientAddr,
                                       ServerStatsShard* statsShard) {
    ++counts.builderCalls;
    EXPECT_EQ(clientAddr, expectedClient);
    EXPECT_EQ(socket->getEventBase(), &eventBase);
    EXPECT_EQ(statsShard, nullptr);

    auto connection =
        std::make_unique<rocket::server::RocketServerConnection>();
    connection->transportLifecycle = rocket::RocketTransportLifecycle::own(
        std::make_unique<TestTransportOwner>(std::move(socket), counts));
    return RocketServerConnectionBuildResult{
        .connection = std::move(connection),
        .transportNegotiationHandler =
            channel_pipeline::detail::makeErasedStaticHandler<
                TestNegotiationHandler>(
                channel_pipeline::fnv1a_hash(
                    "test_transport_negotiation_handler"),
                counts),
    };
  };

  {
    ThriftServerConnectionFactory factory(std::move(config));
    auto connection = factory.getConnection(
        makeTransport(eventBase), expectedClient, nullptr);

    EXPECT_EQ(counts.builderCalls, 1);
    EXPECT_EQ(counts.handlerAdded, 1);
    EXPECT_EQ(counts.transportStarted, 0);

    connection.start();
    EXPECT_EQ(counts.transportStarted, 1);
  }

  EXPECT_EQ(counts.handlerRemoved, 1);
  EXPECT_EQ(counts.handlerDestroyed, 1);
  EXPECT_EQ(counts.transportDisconnected, 1);
  EXPECT_EQ(counts.transportDestroyed, 1);
}

TEST(ThriftServerConnectionTest, DestructorClosesPipelineThatAGuardHolds) {
  folly::EventBase eventBase;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::StaticMockTailHandler tail;
  channel_pipeline::test::TestAllocator allocator;
  channel_pipeline::PipelineGuard guard;
  {
    ThriftServerConnection connection;
    connection.thriftPipeline =
        channel_pipeline::StaticPipelineBuilder<
            channel_pipeline::test::StaticMockHeadHandler,
            channel_pipeline::test::StaticMockTailHandler,
            channel_pipeline::test::TestAllocator>(
            channel_pipeline::EvbExecutionDomain{eventBase})
            .setHead(&head)
            .setTail(&tail)
            .setAllocator(&allocator)
            .build();
    guard = connection.thriftPipeline.ref().guard();
  }

  // A guard delays only the delete, not the teardown.
  EXPECT_THAT(tail.handlerRemovedCount(), Eq(1));

  guard.reset();

  // The delete that the guard delayed runs no hook again.
  EXPECT_THAT(tail.handlerRemovedCount(), Eq(1));
}

// Both rocket pipelines build their fragmenter from this alias.
static_assert(
    std::is_same_v<
        ServerFragmentationFrameHandler,
        frame::write::handler::InlineFrameFragmentationHandlerT<
            frame::write::handler::FragmentCompletionTrackerT<
                rocket::server::RocketServerEventFactory>>>,
    "the rocket pipelines send every frame through the inline fragmenter");

} // namespace
} // namespace apache::thrift::fast_thrift::thrift::server::test

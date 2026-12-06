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

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <type_traits>

#include <folly/futures/Promise.h>
#include <folly/io/Cursor.h>
#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/transport/THeader.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockHandler.h>
#include <thrift/lib/cpp2/fast_thrift/frame/ErrorCode.h>
#include <thrift/lib/cpp2/fast_thrift/frame/FrameType.h>
#include <thrift/lib/cpp2/fast_thrift/frame/read/FrameParser.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/ComposedFrame.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/FrameHeaders.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/FrameWriter.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/handler/FrameLengthEncoderHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/common/RocketClientConnection.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/handler/RocketClientConnectionErrorHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/handler/RocketClientFrameCodecHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/handler/RocketClientRequestResponseHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/handler/RocketClientSetupFrameHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/handler/RocketClientStatsHandler.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/client/handler/RocketClientStreamStateHandler.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/ThriftClientAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/ThriftClientChannel.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/adapter/ThriftClientTransportAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/handler/ThriftClientChecksumHandler.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/handler/ThriftClientGracefulDrainHandler.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/handler/ThriftClientMetadataPushHandler.h>
#include <thrift/lib/cpp2/fast_thrift/transport/TransportHandler.h>
#include <thrift/lib/cpp2/fast_thrift/transport/test/TestAsyncTransport.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/transport/core/RpcMetadataUtil.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

using apache::thrift::fast_thrift::channel_pipeline::erase_and_box;
using apache::thrift::fast_thrift::channel_pipeline::PipelineOwner;
using apache::thrift::fast_thrift::channel_pipeline::Result;
using apache::thrift::fast_thrift::channel_pipeline::StaticPipelineBuilder;
using apache::thrift::fast_thrift::channel_pipeline::test::TestAllocator;
using apache::thrift::fast_thrift::transport::test::TestAsyncTransport;

// RSocket error codes (from ErrorDecoding.h)
constexpr uint32_t kErrorCodeApplicationError = 0x00000201;
constexpr uint32_t kErrorCodeRejected = 0x00000202;
constexpr uint32_t kErrorCodeCanceled = 0x00000203;
constexpr uint32_t kErrorCodeInvalid = 0x00000204;

// Handler tags for pipeline construction
HANDLER_TAG(frame_length_encoder_handler);
HANDLER_TAG(rocket_client_frame_codec_handler);
HANDLER_TAG(rocket_client_setup_handler);
HANDLER_TAG(rocket_client_request_response_handler);
HANDLER_TAG(rocket_client_connection_error_handler);
HANDLER_TAG(rocket_client_stats_handler);
HANDLER_TAG(rocket_client_stream_state_handler);
HANDLER_TAG(thrift_client_metadata_push_handler);
HANDLER_TAG(thrift_client_checksum_handler);
HANDLER_TAG(thrift_client_graceful_drain_handler);

namespace {

// Shared state that outlives the self-deleting MockRequestCallback.
struct CallbackState {
  bool responseReceived{false};
  bool errorReceived{false};
  folly::exception_wrapper error;
  uint16_t protocolId{0};
  apache::thrift::MessageType messageType{apache::thrift::MessageType::T_CALL};
  std::unique_ptr<folly::IOBuf> responseBuffer;
  apache::thrift::transport::THeader::StringToStringMap responseHeaders;

  std::string errorMessage() const {
    std::string msg;
    error.handle([&](const apache::thrift::TApplicationException& e) {
      msg = e.what();
    });
    return msg;
  }
};

class MockRequestCallback : public apache::thrift::RequestClientCallback {
 public:
  explicit MockRequestCallback(std::shared_ptr<CallbackState> state)
      : state_(std::move(state)) {}

  void onResponse(
      apache::thrift::ClientReceiveState&& state) noexcept override {
    state_->responseReceived = true;
    state_->protocolId = state.protocolId();
    state_->messageType = state.messageType();
    if (state.header()) {
      state_->responseHeaders = state.header()->getHeaders();
    }
    if (state.hasResponseBuffer()) {
      state_->responseBuffer =
          std::move(state).extractSerializedResponse().buffer;
    }
    delete this;
  }

  void onResponseError(folly::exception_wrapper e) noexcept override {
    state_->errorReceived = true;
    state_->error = std::move(e);
    delete this;
  }

 private:
  std::shared_ptr<CallbackState> state_;
};

std::pair<
    apache::thrift::RequestClientCallback::Ptr,
    std::shared_ptr<CallbackState>>
makeCallback() {
  auto state = std::make_shared<CallbackState>();
  auto* callback = new MockRequestCallback(state);
  return {apache::thrift::RequestClientCallback::Ptr(callback), state};
}

} // namespace

class ThriftClientChannelIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {}

  void TearDown() override {
    // The channel owns the rocket connection and tears it down on reset.
    channel_.reset();
    testTransport_ = nullptr;
  }

  /**
   * Set up the full two-pipeline architecture with TestAsyncTransport.
   *
   * Creates:
   * - TestAsyncTransport for in-memory testing
   * - Rocket pipeline inside RocketClientConnection
   * - Thrift pipeline with ThriftClientTransportAdapter as bridge
   * - ThriftClientChannel as the tail endpoint
   */
  void setupPipeline() {
    auto transport =
        folly::AsyncTransport::UniquePtr(new TestAsyncTransport(&evb_));
    testTransport_ = static_cast<TestAsyncTransport*>(transport.get());

    // 1. Build rocket pipeline inside RocketClientConnection
    auto connection =
        std::make_unique<rocket::client::RocketClientConnection>();

    connection->transportHandler = apache::thrift::fast_thrift::rocket::client::
        RocketClientConnection::TransportHandler::create(std::move(transport));

    auto* transportHandlerPtr = connection->transportHandler.get();

    connection->pipeline =
        StaticPipelineBuilder<
            apache::thrift::fast_thrift::rocket::client::
                RocketClientConnection::TransportHandler,
            apache::thrift::fast_thrift::rocket::client::RocketClientAppAdapter,
            apache::thrift::fast_thrift::channel_pipeline::
                SimpleBufferAllocator>(
            channel_pipeline::EvbExecutionDomain{evb_})
            .setHead(connection->transportHandler.get())
            .setTail(connection->appAdapter.get())
            .setAllocator(&connection->allocator)
            .addState<apache::thrift::fast_thrift::rocket::client::
                          RocketClientStreamContexts>()

            .addNextOutbound<apache::thrift::fast_thrift::frame::write::
                                 handler::FrameLengthEncoderHandler>(
                frame_length_encoder_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientFrameCodecHandler>(
                rocket_client_frame_codec_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientSetupFrameHandler>(
                rocket_client_setup_handler_tag,
                []() {
                  return std::make_pair(
                      folly::IOBuf::copyBuffer("setup"),
                      std::unique_ptr<folly::IOBuf>());
                })
            .addNextInbound<apache::thrift::fast_thrift::rocket::client::
                                handler::RocketClientConnectionErrorHandler>(
                rocket_client_connection_error_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientStatsHandler>(
                rocket_client_stats_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientStreamStateHandler>(
                rocket_client_stream_state_handler_tag)
            .addNextInbound<apache::thrift::fast_thrift::rocket::client::
                                handler::RocketClientRequestResponseHandler>(
                rocket_client_request_response_handler_tag)
            .build();

    connection->appAdapter->setPipeline(connection->pipeline.get());
    connection->transportHandler->setPipeline(connection->pipeline.get());

    // 2. Hand the connected rocket connection to the channel, which drives it
    // directly (no thrift pipeline / transport adapter). Keep a raw handle to
    // the app adapter so tests can inject connection-level errors.
    appAdapter_ = connection->appAdapter.get();
    channel_ = ThriftClientChannel::newChannel(std::move(connection));
    transportHandlerPtr->onConnect();

    // Drive event loop to process the SETUP frame write callback
    evb_.loopOnce(EVLOOP_NONBLOCK);

    // Discard the SETUP frame
    discardSetupFrame();
  }

  /**
   * Read and discard the SETUP frame sent on connect.
   * SETUP frame does not have the length prefix (it bypasses
   * FrameLengthEncoderHandler).
   */
  void discardSetupFrame() {
    auto setupFrame = testTransport_->getWrittenData();
    ASSERT_NE(setupFrame, nullptr) << "Expected SETUP frame on connect";
    // Just discard - don't parse/validate
  }

  /**
   * Get the next frame written to the transport.
   */
  std::unique_ptr<folly::IOBuf> getWrittenFrame() {
    return testTransport_->getWrittenData();
  }

  /**
   * Inject a frame as if it was received from the network.
   * Prepends the 3-byte length prefix required by FrameLengthParser.
   */
  void injectFrame(std::unique_ptr<folly::IOBuf> frame) {
    size_t frameLength = frame->computeChainDataLength();
    auto lengthPrefix = folly::IOBuf::create(
        apache::thrift::fast_thrift::frame::kMetadataLengthSize);
    uint8_t* data = lengthPrefix->writableData();
    data[0] = static_cast<uint8_t>((frameLength >> 16) & 0xFF);
    data[1] = static_cast<uint8_t>((frameLength >> 8) & 0xFF);
    data[2] = static_cast<uint8_t>(frameLength & 0xFF);
    lengthPrefix->append(
        apache::thrift::fast_thrift::frame::kMetadataLengthSize);
    lengthPrefix->appendChain(std::move(frame));
    testTransport_->injectReadData(std::move(lengthPrefix));
  }

  /**
   * Strip 3-byte length prefix and parse written frame.
   * Request frames (from app side) have the length prefix added by
   * FrameLengthEncoderHandler.
   */
  apache::thrift::fast_thrift::frame::read::ParsedFrame parseWrittenFrame(
      std::unique_ptr<folly::IOBuf> data) {
    folly::IOBufQueue queue;
    queue.append(std::move(data));
    queue.trimStart(apache::thrift::fast_thrift::frame::kMetadataLengthSize);
    return apache::thrift::fast_thrift::frame::read::parseFrame(queue.move());
  }

  /**
   * Create a PAYLOAD response frame.
   */
  std::unique_ptr<folly::IOBuf> createPayloadResponse(
      uint32_t streamId,
      std::unique_ptr<folly::IOBuf> metadata,
      std::unique_ptr<folly::IOBuf> data) {
    return apache::thrift::fast_thrift::frame::write::serialize(
        apache::thrift::fast_thrift::frame::write::PayloadHeader{
            .streamId = streamId, .complete = true, .next = true},
        std::move(metadata),
        std::move(data));
  }

  /**
   * Create a simple ResponseRpcMetadata with basic fields.
   */
  apache::thrift::ResponseRpcMetadata createBasicResponseMetadata() {
    apache::thrift::ResponseRpcMetadata metadata;
    metadata.payloadMetadata().ensure().set_responseMetadata(
        apache::thrift::PayloadResponseMetadata{});
    return metadata;
  }

  /**
   * Helper to create serialized request data.
   */
  apache::thrift::SerializedRequest createSerializedRequest(
      const std::string& data) {
    return apache::thrift::SerializedRequest(folly::IOBuf::copyBuffer(data));
  }

  /**
   * Helper to create method metadata.
   */
  apache::thrift::MethodMetadata createMethodMetadata(
      const std::string& methodName) {
    return apache::thrift::MethodMetadata(methodName);
  }

  /**
   * Helper to create THeader.
   */
  std::shared_ptr<apache::thrift::transport::THeader> createHeader() {
    return std::make_shared<apache::thrift::transport::THeader>();
  }

  folly::EventBase evb_;
  TestAsyncTransport* testTransport_{nullptr};
  rocket::client::RocketClientAppAdapter* appAdapter_{nullptr};
  ThriftClientChannel::UniquePtr channel_;
};

// =============================================================================
// Request Path Tests - Verify outbound flow
// =============================================================================

TEST_F(
    ThriftClientChannelIntegrationTest, RequestFlowsThroughPipelineToSocket) {
  setupPipeline();

  // Send a request through the channel
  auto [cb, state] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test payload"),
      createHeader(),
      std::move(cb),
      nullptr);

  // Drive event loop to flush writes
  evb_.loopOnce(EVLOOP_NONBLOCK);

  // Read the frame from the test transport
  auto requestFrame = getWrittenFrame();
  ASSERT_NE(requestFrame, nullptr) << "Expected request frame to be written";

  // Parse and verify the frame (strip length prefix)
  auto parsed = parseWrittenFrame(std::move(requestFrame));
  ASSERT_TRUE(parsed.isValid()) << "Failed to parse request frame";
  EXPECT_EQ(
      parsed.type(),
      apache::thrift::fast_thrift::frame::FrameType::REQUEST_RESPONSE);
  EXPECT_EQ(parsed.streamId(), 1u) << "First request should have stream ID 1";

  // Frame should have metadata (serialized RequestRpcMetadata)
  EXPECT_TRUE(parsed.hasMetadata());
  EXPECT_GT(parsed.metadataSize(), 0u);

  // Frame should have data (our test payload)
  EXPECT_GT(parsed.dataSize(), 0u);

  // Deliver a synthetic response so the per-request ChannelCallbackContext is
  // freed by the AppAdapter.
  injectFrame(createPayloadResponse(
      parsed.streamId(),
      serializeResponseMetadata(
          createBasicResponseMetadata(),
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("cleanup")));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);
}

TEST_F(
    ThriftClientChannelIntegrationTest, MultipleRequestsGetDistinctStreamIds) {
  setupPipeline();

  // Send first request
  auto [cb1, state1] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("method1"),
      createSerializedRequest("payload1"),
      createHeader(),
      std::move(cb1),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto frame1 = getWrittenFrame();
  ASSERT_NE(frame1, nullptr);
  auto parsed1 = parseWrittenFrame(std::move(frame1));
  ASSERT_TRUE(parsed1.isValid());
  EXPECT_EQ(parsed1.streamId(), 1u);

  // Send second request
  auto [cb2, state2] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("method2"),
      createSerializedRequest("payload2"),
      createHeader(),
      std::move(cb2),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto frame2 = getWrittenFrame();
  ASSERT_NE(frame2, nullptr);
  auto parsed2 = parseWrittenFrame(std::move(frame2));
  ASSERT_TRUE(parsed2.isValid());
  EXPECT_EQ(parsed2.streamId(), 3u) << "Second request should have stream ID 3";

  // Deliver synthetic responses so per-request ChannelCallbackContexts are
  // freed by the AppAdapter.
  for (uint32_t streamId : {parsed1.streamId(), parsed2.streamId()}) {
    injectFrame(createPayloadResponse(
        streamId,
        serializeResponseMetadata(
            createBasicResponseMetadata(),
            apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
                BINARY),
        folly::IOBuf::copyBuffer("cleanup")));
    evb_.loopOnce(EVLOOP_NONBLOCK);
    evb_.loopOnce(EVLOOP_NONBLOCK);
  }
}

// =============================================================================
// Response Path Tests - Verify inbound flow
// =============================================================================

TEST_F(
    ThriftClientChannelIntegrationTest,
    ResponseFlowsFromSocketThroughPipeline) {
  setupPipeline();

  // Send a request
  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  // Read and parse the request to get stream ID
  auto requestFrame = getWrittenFrame();
  ASSERT_NE(requestFrame, nullptr);
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  ASSERT_TRUE(parsedRequest.isValid());
  uint32_t streamId = parsedRequest.streamId();
  EXPECT_EQ(streamId, 1u);

  // Create and inject a response
  auto responseMetadata = createBasicResponseMetadata();
  auto serializedMetadata = serializeResponseMetadata(
      responseMetadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);
  auto responseData = folly::IOBuf::copyBuffer("response payload");

  auto responseFrame = createPayloadResponse(
      streamId, std::move(serializedMetadata), std::move(responseData));

  injectFrame(std::move(responseFrame));

  // Drive event loop to process the incoming response
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK); // May need multiple iterations

  // Verify callback received the response
  EXPECT_TRUE(state->responseReceived)
      << "Callback should have received response";
  EXPECT_FALSE(state->errorReceived);
  EXPECT_EQ(state->protocolId, apache::thrift::protocol::T_COMPACT_PROTOCOL);
  EXPECT_EQ(state->messageType, apache::thrift::MessageType::T_REPLY);
}

TEST_F(
    ThriftClientChannelIntegrationTest,
    ResponseRoutedToCorrectCallbackWithMultiplePendingRequests) {
  setupPipeline();

  // Send two requests
  auto [cb1, state1] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("method1"),
      createSerializedRequest("req1"),
      createHeader(),
      std::move(cb1),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto frame1 = getWrittenFrame();
  auto parsed1 = parseWrittenFrame(std::move(frame1));
  uint32_t streamId1 = parsed1.streamId();

  auto [cb2, state2] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("method2"),
      createSerializedRequest("req2"),
      createHeader(),
      std::move(cb2),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto frame2 = getWrittenFrame();
  auto parsed2 = parseWrittenFrame(std::move(frame2));
  uint32_t streamId2 = parsed2.streamId();

  // Respond to second request first (out of order)
  auto metadata2 = createBasicResponseMetadata();
  auto response2 = createPayloadResponse(
      streamId2,
      serializeResponseMetadata(
          metadata2,
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("response2"));
  injectFrame(std::move(response2));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_FALSE(state1->responseReceived);
  EXPECT_TRUE(state2->responseReceived);

  // Now respond to first request
  auto metadata1 = createBasicResponseMetadata();
  auto response1 = createPayloadResponse(
      streamId1,
      serializeResponseMetadata(
          metadata1,
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("response1"));
  injectFrame(std::move(response1));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state1->responseReceived);
  EXPECT_TRUE(state2->responseReceived);
}

// =============================================================================
// Error Response Tests
// =============================================================================

TEST_F(ThriftClientChannelIntegrationTest, ErrorFrameWithApplicationErrorCode) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // APPLICATION_ERROR (0x00000201) - generic error, no ResponseRpcError parsing
  auto errorFrame = apache::thrift::fast_thrift::frame::write::serialize(
      apache::thrift::fast_thrift::frame::write::ErrorHeader{
          .streamId = streamId, .errorCode = kErrorCodeApplicationError},
      nullptr,
      folly::IOBuf::copyBuffer("Application error occurred"));

  injectFrame(std::move(errorFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state->errorReceived);
  EXPECT_FALSE(state->responseReceived);
}

/**
 * Serialize ResponseRpcError using Compact protocol.
 * (must match the CompactProtocolReader in ErrorDecoding.h)
 */
std::unique_ptr<folly::IOBuf> serializeResponseRpcError(
    apache::thrift::ResponseRpcErrorCode code, const std::string& message) {
  apache::thrift::ResponseRpcError error;
  error.code() = code;
  error.what_utf8() = message;

  apache::thrift::CompactProtocolWriter writer;
  folly::IOBufQueue queue(folly::IOBufQueue::cacheChainLength());
  writer.setOutput(&queue);
  error.write(&writer);
  return queue.move();
}

TEST_F(ThriftClientChannelIntegrationTest, ErrorFrameWithRejectedCode) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // REJECTED (0x00000202) - should parse ResponseRpcError from payload
  auto errorPayload = serializeResponseRpcError(
      apache::thrift::ResponseRpcErrorCode::OVERLOAD, "Server overloaded");

  auto errorFrame = apache::thrift::fast_thrift::frame::write::serialize(
      apache::thrift::fast_thrift::frame::write::ErrorHeader{
          .streamId = streamId, .errorCode = kErrorCodeRejected},
      nullptr,
      std::move(errorPayload));

  injectFrame(std::move(errorFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  // ERROR frames with parseable ResponseRpcError are delivered via
  // onResponse(T_EXCEPTION) with THeader containing kHeaderEx
  EXPECT_TRUE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);
  EXPECT_EQ(state->messageType, apache::thrift::MessageType::T_EXCEPTION);

  auto& headers = state->responseHeaders;
  auto it = headers.find(std::string(apache::thrift::detail::kHeaderEx));
  ASSERT_NE(it, headers.end());
  EXPECT_EQ(it->second, "1"); // kOverloadedErrorCode
}

TEST_F(ThriftClientChannelIntegrationTest, ErrorFrameWithCanceledCode) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // CANCELED (0x00000203) - should parse ResponseRpcError from payload
  auto errorPayload = serializeResponseRpcError(
      apache::thrift::ResponseRpcErrorCode::TASK_EXPIRED, "Request canceled");

  auto errorFrame = apache::thrift::fast_thrift::frame::write::serialize(
      apache::thrift::fast_thrift::frame::write::ErrorHeader{
          .streamId = streamId, .errorCode = kErrorCodeCanceled},
      nullptr,
      std::move(errorPayload));

  injectFrame(std::move(errorFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);
  EXPECT_EQ(state->messageType, apache::thrift::MessageType::T_EXCEPTION);

  auto& headers = state->responseHeaders;
  auto it = headers.find(std::string(apache::thrift::detail::kHeaderEx));
  ASSERT_NE(it, headers.end());
  EXPECT_EQ(it->second, "2"); // kTaskExpiredErrorCode
}

TEST_F(ThriftClientChannelIntegrationTest, ErrorFrameWithInvalidCode) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // INVALID (0x00000204) - should parse ResponseRpcError from payload
  auto errorPayload = serializeResponseRpcError(
      apache::thrift::ResponseRpcErrorCode::UNKNOWN_METHOD, "Method not found");

  auto errorFrame = apache::thrift::fast_thrift::frame::write::serialize(
      apache::thrift::fast_thrift::frame::write::ErrorHeader{
          .streamId = streamId, .errorCode = kErrorCodeInvalid},
      nullptr,
      std::move(errorPayload));

  injectFrame(std::move(errorFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);
  EXPECT_EQ(state->messageType, apache::thrift::MessageType::T_EXCEPTION);

  auto& headers = state->responseHeaders;
  auto it = headers.find(std::string(apache::thrift::detail::kHeaderEx));
  ASSERT_NE(it, headers.end());
  EXPECT_EQ(it->second, "25"); // kMethodUnknownErrorCode
}

// =============================================================================
// ERROR Frame with Load Metadata
// =============================================================================

std::unique_ptr<folly::IOBuf> serializeResponseRpcErrorWithLoad(
    apache::thrift::ResponseRpcErrorCode code,
    const std::string& message,
    int64_t load) {
  apache::thrift::ResponseRpcError error;
  error.code() = code;
  error.what_utf8() = message;
  error.load() = load;

  apache::thrift::CompactProtocolWriter writer;
  folly::IOBufQueue queue(folly::IOBufQueue::cacheChainLength());
  writer.setOutput(&queue);
  error.write(&writer);
  return queue.move();
}

TEST_F(
    ThriftClientChannelIntegrationTest,
    ErrorFrameWithLoadMetadataPopulatesTHeader) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  auto errorPayload = serializeResponseRpcErrorWithLoad(
      apache::thrift::ResponseRpcErrorCode::OVERLOAD, "Server overloaded", 42);

  auto errorFrame = apache::thrift::fast_thrift::frame::write::serialize(
      apache::thrift::fast_thrift::frame::write::ErrorHeader{
          .streamId = streamId, .errorCode = kErrorCodeRejected},
      nullptr,
      std::move(errorPayload));

  injectFrame(std::move(errorFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state->responseReceived);
  EXPECT_EQ(state->messageType, apache::thrift::MessageType::T_EXCEPTION);

  auto& headers = state->responseHeaders;
  auto it = headers.find(std::string(apache::thrift::detail::kHeaderEx));
  ASSERT_NE(it, headers.end());
  EXPECT_EQ(it->second, "1"); // kOverloadedErrorCode
}

// =============================================================================
// Pre-send Validation Tests
// =============================================================================

TEST_F(
    ThriftClientChannelIntegrationTest,
    SendOnClosedChannelReturnsTransportError) {
  setupPipeline();

  // Simulate fatal connection error that closes the channel
  appAdapter_->onException(
      folly::make_exception_wrapper<
          apache::thrift::transport::TTransportException>(
          apache::thrift::transport::TTransportException::END_OF_FILE,
          "Connection error"));

  auto [cb, state] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  EXPECT_TRUE(state->errorReceived);
  EXPECT_FALSE(state->responseReceived);
  auto* ex =
      state->error
          .get_exception<apache::thrift::transport::TTransportException>();
  ASSERT_NE(ex, nullptr);
  EXPECT_EQ(
      ex->getType(), apache::thrift::transport::TTransportException::NOT_OPEN);
  // Pre-send error message should embed the underlying lastError_ text.
  EXPECT_NE(
      std::string(ex->what()).find("Connection error"), std::string::npos);
}

TEST_F(
    ThriftClientChannelIntegrationTest,
    SendOnClosingChannelReturnsTransportError) {
  setupPipeline();

  // Send a request first — it should remain pending after the Closing
  // transition (graceful drain semantics).
  auto [pendingCb, pendingState] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("inflightMethod"),
      createSerializedRequest("inflight"),
      createHeader(),
      std::move(pendingCb),
      nullptr);
  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto pendingFrame = getWrittenFrame();
  auto pendingParsed = parseWrittenFrame(std::move(pendingFrame));

  // Simulate CONNECTION_CLOSE: fires NOT_OPEN exception which transitions
  // state_ to State::Closing
  appAdapter_->onException(
      folly::make_exception_wrapper<
          apache::thrift::transport::TTransportException>(
          apache::thrift::transport::TTransportException::NOT_OPEN,
          "Connection closed by server"));

  // Open → Closing must NOT drain inflight requests.
  EXPECT_FALSE(pendingState->responseReceived);
  EXPECT_FALSE(pendingState->errorReceived);

  auto [cb, state] = makeCallback();
  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  EXPECT_TRUE(state->errorReceived);
  EXPECT_FALSE(state->responseReceived);
  auto* ex =
      state->error
          .get_exception<apache::thrift::transport::TTransportException>();
  ASSERT_NE(ex, nullptr);
  EXPECT_EQ(
      ex->getType(), apache::thrift::transport::TTransportException::NOT_OPEN);
  // Pre-send error message should embed the underlying lastError_ text.
  EXPECT_NE(
      std::string(ex->what()).find("Connection closed by server"),
      std::string::npos);

  // Deliver a synthetic response for the inflight request so its
  // ChannelCallbackContext is freed by the AppAdapter.
  injectFrame(createPayloadResponse(
      pendingParsed.streamId(),
      serializeResponseMetadata(
          createBasicResponseMetadata(),
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("cleanup")));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);
}

// =============================================================================
// Exception Metadata Tests
// =============================================================================

TEST_F(ThriftClientChannelIntegrationTest, DeclaredExceptionInPayloadMetadata) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // Create metadata with declared exception
  apache::thrift::ResponseRpcMetadata metadata;
  apache::thrift::PayloadExceptionMetadataBase exMeta;
  exMeta.name_utf8() = "MyServiceException";
  exMeta.what_utf8() = "Something went wrong";
  apache::thrift::PayloadExceptionMetadata payloadExMeta;
  payloadExMeta.set_declaredException(
      apache::thrift::PayloadDeclaredExceptionMetadata{});
  exMeta.metadata() = std::move(payloadExMeta);
  metadata.payloadMetadata().ensure().set_exceptionMetadata(std::move(exMeta));

  auto serializedMetadata = serializeResponseMetadata(
      metadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);
  auto responseData = folly::IOBuf::copyBuffer("exception payload");

  auto responseFrame = createPayloadResponse(
      streamId, std::move(serializedMetadata), std::move(responseData));

  injectFrame(std::move(responseFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  // Declared exceptions are NOT errors - they're delivered as responses
  EXPECT_TRUE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);
  EXPECT_EQ(state->messageType, apache::thrift::MessageType::T_REPLY);
}

TEST_F(
    ThriftClientChannelIntegrationTest, UndeclaredExceptionInPayloadMetadata) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // Create metadata with undeclared (DEPRECATED_PROXY) exception
  apache::thrift::ResponseRpcMetadata metadata;
  apache::thrift::PayloadExceptionMetadataBase exMeta;
  exMeta.name_utf8() = "std::runtime_error";
  exMeta.what_utf8() = "Unexpected error";
  apache::thrift::PayloadExceptionMetadata payloadExMeta;
  payloadExMeta.set_DEPRECATED_proxyException(
      apache::thrift::PayloadProxyExceptionMetadata{});
  exMeta.metadata() = std::move(payloadExMeta);
  metadata.payloadMetadata().ensure().set_exceptionMetadata(std::move(exMeta));

  auto serializedMetadata = serializeResponseMetadata(
      metadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);
  auto responseData = folly::IOBuf::copyBuffer("exception payload");

  auto responseFrame = createPayloadResponse(
      streamId, std::move(serializedMetadata), std::move(responseData));

  injectFrame(std::move(responseFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  // Undeclared exceptions are errors
  EXPECT_TRUE(state->errorReceived);
  EXPECT_FALSE(state->responseReceived);
  EXPECT_EQ(state->errorMessage(), "Unexpected error");
}

// =============================================================================
// Edge Case Tests
// =============================================================================

TEST_F(ThriftClientChannelIntegrationTest, ResponseWithEmptyPayload) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // Create response with metadata but empty data
  auto responseMetadata = createBasicResponseMetadata();
  auto serializedMetadata = serializeResponseMetadata(
      responseMetadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);

  auto responseFrame = createPayloadResponse(
      streamId,
      std::move(serializedMetadata),
      nullptr); // No data

  injectFrame(std::move(responseFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);
}

TEST_F(ThriftClientChannelIntegrationTest, ResponseForUnknownStreamId) {
  setupPipeline();

  // Send a request to establish a valid stream (stream 1)
  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));

  // Inject a response for an unknown stream ID (stream 99 doesn't exist)
  auto responseMetadata = createBasicResponseMetadata();
  auto serializedMetadata = serializeResponseMetadata(
      responseMetadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);
  auto responseData = folly::IOBuf::copyBuffer("orphan response");

  auto responseFrame = createPayloadResponse(
      99, std::move(serializedMetadata), std::move(responseData));

  injectFrame(std::move(responseFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  // Original callback should NOT receive this response
  EXPECT_FALSE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);

  // Deliver a real response for stream 1 so its ChannelCallbackContext is
  // freed by the AppAdapter.
  injectFrame(createPayloadResponse(
      parsedRequest.streamId(),
      serializeResponseMetadata(
          createBasicResponseMetadata(),
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("cleanup")));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);
}

TEST_F(
    ThriftClientChannelIntegrationTest, THeaderPopulatedFromResponseMetadata) {
  setupPipeline();

  auto [cb, state] = makeCallback();

  channel_->sendRequestResponse(
      apache::thrift::RpcOptions(),
      createMethodMetadata("testMethod"),
      createSerializedRequest("test"),
      createHeader(),
      std::move(cb),
      nullptr);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  // Create response with custom headers in metadata
  apache::thrift::ResponseRpcMetadata metadata;
  metadata.payloadMetadata().ensure().set_responseMetadata(
      apache::thrift::PayloadResponseMetadata{});
  metadata.otherMetadata().ensure()["custom-header"] = "custom-value";

  auto serializedMetadata = serializeResponseMetadata(
      metadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);
  auto responseData = folly::IOBuf::copyBuffer("response");

  auto responseFrame = createPayloadResponse(
      streamId, std::move(serializedMetadata), std::move(responseData));

  injectFrame(std::move(responseFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(state->responseReceived);
  EXPECT_FALSE(state->errorReceived);
  // Note: Full THeader verification would require accessing the header from
  // ClientReceiveState, which the MockRequestCallback currently doesn't expose.
  // This test verifies the response completes successfully with custom headers.
}

} // namespace apache::thrift::fast_thrift::thrift

// =============================================================================
// ThriftClientAppAdapter Integration Tests
// =============================================================================

namespace apache::thrift::fast_thrift::thrift {

namespace {

/**
 * IntegrationTestClient - holds ThriftClientAppAdapter as a member.
 * Demonstrates the composition pattern for generated clients.
 */
class IntegrationTestClient {
 public:
  IntegrationTestClient()
      : adapter_(ThriftClientAppAdapter::Ptr(new ThriftClientAppAdapter())) {}

  ThriftClientAppAdapter& adapter() { return *adapter_; }

  /**
   * Send a benchmark-style request through the adapter.
   * Returns a promise/future pair so the test can wait for the response.
   */
  folly::SemiFuture<std::unique_ptr<folly::IOBuf>> sendBenchRequest(
      std::unique_ptr<folly::IOBuf> data) {
    auto [promise, future] =
        folly::makePromiseContract<std::unique_ptr<folly::IOBuf>>();

    apache::thrift::RpcOptions options;
    adapter_->sendRequestResponse(
        options,
        std::string_view{"method"},
        apache::thrift::RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE,
        std::move(data),
        [capturedPromise = std::move(promise)](
            folly::Expected<
                apache::thrift::fast_thrift::thrift::client::FastResponse,
                folly::exception_wrapper>&& result,
            const apache::thrift::
                RpcTransportStats& /*rpcTransportStats*/) mutable noexcept {
          if (result.hasError()) {
            capturedPromise.setException(std::move(result.error()));
          } else {
            capturedPromise.setValue(std::move(result.value().data));
          }
        });

    return std::move(future);
  }

 private:
  ThriftClientAppAdapter::Ptr adapter_;
};

} // namespace

class ThriftClientAppAdapterIntegrationTest : public ::testing::Test {
 protected:
  struct RecordedRequest {
    uint32_t streamId{0};
    int completions{0};
    bool streamActiveDuringCallback{false};
    bool drainingDuringCallback{false};
    std::unique_ptr<folly::IOBuf> data;
    folly::exception_wrapper error;
    bool drainClosedDuringCallback{false};
  };

  void SetUp() override { allocator_.reset(); }

  void TearDown() override {
    evb_.runInEventBaseThreadAlwaysEnqueue([this] {
      // Fire handlerRemoved while endpoints are alive, then release their
      // guards.
      if (pipeline_) {
        pipeline_->deactivate();
        pipeline_->close();
      }
      if (transportAdapter_) {
        transportAdapter_->resetPipeline();
      }
      client_.adapter().resetPipeline();
      pipeline_.reset();
      transportAdapter_.reset();
      testTransport_ = nullptr;
    });
    channel_pipeline::test::loopUntilIdle(evb_);
  }

  void setupPipeline() {
    auto transport =
        folly::AsyncTransport::UniquePtr(new TestAsyncTransport(&evb_));
    testTransport_ = static_cast<TestAsyncTransport*>(transport.get());

    // Build rocket pipeline inside a transport connection
    auto connection =
        std::make_unique<rocket::client::RocketClientConnection>();

    connection->transportHandler = apache::thrift::fast_thrift::rocket::client::
        RocketClientConnection::TransportHandler::create(std::move(transport));

    // Save raw pointer for onConnect() (called after ownership transfer)
    auto* transportHandlerPtr = connection->transportHandler.get();

    auto rocketPipeline =
        StaticPipelineBuilder<
            apache::thrift::fast_thrift::rocket::client::
                RocketClientConnection::TransportHandler,
            apache::thrift::fast_thrift::rocket::client::RocketClientAppAdapter,
            apache::thrift::fast_thrift::channel_pipeline::
                SimpleBufferAllocator>(
            channel_pipeline::EvbExecutionDomain{evb_})
            .setHead(connection->transportHandler.get())
            .setTail(connection->appAdapter.get())
            .setAllocator(&connection->allocator)
            .addState<apache::thrift::fast_thrift::rocket::client::
                          RocketClientStreamContexts>()

            .addNextOutbound<apache::thrift::fast_thrift::frame::write::
                                 handler::FrameLengthEncoderHandler>(
                frame_length_encoder_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientFrameCodecHandler>(
                rocket_client_frame_codec_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientSetupFrameHandler>(
                rocket_client_setup_handler_tag,
                []() {
                  return std::make_pair(
                      folly::IOBuf::copyBuffer("setup"),
                      std::unique_ptr<folly::IOBuf>());
                })
            .addNextInbound<apache::thrift::fast_thrift::rocket::client::
                                handler::RocketClientConnectionErrorHandler>(
                rocket_client_connection_error_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientStatsHandler>(
                rocket_client_stats_handler_tag)
            .addNextDuplex<apache::thrift::fast_thrift::rocket::client::
                               handler::RocketClientStreamStateHandler>(
                rocket_client_stream_state_handler_tag)
            .addNextInbound<apache::thrift::fast_thrift::rocket::client::
                                handler::RocketClientRequestResponseHandler>(
                rocket_client_request_response_handler_tag)
            .build();

    static_assert(channel_pipeline::TypeEventSubscriber<
                  rocket::client::handler::RocketClientStatsHandler,
                  std::remove_pointer_t<decltype(rocketPipeline->context(
                      rocket_client_stats_handler_tag))>>);
    static_assert(channel_pipeline::TypeEventSubscriber<
                  rocket::client::handler::RocketClientStreamStateHandler,
                  std::remove_pointer_t<decltype(rocketPipeline->context(
                      rocket_client_stream_state_handler_tag))>>);

    streamStateHandler_ =
        &rocketPipeline->handler(rocket_client_stream_state_handler_tag);
    connection->pipeline = std::move(rocketPipeline);
    connection->appAdapter->setPipeline(connection->pipeline.get());
    connection->transportHandler->setPipeline(connection->pipeline.get());

    // Create transport adapter (takes ownership of connection)
    transportAdapter_ = std::make_unique<client::ThriftClientTransportAdapter>(
        std::move(connection));

    // Build thrift pipeline
    auto thriftPipeline =
        StaticPipelineBuilder<
            client::ThriftClientTransportAdapter,
            ThriftClientAppAdapter,
            TestAllocator>(channel_pipeline::EvbExecutionDomain{evb_})
            .setHead(transportAdapter_.get())
            .setTail(&client_.adapter())
            .setAllocator(&allocator_)
            .addNextInbound<client::handler::ThriftClientMetadataPushHandler>(
                thrift_client_metadata_push_handler_tag)
            .addNextOutbound<client::handler::ThriftClientChecksumHandler>(
                thrift_client_checksum_handler_tag)
            .addNextDuplex<client::handler::ThriftClientGracefulDrainHandler>(
                thrift_client_graceful_drain_handler_tag)
            .build();

    static_assert(channel_pipeline::TypeEventSubscriber<
                  client::handler::ThriftClientGracefulDrainHandler,
                  std::remove_pointer_t<decltype(thriftPipeline->context(
                      thrift_client_graceful_drain_handler_tag))>>);

    drainHandler_ =
        &thriftPipeline->handler(thrift_client_graceful_drain_handler_tag);
    pipeline_ = std::move(thriftPipeline);
    client_.adapter().setPipeline(pipeline_.get());
    transportAdapter_->setPipeline(pipeline_.get());
    transportHandlerPtr->onConnect();

    evb_.loopOnce(EVLOOP_NONBLOCK);
    discardSetupFrame();
  }

  void discardSetupFrame() {
    auto setupFrame = testTransport_->getWrittenData();
    ASSERT_NE(setupFrame, nullptr) << "Expected SETUP frame on connect";
  }

  std::unique_ptr<folly::IOBuf> getWrittenFrame() {
    return testTransport_->getWrittenData();
  }

  void injectFrame(std::unique_ptr<folly::IOBuf> frame) {
    size_t frameLength = frame->computeChainDataLength();
    auto lengthPrefix = folly::IOBuf::create(
        apache::thrift::fast_thrift::frame::kMetadataLengthSize);
    uint8_t* data = lengthPrefix->writableData();
    data[0] = static_cast<uint8_t>((frameLength >> 16) & 0xFF);
    data[1] = static_cast<uint8_t>((frameLength >> 8) & 0xFF);
    data[2] = static_cast<uint8_t>(frameLength & 0xFF);
    lengthPrefix->append(
        apache::thrift::fast_thrift::frame::kMetadataLengthSize);
    lengthPrefix->appendChain(std::move(frame));
    testTransport_->injectReadData(std::move(lengthPrefix));
  }

  apache::thrift::fast_thrift::frame::read::ParsedFrame parseWrittenFrame(
      std::unique_ptr<folly::IOBuf> data) {
    folly::IOBufQueue queue;
    queue.append(std::move(data));
    queue.trimStart(apache::thrift::fast_thrift::frame::kMetadataLengthSize);
    return apache::thrift::fast_thrift::frame::read::parseFrame(queue.move());
  }

  std::unique_ptr<folly::IOBuf> createPayloadResponse(
      uint32_t streamId,
      std::unique_ptr<folly::IOBuf> metadata,
      std::unique_ptr<folly::IOBuf> data) {
    return apache::thrift::fast_thrift::frame::write::serialize(
        apache::thrift::fast_thrift::frame::write::PayloadHeader{
            .streamId = streamId, .complete = true, .next = true},
        std::move(metadata),
        std::move(data));
  }

  apache::thrift::ResponseRpcMetadata createBasicResponseMetadata() {
    apache::thrift::ResponseRpcMetadata metadata;
    metadata.payloadMetadata().ensure().set_responseMetadata(
        apache::thrift::PayloadResponseMetadata{});
    return metadata;
  }

  std::shared_ptr<RecordedRequest> sendRecordedRequest() {
    auto request = std::make_shared<RecordedRequest>();
    apache::thrift::RpcOptions options;
    client_.adapter().sendRequestResponse(
        options,
        std::string_view{"method"},
        apache::thrift::RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE,
        folly::IOBuf::copyBuffer("request"),
        [this, request](
            folly::Expected<client::FastResponse, folly::exception_wrapper>&&
                result,
            const apache::thrift::RpcTransportStats&) noexcept {
          ++request->completions;
          request->streamActiveDuringCallback =
              streamStateHandler_->hasActiveStream(request->streamId);
          request->drainingDuringCallback = drainHandler_->isDraining();
          request->drainClosedDuringCallback = drainHandler_->isClosed();
          if (result.hasError()) {
            request->error = std::move(result.error());
          } else {
            request->data = std::move(result.value().data);
          }
        });
    evb_.loopOnce(EVLOOP_NONBLOCK);

    auto writtenFrame = getWrittenFrame();
    EXPECT_NE(writtenFrame, nullptr);
    if (writtenFrame != nullptr) {
      auto parsed = parseWrittenFrame(std::move(writtenFrame));
      EXPECT_TRUE(parsed.isValid());
      EXPECT_EQ(parsed.type(), frame::FrameType::REQUEST_RESPONSE);
      request->streamId = parsed.streamId();
    }
    return request;
  }

  void injectGoodResponse(uint32_t streamId) {
    injectFrame(createPayloadResponse(
        streamId,
        serializeResponseMetadata(
            createBasicResponseMetadata(),
            rocket::server::MetadataProtocol::BINARY),
        folly::IOBuf::copyBuffer("response")));
    evb_.loopOnce(EVLOOP_NONBLOCK);
  }

  void expectProtocolFailure(const RecordedRequest& request) {
    ASSERT_EQ(request.completions, 1);
    auto* error =
        request.error.get_exception<apache::thrift::TApplicationException>();
    ASSERT_NE(error, nullptr) << request.error.what().toStdString();
    EXPECT_EQ(error->getType(), apache::thrift::TApplicationException::UNKNOWN);
    EXPECT_FALSE(request.streamActiveDuringCallback);
    EXPECT_FALSE(streamStateHandler_->hasActiveStream(request.streamId));
    EXPECT_EQ(getWrittenFrame(), nullptr);
  }

  void verifyLocalProtocolFailure(frame::ComposedFrame malformed) {
    setupPipeline();
    auto request = sendRecordedRequest();
    auto unrelated = sendRecordedRequest();
    ASSERT_NE(request->streamId, 0u);
    ASSERT_NE(unrelated->streamId, 0u);
    ASSERT_EQ(streamStateHandler_->activeStreamCount(), 2);

    malformed.streamId = request->streamId;
    injectFrame(std::move(malformed).serialize());
    evb_.loopOnce(EVLOOP_NONBLOCK);

    expectProtocolFailure(*request);
    EXPECT_EQ(streamStateHandler_->activeStreamCount(), 1);
    EXPECT_EQ(drainHandler_->inFlight(), 1u);
    EXPECT_TRUE(streamStateHandler_->hasActiveStream(unrelated->streamId));
    EXPECT_EQ(unrelated->completions, 0);
    EXPECT_TRUE(testTransport_->good());

    injectGoodResponse(request->streamId);
    EXPECT_EQ(request->completions, 1);
    EXPECT_EQ(unrelated->completions, 0);
    EXPECT_EQ(streamStateHandler_->activeStreamCount(), 1);

    injectGoodResponse(unrelated->streamId);
    ASSERT_EQ(unrelated->completions, 1);
    EXPECT_FALSE(unrelated->error);
    ASSERT_NE(unrelated->data, nullptr);
    EXPECT_EQ(unrelated->data->toString(), "response");
    EXPECT_FALSE(unrelated->streamActiveDuringCallback);
    EXPECT_EQ(streamStateHandler_->activeStreamCount(), 0);
    EXPECT_EQ(drainHandler_->inFlight(), 0u);
    EXPECT_TRUE(testTransport_->good());
    EXPECT_EQ(getWrittenFrame(), nullptr);
  }

  void verifyProtocolFailureCompletesDrain(frame::ComposedFrame malformed) {
    setupPipeline();
    auto request = sendRecordedRequest();
    ASSERT_NE(request->streamId, 0u);

    injectFrame(
        frame::write::serialize(
            frame::write::ErrorHeader{
                .streamId = 0,
                .errorCode =
                    static_cast<uint32_t>(frame::ErrorCode::CONNECTION_CLOSE)},
            nullptr,
            nullptr));
    evb_.loopOnce(EVLOOP_NONBLOCK);
    ASSERT_TRUE(drainHandler_->isDraining());
    EXPECT_FALSE(drainHandler_->isClosed());
    EXPECT_EQ(drainHandler_->inFlight(), 1u);
    EXPECT_EQ(request->completions, 0);
    EXPECT_TRUE(streamStateHandler_->hasActiveStream(request->streamId));
    EXPECT_TRUE(testTransport_->good());
    EXPECT_EQ(getWrittenFrame(), nullptr);

    malformed.streamId = request->streamId;
    injectFrame(std::move(malformed).serialize());
    evb_.loopOnce(EVLOOP_NONBLOCK);

    expectProtocolFailure(*request);
    EXPECT_TRUE(request->drainingDuringCallback);
    EXPECT_FALSE(request->drainClosedDuringCallback);
    EXPECT_TRUE(drainHandler_->isClosed());
    EXPECT_EQ(drainHandler_->inFlight(), 0u);
    EXPECT_EQ(streamStateHandler_->activeStreamCount(), 0);
  }

  folly::EventBase evb_;
  TestAsyncTransport* testTransport_{nullptr};
  std::unique_ptr<client::ThriftClientTransportAdapter> transportAdapter_;
  IntegrationTestClient client_;
  PipelineOwner pipeline_;
  TestAllocator allocator_;
  // Borrowed; the pipeline owns it. Lets a test see the shared per-stream
  // map, which is otherwise invisible from outside the pipeline.
  apache::thrift::fast_thrift::rocket::client::handler::
      RocketClientStreamStateHandler* streamStateHandler_{nullptr};
  client::handler::ThriftClientGracefulDrainHandler* drainHandler_{nullptr};
};

// =============================================================================
// Request/Response Flow
// =============================================================================

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    RequestFlowsThroughPipelineToSocket) {
  setupPipeline();

  auto metadata = createBasicResponseMetadata();
  auto serializedMetadata = serializeResponseMetadata(
      metadata,
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);

  auto future =
      client_.sendBenchRequest(folly::IOBuf::copyBuffer("test payload"));

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  ASSERT_NE(requestFrame, nullptr) << "Expected request frame to be written";

  auto parsed = parseWrittenFrame(std::move(requestFrame));
  ASSERT_TRUE(parsed.isValid()) << "Failed to parse request frame";
  EXPECT_EQ(
      parsed.type(),
      apache::thrift::fast_thrift::frame::FrameType::REQUEST_RESPONSE);

  // Deliver a synthetic response so the per-request ThriftRequestContext is
  // freed by the AppAdapter.
  injectFrame(createPayloadResponse(
      parsed.streamId(),
      std::move(serializedMetadata),
      folly::IOBuf::copyBuffer("cleanup")));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    ResponseFlowsFromSocketThroughPipeline) {
  setupPipeline();

  auto metadata = createBasicResponseMetadata();

  auto future = client_.sendBenchRequest(folly::IOBuf::copyBuffer("test"));

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  ASSERT_NE(requestFrame, nullptr);
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  auto responseFrame = createPayloadResponse(
      streamId,
      serializeResponseMetadata(
          metadata,
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("response payload"));

  injectFrame(std::move(responseFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  ASSERT_TRUE(future.isReady());
  auto response = std::move(future).value();
  ASSERT_NE(response, nullptr);
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest, ResponseStatsDeliveredToCallback) {
  setupPipeline();

  auto metadataBuf = serializeResponseMetadata(
      createBasicResponseMetadata(),
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol::BINARY);
  const uint32_t metadataLen =
      static_cast<uint32_t>(metadataBuf->computeChainDataLength());
  const std::string dataStr = "response payload";
  const uint32_t dataLen = static_cast<uint32_t>(dataStr.size());

  bool handlerCalled = false;
  bool hadValue = false;
  apache::thrift::RpcTransportStats capturedStats;

  apache::thrift::RpcOptions options;
  client_.adapter().sendRequestResponse(
      options,
      std::string_view{"method"},
      apache::thrift::RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE,
      folly::IOBuf::copyBuffer("request"),
      [&](folly::Expected<
              apache::thrift::fast_thrift::thrift::client::FastResponse,
              folly::exception_wrapper>&& result,
          const apache::thrift::RpcTransportStats& stats) noexcept {
        handlerCalled = true;
        hadValue = result.hasValue();
        capturedStats = stats;
      });

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  ASSERT_NE(requestFrame, nullptr);
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  const uint32_t streamId = parsedRequest.streamId();

  injectFrame(createPayloadResponse(
      streamId, std::move(metadataBuf), folly::IOBuf::copyBuffer(dataStr)));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  ASSERT_TRUE(handlerCalled);
  ASSERT_TRUE(hadValue);
  // The rocket stats handler stamps the response wire sizes off the parsed
  // frame; the bridge forwards them to the callback as RpcTransportStats.
  EXPECT_EQ(capturedStats.responseSerializedSizeBytes, dataLen);
  EXPECT_EQ(capturedStats.responseWireSizeBytes, dataLen);
  EXPECT_EQ(
      capturedStats.responseMetadataAndPayloadSizeBytes, metadataLen + dataLen);
  // The request sizes are parked on the stream's entry in the shared context
  // map. Compared against the frame that actually went out rather than a
  // literal, so the expectation cannot drift with the metadata encoding.
  EXPECT_EQ(capturedStats.requestSerializedSizeBytes, parsedRequest.dataSize());
  EXPECT_EQ(capturedStats.requestWireSizeBytes, parsedRequest.dataSize());
  EXPECT_EQ(
      capturedStats.requestMetadataAndPayloadSizeBytes,
      parsedRequest.payloadSize());
  // Both latencies are measured from the write-completion mark, and this
  // pipeline is built on the non-tracking connection, which never fires one.
  // They must stay at the "not measured" zero rather than being reported as
  // an interval starting at the clock's epoch.
  EXPECT_EQ(capturedStats.requestWriteLatency.count(), 0);
  EXPECT_EQ(capturedStats.responseRoundTripLatency.count(), 0);
  // The entry the request opened has to close again. This map is per
  // connection and unbounded, so a missed erase on any completion path is a
  // leak that lasts as long as the connection does.
  if (streamStateHandler_ == nullptr) {
    ADD_FAILURE() << "stream state handler was not wired into the pipeline";
    return;
  }
  EXPECT_EQ(streamStateHandler_->activeStreamCount(), 0);
}

// =============================================================================
// Error Handling
// =============================================================================

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    UnexpectedRequestNCompletesOnlyOriginalRequest) {
  verifyLocalProtocolFailure(
      frame::ComposedFrame{
          .frameType = frame::FrameType::REQUEST_N, .requestN = 1});
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    NonIgnorableExtCompletesOnlyOriginalRequest) {
  verifyLocalProtocolFailure(
      frame::ComposedFrame{
          .frameType = frame::FrameType::EXT, .extendedType = 0});
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    PayloadWithoutNextCompletesOnlyOriginalRequest) {
  verifyLocalProtocolFailure(
      frame::ComposedFrame{.frameType = frame::FrameType::PAYLOAD});
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    CompleteOnlyPayloadPreservesTerminalRequestContext) {
  verifyLocalProtocolFailure(
      frame::ComposedFrame{
          .frameType = frame::FrameType::PAYLOAD, .complete = true});
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    PeerCancelPreservesTerminalRequestContext) {
  verifyLocalProtocolFailure(
      frame::ComposedFrame{.frameType = frame::FrameType::CANCEL});
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    IgnorableExtKeepsOriginalRequestPending) {
  setupPipeline();
  auto request = sendRecordedRequest();
  ASSERT_NE(request->streamId, 0u);

  injectFrame(
      frame::write::serialize(
          frame::write::ExtHeader{
              .streamId = request->streamId, .extendedType = 0, .ignore = true},
          nullptr,
          nullptr));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(request->completions, 0);
  EXPECT_TRUE(streamStateHandler_->hasActiveStream(request->streamId));
  EXPECT_EQ(drainHandler_->inFlight(), 1u);
  EXPECT_EQ(getWrittenFrame(), nullptr);

  injectGoodResponse(request->streamId);
  ASSERT_EQ(request->completions, 1);
  EXPECT_FALSE(request->error);
  ASSERT_NE(request->data, nullptr);
  EXPECT_EQ(request->data->toString(), "response");
  EXPECT_FALSE(request->streamActiveDuringCallback);
  EXPECT_EQ(streamStateHandler_->activeStreamCount(), 0);
  EXPECT_EQ(drainHandler_->inFlight(), 0u);
  EXPECT_EQ(getWrittenFrame(), nullptr);
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    UnexpectedRequestNDeliversFailureBeforeDrainCompletes) {
  verifyProtocolFailureCompletesDrain(
      frame::ComposedFrame{
          .frameType = frame::FrameType::REQUEST_N, .requestN = 1});
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest,
    NonIgnorableExtDeliversFailureBeforeDrainCompletes) {
  verifyProtocolFailureCompletesDrain(
      frame::ComposedFrame{
          .frameType = frame::FrameType::EXT, .extendedType = 0});
}

TEST_F(ThriftClientAppAdapterIntegrationTest, ErrorFramePropagatesException) {
  setupPipeline();

  auto future = client_.sendBenchRequest(folly::IOBuf::copyBuffer("test"));

  evb_.loopOnce(EVLOOP_NONBLOCK);

  auto requestFrame = getWrittenFrame();
  auto parsedRequest = parseWrittenFrame(std::move(requestFrame));
  uint32_t streamId = parsedRequest.streamId();

  auto errorFrame = apache::thrift::fast_thrift::frame::write::serialize(
      apache::thrift::fast_thrift::frame::write::ErrorHeader{
          .streamId = streamId, .errorCode = kErrorCodeApplicationError},
      nullptr,
      folly::IOBuf::copyBuffer("Application error occurred"));

  injectFrame(std::move(errorFrame));

  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);

  // The adapter delivers the response (including error frames) to the handler.
  // Error decoding is the client's responsibility, not the adapter's.
  ASSERT_TRUE(future.isReady());
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest, WriteOnClosedAdapterReturnsError) {
  setupPipeline();

  // Simulate fatal connection error that closes the adapter
  evb_.runInEventBaseThreadAlwaysEnqueue([this] {
    client_.adapter().onException(
        folly::make_exception_wrapper<
            apache::thrift::transport::TTransportException>(
            apache::thrift::transport::TTransportException::END_OF_FILE,
            "Connection error"));
  });
  channel_pipeline::test::loopUntilIdle(evb_);

  auto future = client_.sendBenchRequest(folly::IOBuf::copyBuffer("test"));
  channel_pipeline::test::loopUntilIdle(evb_);

  ASSERT_TRUE(future.isReady());
  EXPECT_TRUE(future.result().hasException());
  EXPECT_TRUE(future.result()
                  .exception()
                  .is_compatible_with<
                      apache::thrift::transport::TTransportException>());
}

TEST_F(
    ThriftClientAppAdapterIntegrationTest, WriteOnClosingAdapterReturnsError) {
  setupPipeline();

  // Send a request first — it should remain pending after the Closing
  // transition (graceful drain semantics).
  auto inflightFuture =
      client_.sendBenchRequest(folly::IOBuf::copyBuffer("inflight"));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  auto pendingFrame = getWrittenFrame();
  auto pendingParsed = parseWrittenFrame(std::move(pendingFrame));

  // Simulate CONNECTION_CLOSE: fires NOT_OPEN exception which transitions
  // state_ to State::Closing
  evb_.runInEventBaseThreadAlwaysEnqueue([this] {
    client_.adapter().onException(
        folly::make_exception_wrapper<
            apache::thrift::transport::TTransportException>(
            apache::thrift::transport::TTransportException::NOT_OPEN,
            "Connection closed by server"));
  });
  channel_pipeline::test::loopUntilIdle(evb_);

  // Open → Closing must NOT drain the inflight request.
  EXPECT_FALSE(inflightFuture.isReady());

  auto future = client_.sendBenchRequest(folly::IOBuf::copyBuffer("test"));
  channel_pipeline::test::loopUntilIdle(evb_);

  ASSERT_TRUE(future.isReady());
  EXPECT_TRUE(future.result().hasException());
  auto* ex =
      future.result()
          .exception()
          .get_exception<apache::thrift::transport::TTransportException>();
  ASSERT_NE(ex, nullptr);
  EXPECT_EQ(
      ex->getType(), apache::thrift::transport::TTransportException::NOT_OPEN);
  // Pre-send error message should embed the underlying lastError_ text.
  EXPECT_NE(
      std::string(ex->what()).find("Connection closed by server"),
      std::string::npos);

  // Deliver a synthetic response for the inflight request so its
  // ThriftRequestContext is freed by the AppAdapter.
  injectFrame(createPayloadResponse(
      pendingParsed.streamId(),
      serializeResponseMetadata(
          createBasicResponseMetadata(),
          apache::thrift::fast_thrift::rocket::server::MetadataProtocol::
              BINARY),
      folly::IOBuf::copyBuffer("cleanup")));
  evb_.loopOnce(EVLOOP_NONBLOCK);
  evb_.loopOnce(EVLOOP_NONBLOCK);
}

} // namespace apache::thrift::fast_thrift::thrift

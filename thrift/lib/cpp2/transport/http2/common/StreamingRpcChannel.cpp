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

#include <thrift/lib/cpp2/transport/http2/common/StreamingRpcChannel.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <utility>

#include <glog/logging.h>

#include <folly/ExceptionWrapper.h>
#include <folly/io/async/EventBaseManager.h>
#include <proxygen/lib/http/HTTPMessage.h>
#include <proxygen/lib/http/session/HTTPTransaction.h>
#include <thrift/lib/cpp/ContextStack.h>
#include <thrift/lib/cpp2/async/HTTPStreamFraming.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/server/Cpp2ConnContext.h>
#include <thrift/lib/cpp2/server/Cpp2Worker.h>
#include <thrift/lib/cpp2/server/ThriftProcessor.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/transport/core/ThriftClientCallback.h>

THRIFT_FLAG_DEFINE_int64(h2_stream_server_credits, 100);

namespace apache::thrift {

using proxygen::HTTPMessage;
namespace http_stream = detail::http_stream;

namespace {

constexpr std::chrono::seconds kStopCheckInterval{1};
// Stands in for no stream expire time: proxygen's idle timer has no off.
constexpr std::chrono::hours kNoTimeout{24};

// The server's stream expire time; zero means none.
std::chrono::milliseconds streamExpireTimeout(Cpp2Worker& worker) {
  const auto timeout = worker.getServer()->getStreamExpireTime();
  return timeout.count() > 0 ? timeout : kNoTimeout;
}

// At least one credit: with none, the stream would send no items.
int32_t initialCredits() {
  const int64_t credits = THRIFT_FLAG(h2_stream_server_credits);
  return static_cast<int32_t>(
      std::clamp<int64_t>(credits, 1, std::numeric_limits<int32_t>::max()));
}

std::unique_ptr<folly::IOBuf> rpcErrorFrame(
    StreamRpcErrorCode code, std::string what) {
  StreamRpcError error;
  error.code() = code;
  error.name_utf8() =
      apache::thrift::TEnumTraits<StreamRpcErrorCode>::findName(code);
  error.what_utf8() = std::move(what);
  return http_stream::encodeFrame(
      http_stream::FrameType::RPC_ERROR,
      CompactSerializer::serialize<folly::IOBufQueue>(error).move());
}

} // namespace

std::shared_ptr<StreamingRpcChannel> StreamingRpcChannel::create(
    proxygen::HTTPTransaction* toHttp2,
    ThriftProcessor* processor,
    std::shared_ptr<Cpp2Worker> worker) {
  return std::shared_ptr<StreamingRpcChannel>(
      new StreamingRpcChannel(toHttp2, processor, std::move(worker)),
      folly::DelayedDestruction::Destructor());
}

StreamingRpcChannel::StreamingRpcChannel(
    proxygen::HTTPTransaction* toHttp2,
    ThriftProcessor* processor,
    std::shared_ptr<Cpp2Worker> worker)
    : processor_(processor),
      worker_(std::move(worker)),
      evb_(folly::EventBaseManager::get()->getExistingEventBase()),
      httpTransaction_(toHttp2),
      activeRequestsGuard_{worker_->getActiveRequestsGuard()},
      stopCheck_(folly::AsyncTimeout::make(*evb_, [this]() noexcept {
        onStopCheck();
      })) {}

void StreamingRpcChannel::sendThriftResponse(
    ResponseRpcMetadata&& metadata,
    std::unique_ptr<folly::IOBuf> payload) noexcept {
  DCHECK(evb_->isInEventBaseThread());
  if (httpTransaction_) {
    sendResponse(*httpTransaction_, std::move(metadata), std::move(payload));
  }
}

void StreamingRpcChannel::sendThriftRequest(
    RequestMetadata&&,
    std::unique_ptr<folly::IOBuf>,
    std::unique_ptr<ThriftClientCallback>) noexcept {
  LOG(DFATAL) << "StreamingRpcChannel is server side only";
}

folly::EventBase* StreamingRpcChannel::getEventBase() noexcept {
  return evb_;
}

StreamClientCallback* StreamingRpcChannel::createStreamClientCallback(
    std::shared_ptr<ContextStack> contextStack,
    ProtocolId protocol,
    const std::string& methodName) noexcept {
  DCHECK(evb_->isInEventBaseThread());
  contextStack_ = std::move(contextStack);
  protocol_ = protocol;
  methodName_ = methodName;
  return this;
}

void StreamingRpcChannel::onH2StreamBegin(
    std::unique_ptr<HTTPMessage> headers) noexcept {
  headers_ = std::move(headers);
}

void StreamingRpcChannel::onH2BodyFrame(
    std::unique_ptr<folly::IOBuf> contents) noexcept {
  body_.append(std::move(contents));
}

void StreamingRpcChannel::onH2StreamEnd() noexcept {
  auto decoded = decodeRequest(*headers_, body_.move());
  if (decoded.hasError()) {
    sendErrorResponse(
        decoded.error().message,
        decoded.error().protocol,
        decoded.error().methodName);
    return;
  }
  auto& metadata = decoded->metadata;
  // Checked once the request is decoded: the client reads the error only in
  // its own protocol.
  if (worker_->isStopping()) {
    sendErrorResponse(
        "Server shutting down",
        apache::thrift::can_throw(*metadata.protocol()),
        std::string(apache::thrift::can_throw(*metadata.name()).view()));
    return;
  }
  // ThriftRequestHandler picks this channel for a single rpckind header of 4.
  DCHECK(*metadata.kind() == RpcKind::SINGLE_REQUEST_STREAMING_RESPONSE);
  processor_->onThriftRequest(
      std::move(metadata),
      std::move(decoded->payload),
      shared_from_this(),
      makeConnContext(*headers_, httpTransaction_, *worker_));
}

void StreamingRpcChannel::onH2StreamClosed(
    proxygen::ProxygenError error,
    std::string /* errorDescription */) noexcept {
  // As on Rocket, a stream cut by a timeout ends in an error.
  const bool timedOut =
      error == proxygen::kErrorTimeout || error == proxygen::kErrorWriteTimeout;
  closeTransaction(
      timedOut ? details::STREAM_ENDING_TYPES::ERROR
               : details::STREAM_ENDING_TYPES::CANCEL);
}

void StreamingRpcChannel::onH2EgressResumed() noexcept {
  if (!serverCallback_ || owedCredits_ == 0) {
    return;
  }
  // Can end the stream.
  std::ignore =
      serverCallback_->onStreamRequestN(std::exchange(owedCredits_, 0));
}

bool StreamingRpcChannel::onFirstResponse(
    FirstResponsePayload&& firstResponse,
    folly::EventBase*,
    StreamServerCallback* serverCallback) {
  DestructorGuard dg(this);
  if (!httpTransaction_) {
    serverCallback->onStreamCancel();
    notifyStreamEnd(details::STREAM_ENDING_TYPES::CANCEL);
    return false;
  }
  std::unique_ptr<folly::IOBuf> frame;
  try {
    frame = http_stream::encodeFrame(
        http_stream::FrameType::FIRST_RESPONSE,
        std::move(firstResponse.payload));
  } catch (const std::exception& ex) {
    // As on Rocket, the client gets the error and the server stream ends.
    sendErrorResponse(ex.what(), protocol_, methodName_);
    serverCallback->onStreamCancel();
    notifyStreamEnd(details::STREAM_ENDING_TYPES::CANCEL);
    return false;
  }
  serverCallback_ = serverCallback;
  auto message = makeResponseMessage(std::move(firstResponse.metadata));
  message.getHeaders().set(
      http_stream::kHeader, std::string(http_stream::kVersion));
  // The request has ended, so proxygen times the stream only while it waits
  // for the client to take more of the response.
  httpTransaction_->setIdleTimeout(streamExpireTimeout(*worker_));
  httpTransaction_->sendHeaders(message);
  send(std::move(frame));
  stopCheck_->scheduleTimeout(kStopCheckInterval);
  if (worker_->isStopping()) {
    stopSeen_ = true;
    closeForServerStop();
    return false;
  }
  const int32_t credits = initialCredits();
  creditBatch_ = credits - credits / 2;
  return serverCallback->onStreamRequestN(credits);
}

void StreamingRpcChannel::onFirstResponseError(folly::exception_wrapper ew) {
  DestructorGuard dg(this);
  ew.handle(
      [&](apache::thrift::detail::EncodedFirstResponseError& err) {
        sendThriftResponse(
            std::move(err.encoded.metadata), std::move(err.encoded.payload));
      },
      [&](...) {
        sendErrorResponse(ew.what().toStdString(), protocol_, methodName_);
      });
}

bool StreamingRpcChannel::onStreamNext(StreamPayload&& payload) {
  DestructorGuard dg(this);
  if (!sendFrame([&] {
        return http_stream::encodePayloadFrame(
            http_stream::FrameType::PAYLOAD, std::move(payload));
      })) {
    return false;
  }
  ++owedCredits_;
  // Proxygen reports a pause on the send that fills the window.
  if (owedCredits_ < creditBatch_ ||
      (httpTransaction_ && httpTransaction_->isEgressPaused())) {
    return true;
  }
  return serverCallback_->onStreamRequestN(std::exchange(owedCredits_, 0));
}

void StreamingRpcChannel::onStreamError(folly::exception_wrapper ew) {
  DestructorGuard dg(this);
  std::unique_ptr<folly::IOBuf> frame;
  try {
    ew.handle(
        [&](apache::thrift::detail::EncodedStreamError& err) {
          frame = http_stream::encodePayloadFrame(
              http_stream::FrameType::ERROR, std::move(err.encoded));
        },
        [&](apache::thrift::detail::EncodedStreamRpcError& err) {
          frame = http_stream::encodeFrame(
              http_stream::FrameType::RPC_ERROR, std::move(err.encoded));
        },
        [&](...) {
          frame = rpcErrorFrame(
              StreamRpcErrorCode::UNKNOWN, ew.what().toStdString());
        });
  } catch (const std::exception& ex) {
    frame = rpcErrorFrame(StreamRpcErrorCode::UNKNOWN, ex.what());
  }
  notifyStreamEnd(details::STREAM_ENDING_TYPES::ERROR);
  sendLast(std::move(frame));
}

void StreamingRpcChannel::onStreamComplete() {
  DestructorGuard dg(this);
  notifyStreamEnd(details::STREAM_ENDING_TYPES::COMPLETE);
  sendLast(http_stream::encodeFrame(http_stream::FrameType::COMPLETE));
}

bool StreamingRpcChannel::onStreamHeaders(HeadersPayload&& headers) {
  DestructorGuard dg(this);
  return sendFrame(
      [&] { return http_stream::encodeHeadersFrame(headers.payload); });
}

void StreamingRpcChannel::resetServerCallback(
    StreamServerCallback& serverCallback) {
  serverCallback_ = &serverCallback;
}

void StreamingRpcChannel::sendErrorResponse(
    const std::string& message,
    ProtocolId protocol,
    const std::string& methodName) noexcept {
  sendThriftResponse(
      ResponseRpcMetadata{},
      serializeErrorResponse(message, protocol, methodName));
}

void StreamingRpcChannel::closeTransaction(
    details::STREAM_ENDING_TYPES endReason) {
  httpTransaction_ = nullptr;
  stopCheck_->cancelTimeout();
  if (auto* serverCallback = std::exchange(serverCallback_, nullptr)) {
    notifyStreamEnd(endReason);
    serverCallback->onStreamCancel();
  }
}

// The server stop check, once a second until the HTTP/2 stream closes.
// Proxygen tells no handler that its session is draining, so an open stream
// would hold up the server's stop until its join timeout aborts it: a stop
// ends a running stream, and a check later resets the HTTP/2 stream of a
// client that has not read its end.
void StreamingRpcChannel::onStopCheck() {
  DestructorGuard dg(this);
  if (stopSeen_) {
    reset();
    return;
  }
  if (worker_->isStopping()) {
    stopSeen_ = true;
    if (serverCallback_) {
      // Schedules the next check, unless the HTTP/2 stream closes.
      closeForServerStop();
      return;
    }
  }
  stopCheck_->scheduleTimeout(kStopCheckInterval);
}

// Resets the HTTP/2 stream. Proxygen can report the close later, while it
// takes no more writes, so the channel closes it now.
void StreamingRpcChannel::reset() {
  httpTransaction_->sendAbort();
  closeTransaction(details::STREAM_ENDING_TYPES::CANCEL);
}

void StreamingRpcChannel::closeForServerStop() {
  closeWithError(
      StreamRpcErrorCode::SERVER_CLOSING_CONNECTION,
      "Server closing connection, cancelling stream",
      details::STREAM_ENDING_TYPES::CANCEL);
}

// Ends the stream with an RPC_ERROR frame, as Rocket does, and the server
// stream with it.
void StreamingRpcChannel::closeWithError(
    StreamRpcErrorCode code,
    std::string what,
    details::STREAM_ENDING_TYPES endReason) {
  DCHECK(serverCallback_);
  auto* serverCallback = serverCallback_;
  notifyStreamEnd(endReason);
  sendLast(rpcErrorFrame(code, std::move(what)));
  serverCallback->onStreamCancel();
}

// A frame that cannot be built (too large for its length) ends the stream
// with the error instead, as on Rocket, and the server stream with it, as
// returning false requires.
template <typename MakeFrame>
bool StreamingRpcChannel::sendFrame(MakeFrame makeFrame) {
  std::unique_ptr<folly::IOBuf> frame;
  try {
    frame = makeFrame();
  } catch (const std::exception& ex) {
    closeWithError(
        StreamRpcErrorCode::UNKNOWN,
        ex.what(),
        details::STREAM_ENDING_TYPES::ERROR);
    return false;
  }
  send(std::move(frame));
  return true;
}

// Unguarded: `sendBody` only queues, so it cannot close the HTTP/2 stream.
void StreamingRpcChannel::send(std::unique_ptr<folly::IOBuf> frame) {
  if (httpTransaction_) {
    httpTransaction_->sendBody(std::move(frame));
  }
}

// Ends the response with `frame`. The channel stays until the HTTP/2 stream
// closes.
void StreamingRpcChannel::sendLast(std::unique_ptr<folly::IOBuf> frame) {
  serverCallback_ = nullptr;
  if (!httpTransaction_) {
    return;
  }
  httpTransaction_->sendBody(std::move(frame));
  // Can close the HTTP/2 stream, which clears `httpTransaction_`.
  httpTransaction_->sendEOM();
  if (httpTransaction_ && !stopCheck_->isScheduled()) {
    stopCheck_->scheduleTimeout(kStopCheckInterval);
  }
}

// As on Rocket, the stream event handlers hear how the stream ended.
void StreamingRpcChannel::notifyStreamEnd(
    details::STREAM_ENDING_TYPES endReason) {
  if (contextStack_) {
    contextStack_->onStreamFinally(endReason);
  }
}

} // namespace apache::thrift

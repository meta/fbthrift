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

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include <folly/io/IOBufQueue.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/DelayedDestruction.h>
#include <thrift/lib/cpp/StreamEventHandler.h>
#include <thrift/lib/cpp2/Flags.h>
#include <thrift/lib/cpp2/async/StreamCallbacks.h>
#include <thrift/lib/cpp2/transport/http2/common/H2Channel.h>

// Items a server stream may produce ahead of what the HTTP/2 stream takes.
THRIFT_FLAG_DECLARE_int64(h2_stream_server_credits);

namespace apache::thrift {

// Serves a stream request (`rpckind: 4`) over HTTP/2, server side only. The
// request is read as a single request is; the stream goes out as the frames of
// the response (see HTTPStreamFraming.h), and HTTP/2 flow control holds the
// server back while the client does not read.
//
// The channel is the stream's StreamClientCallback. The handler keeps it until
// the HTTP/2 stream closes, which cancels a stream still running. A stream
// callback holds a DestructorGuard while it runs: a send can close the HTTP/2
// stream, and the handler then lets go of the channel.
class StreamingRpcChannel final : public H2Channel,
                                  public StreamClientCallback,
                                  public folly::DelayedDestruction {
 public:
  // Destroyed through DelayedDestruction once its last owner lets go.
  static std::shared_ptr<StreamingRpcChannel> create(
      proxygen::HTTPTransaction* toHttp2,
      ThriftProcessor* processor,
      std::shared_ptr<Cpp2Worker> worker);

 private:
  StreamingRpcChannel(
      proxygen::HTTPTransaction* toHttp2,
      ThriftProcessor* processor,
      std::shared_ptr<Cpp2Worker> worker);

  ~StreamingRpcChannel() override = default;

  void sendThriftResponse(
      ResponseRpcMetadata&& metadata,
      std::unique_ptr<folly::IOBuf> payload) noexcept override;

  // Never called: the channel is server side only.
  void sendThriftRequest(
      RequestMetadata&& metadata,
      std::unique_ptr<folly::IOBuf> payload,
      std::unique_ptr<ThriftClientCallback> callback) noexcept override;

  folly::EventBase* getEventBase() noexcept override;

  StreamClientCallback* createStreamClientCallback(
      std::shared_ptr<ContextStack> contextStack,
      ProtocolId protocol,
      const std::string& methodName) noexcept override;

  void onH2StreamBegin(
      std::unique_ptr<proxygen::HTTPMessage> headers) noexcept override;

  void onH2BodyFrame(std::unique_ptr<folly::IOBuf> contents) noexcept override;

  void onH2StreamEnd() noexcept override;

  void onH2StreamClosed(
      proxygen::ProxygenError error,
      std::string errorDescription) noexcept override;

  void onH2EgressResumed() noexcept override;

  bool onFirstResponse(
      FirstResponsePayload&& firstResponse,
      folly::EventBase* evb,
      StreamServerCallback* serverCallback) override;

  void onFirstResponseError(folly::exception_wrapper ew) override;

  bool onStreamNext(StreamPayload&& payload) override;

  void onStreamError(folly::exception_wrapper ew) override;

  void onStreamComplete() override;

  bool onStreamHeaders(HeadersPayload&& headers) override;

  void resetServerCallback(StreamServerCallback& serverCallback) override;

  void sendErrorResponse(
      const std::string& message,
      ProtocolId protocol,
      const std::string& methodName) noexcept;

  // The HTTP/2 stream takes no more writes: a server stream still running is
  // cancelled.
  void closeTransaction(details::STREAM_ENDING_TYPES endReason);

  void onStopCheck();

  void reset();

  void closeForServerStop();

  void closeWithError(
      StreamRpcErrorCode code,
      std::string what,
      details::STREAM_ENDING_TYPES endReason);

  template <typename MakeFrame>
  bool sendFrame(MakeFrame makeFrame);

  void send(std::unique_ptr<folly::IOBuf> frame);

  void sendLast(std::unique_ptr<folly::IOBuf> frame);

  void notifyStreamEnd(details::STREAM_ENDING_TYPES endReason);

  // Owned by the server.
  ThriftProcessor* processor_;
  std::shared_ptr<Cpp2Worker> worker_;
  folly::EventBase* evb_;
  // Null once the HTTP/2 stream has closed.
  proxygen::HTTPTransaction* httpTransaction_;
  std::unique_ptr<proxygen::HTTPMessage> headers_;
  folly::IOBufQueue body_{folly::IOBufQueue::cacheChainLength()};
  std::shared_ptr<void> activeRequestsGuard_;

  // Set when the handler returns a stream.
  std::shared_ptr<ContextStack> contextStack_;
  ProtocolId protocol_{ProtocolId::COMPACT};
  std::string methodName_;
  // Set while the server stream runs.
  StreamServerCallback* serverCallback_{nullptr};
  // Credits of sent items not yet returned to the server stream.
  int32_t owedCredits_{0};
  // Half the initial credits, as a Rocket client grants them.
  int32_t creditBatch_{1};
  bool stopSeen_{false};
  const std::unique_ptr<folly::AsyncTimeout> stopCheck_;
};

} // namespace apache::thrift

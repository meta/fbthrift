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

#include <thrift/lib/cpp2/async/HTTPStreamCallback.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include <fmt/core.h>
#include <folly/Try.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/DelayedDestruction.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/async/HTTPClientChannel.h>
#include <thrift/lib/cpp2/async/HTTPStreamFraming.h>

namespace apache::thrift {

namespace {

namespace http_stream = detail::http_stream;
using transport::TTransportException;

// Stands in for none after the first response, as proxygen's idle timer has
// no off; the chunk timeout takes over.
constexpr std::chrono::hours kNoTimeout{24};
// How long a response may stay open after the stream's last frame.
constexpr std::chrono::seconds kResponseEndTimeout{1};

class HTTPStreamCallbackImpl final : public HTTPStreamCallback,
                                     public folly::DelayedDestruction {
 public:
  HTTPStreamCallbackImpl(
      StreamClientCallback* clientCallback,
      folly::EventBase* evb,
      const RpcOptions& rpcOptions)
      : clientCallback_(clientCallback),
        evb_(evb),
        credits_(std::max(rpcOptions.getChunkBufferSize(), 0)),
        chunkTimeout_(rpcOptions.getChunkTimeout()),
        // As on Rocket, an unset first-chunk timeout is the chunk timeout.
        firstChunkTimeout_(
            rpcOptions.getFirstChunkTimeout().count() > 0
                ? rpcOptions.getFirstChunkTimeout()
                : chunkTimeout_),
        chunkTimer_(folly::AsyncTimeout::make(*evb, [this]() noexcept {
          onChunkTimeout();
        })) {}

  HTTPStreamCallbackImpl(const HTTPStreamCallbackImpl&) = delete;
  HTTPStreamCallbackImpl& operator=(const HTTPStreamCallbackImpl&) = delete;
  HTTPStreamCallbackImpl(HTTPStreamCallbackImpl&&) = delete;
  HTTPStreamCallbackImpl& operator=(HTTPStreamCallbackImpl&&) = delete;

  void failToStart(folly::exception_wrapper ew) override {
    DestructorGuard dg(this);
    fail(std::move(ew), /* reset = */ false);
    maybeDestroy();
  }

  void setTransaction(proxygen::HTTPTransaction* txn) noexcept override {
    txn_ = txn;
  }

  void detachTransaction() noexcept override {
    DestructorGuard dg(this);
    txn_ = nullptr;
    maybeDestroy();
  }

  void onHeadersComplete(
      std::unique_ptr<proxygen::HTTPMessage> msg) noexcept override {
    framed_ = msg->is2xxResponse() &&
        msg->getHeaders().getSingleOrEmpty(http_stream::kHeader) ==
            http_stream::kVersion;
    msg_ = std::move(msg);
  }

  void onBody(std::unique_ptr<folly::IOBuf> body) noexcept override {
    DestructorGuard dg(this);
    if (!ended_) {
      body_.append(std::move(body));
      if (framed_) {
        readFrames();
      }
    }
    maybeDestroy();
  }

  void onTrailers(std::unique_ptr<proxygen::HTTPHeaders>) noexcept override {}

  void onEOM() noexcept override {
    DestructorGuard dg(this);
    if (!ended_) {
      if (!framed_) {
        onSingleResponse();
      } else if (!terminalReceived_) {
        fail(
            folly::make_exception_wrapper<TTransportException>(
                TTransportException::END_OF_FILE,
                "Stream response ended before the stream did"),
            /* reset = */ false);
      }
    }
    maybeDestroy();
  }

  void onError(const proxygen::HTTPException& error) noexcept override {
    DestructorGuard dg(this);
    const bool timeout =
        error.getProxygenError() == proxygen::ProxygenError::kErrorTimeout;
    // After the stream's last frame its outcome is decided: the frames still
    // waiting for credits are delivered as the client reads.
    if (!terminalReceived_) {
      // As on Rocket, a timeout also cancels the server stream.
      fail(detail::toTransportException(error), /* reset = */ timeout);
    } else if (timeout && txn_) {
      // The response stayed open after the stream's last frame.
      txn_->sendAbort();
    }
    maybeDestroy();
  }

  void onEgressPaused() noexcept override {}

  void onEgressResumed() noexcept override {}

  bool onStreamRequestN(int32_t credits) override {
    DestructorGuard dg(this);
    credits_ += credits;
    deliver();
    const bool alive = !ended_;
    maybeDestroy();
    return alive;
  }

  void onStreamCancel() override {
    DestructorGuard dg(this);
    end(/* reset = */ true);
    maybeDestroy();
  }

  void resetClientCallback(StreamClientCallback& clientCallback) override {
    clientCallback_ = &clientCallback;
  }

 private:
  ~HTTPStreamCallbackImpl() override = default;

  static bool isTerminal(http_stream::FrameType type) {
    return type == http_stream::FrameType::COMPLETE ||
        type == http_stream::FrameType::ERROR ||
        type == http_stream::FrameType::RPC_ERROR;
  }

  static folly::exception_wrapper corrupted(std::string message) {
    return folly::make_exception_wrapper<TTransportException>(
        TTransportException::CORRUPTED_DATA, std::move(message));
  }

  void readFrames() {
    try {
      while (auto frame = http_stream::popFrame(body_)) {
        if (!firstResponseDelivered_) {
          if (frame->type != http_stream::FrameType::FIRST_RESPONSE) {
            fail(corrupted("Stream response without a first response"), true);
            return;
          }
          if (!deliverFirstResponse(std::move(frame->body))) {
            return;
          }
          continue;
        }
        if (terminalReceived_ ||
            frame->type == http_stream::FrameType::FIRST_RESPONSE) {
          fail(corrupted("Unexpected stream frame"), /* reset = */ true);
          return;
        }
        terminalReceived_ = isTerminal(frame->type);
        pending_.push_back(std::move(*frame));
      }
    } catch (...) {
      fail(folly::exception_wrapper(std::current_exception()), true);
      return;
    }
    deliver();
  }

  // Returns false if the client ended the stream inline.
  bool deliverFirstResponse(std::unique_ptr<folly::IOBuf> payload) {
    firstResponseDelivered_ = true;
    if (txn_) {
      // The request timeout covers only the first response.
      txn_->setIdleTimeout(kNoTimeout);
    }
    updateChunkTimeout(/* itemArrived = */ false);
    return clientCallback_->onFirstResponse(
        FirstResponsePayload(std::move(payload), responseMetadata()),
        evb_,
        this);
  }

  void onSingleResponse() {
    if (auto error = detail::checkSingleResponse(msg_.get(), !body_.empty())) {
      fail(std::move(error), /* reset = */ false);
      return;
    }
    if (deliverFirstResponse(body_.move())) {
      end();
      clientCallback_->onStreamComplete();
    }
  }

  // Hands queued frames to the client while it has credits.
  void deliver() {
    // A callback can return credits from inside onStreamNext: this loop then
    // delivers the frames they release, in order.
    if (delivering_) {
      return;
    }
    delivering_ = true;
    while (!ended_ && !pending_.empty()) {
      if (pending_.front().type == http_stream::FrameType::PAYLOAD &&
          credits_ <= 0) {
        break;
      }
      auto frame = std::move(pending_.front());
      pending_.pop_front();
      dispatch(std::move(frame));
    }
    delivering_ = false;
    updateChunkTimeout(/* itemArrived = */ false);
    updateIngress();
  }

  // Reads the response only while no frame waits for credits: the rest waits
  // in HTTP/2 flow control, which holds the server back.
  void updateIngress() {
    if (!txn_) {
      return;
    }
    if (!ended_ && !pending_.empty()) {
      // Up to one stream window of the response still arrives while paused.
      txn_->pauseIngress();
    } else if (txn_->isIngressPaused()) {
      txn_->resumeIngress();
    }
  }

  void dispatch(http_stream::Frame&& frame) {
    switch (frame.type) {
      case http_stream::FrameType::PAYLOAD:
        if (auto payload = decodeOrFail([&] {
              return http_stream::decodePayload(std::move(frame.body));
            })) {
          // As on Rocket, every payload is ordered and uses a credit. One
          // without data is an ordered header: null data, credit returned.
          payload->isOrderedHeader = true;
          if (payload->payload->empty()) {
            payload->payload = nullptr;
          }
          --credits_;
          firstChunkReceived_ = true;
          updateChunkTimeout(/* itemArrived = */ true);
          std::ignore = clientCallback_->onStreamNext(std::move(*payload));
        }
        return;
      case http_stream::FrameType::COMPLETE:
        end();
        clientCallback_->onStreamComplete();
        return;
      case http_stream::FrameType::ERROR:
        if (auto payload = decodeOrFail([&] {
              return http_stream::decodePayload(std::move(frame.body));
            })) {
          end();
          clientCallback_->onStreamError(
              folly::make_exception_wrapper<
                  apache::thrift::detail::EncodedStreamError>(
                  std::move(*payload)));
        }
        return;
      case http_stream::FrameType::RPC_ERROR:
        end();
        clientCallback_->onStreamError(
            folly::make_exception_wrapper<
                apache::thrift::detail::EncodedStreamRpcError>(
                std::move(frame.body)));
        return;
      case http_stream::FrameType::HEADERS:
        // An unordered header uses no credit.
        if (auto headers = decodeOrFail(
                [&] { return http_stream::decodeHeaders(*frame.body); })) {
          std::ignore = clientCallback_->onStreamHeaders(
              HeadersPayload(std::move(*headers)));
        }
        return;
      case http_stream::FrameType::FIRST_RESPONSE:
      default:
        fail(corrupted("Unknown stream frame"), /* reset = */ true);
        return;
    }
  }

  // Fails the stream if `decode` throws.
  template <typename Decode>
  auto decodeOrFail(Decode decode) -> std::optional<decltype(decode())> {
    auto decoded = folly::makeTryWith(std::move(decode));
    if (decoded.hasException()) {
      fail(std::move(decoded.exception()), /* reset = */ true);
      return std::nullopt;
    }
    return std::move(*decoded);
  }

  // As on Rocket, the chunk timeout runs only while the client has credits,
  // and only an item restarts it.
  void updateChunkTimeout(bool itemArrived) {
    const auto timeout = chunkTimeout();
    if (!firstResponseDelivered_ || ended_ || credits_ <= 0 ||
        timeout.count() <= 0) {
      chunkTimer_->cancelTimeout();
    } else if (itemArrived || !chunkTimer_->isScheduled()) {
      chunkTimer_->scheduleTimeout(timeout);
    }
  }

  // As on Rocket, a chunk timeout also cancels the server stream.
  void onChunkTimeout() noexcept {
    DestructorGuard dg(this);
    // What a Rocket client reports.
    const bool firstChunk =
        !firstChunkReceived_ && firstChunkTimeout_ != chunkTimeout_;
    fail(
        folly::make_exception_wrapper<TTransportException>(
            TTransportException::TIMED_OUT,
            fmt::format(
                "stream {}chunk timeout after {} ms.",
                firstChunk ? "first " : "",
                chunkTimeout().count())),
        /* reset = */ true);
    maybeDestroy();
  }

  // The timeout for the next item.
  std::chrono::milliseconds chunkTimeout() const {
    return firstChunkReceived_ ? chunkTimeout_ : firstChunkTimeout_;
  }

  void fail(folly::exception_wrapper ew, bool reset) {
    if (ended_) {
      return;
    }
    end(reset);
    if (firstResponseDelivered_) {
      clientCallback_->onStreamError(std::move(ew));
    } else {
      clientCallback_->onFirstResponseError(std::move(ew));
    }
  }

  // Resetting the HTTP/2 stream also cancels the server stream.
  void end(bool reset = false) {
    ended_ = true;
    pending_.clear();
    chunkTimer_->cancelTimeout();
    if (!txn_) {
      return;
    }
    if (reset) {
      txn_->sendAbort();
    } else {
      txn_->setIdleTimeout(kResponseEndTimeout);
    }
  }

  void maybeDestroy() {
    if (ended_ && !txn_ && !destroyed_) {
      destroyed_ = true;
      destroy();
    }
  }

  ResponseRpcMetadata responseMetadata() const {
    ResponseRpcMetadata metadata;
    auto headers = detail::readResponseHeaders(*msg_);
    metadata.otherMetadata().ensure().insert(headers.begin(), headers.end());
    return metadata;
  }

  StreamClientCallback* clientCallback_;
  folly::EventBase* const evb_;
  int64_t credits_;
  const std::chrono::milliseconds chunkTimeout_;
  const std::chrono::milliseconds firstChunkTimeout_;
  // Scheduled while the client waits for an item it has credits for.
  const std::unique_ptr<folly::AsyncTimeout> chunkTimer_;
  proxygen::HTTPTransaction* txn_{nullptr};
  std::unique_ptr<proxygen::HTTPMessage> msg_;
  folly::IOBufQueue body_{folly::IOBufQueue::cacheChainLength()};
  // Received frames that wait for credits.
  std::deque<http_stream::Frame> pending_;
  bool framed_{false};
  bool firstResponseDelivered_{false};
  bool firstChunkReceived_{false};
  bool terminalReceived_{false};
  bool ended_{false};
  bool delivering_{false};
  bool destroyed_{false};
};

} // namespace

HTTPStreamCallback* HTTPStreamCallback::create(
    StreamClientCallback* clientCallback,
    folly::EventBase* evb,
    const RpcOptions& rpcOptions) {
  return new HTTPStreamCallbackImpl(clientCallback, evb, rpcOptions);
}

} // namespace apache::thrift

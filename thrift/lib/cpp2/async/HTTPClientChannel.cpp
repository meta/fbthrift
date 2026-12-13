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

#include <thrift/lib/cpp2/async/HTTPClientChannel.h>

#include <utility>

#include <fmt/core.h>
#include <folly/Conv.h>
#include <folly/base64.h>
#include <proxygen/lib/http/HTTPCommonHeaders.h>
#include <proxygen/lib/http/HTTPMethod.h>
#include <proxygen/lib/http/codec/HTTP1xCodec.h>
#include <proxygen/lib/http/codec/HTTP2Codec.h>
#include <proxygen/lib/http/session/HTTPTransaction.h>
#include <thrift/lib/cpp/protocol/TProtocolTypes.h>
#include <thrift/lib/cpp2/async/HTTPStreamCallback.h>
#include <thrift/lib/cpp2/async/ResponseChannel.h>
#include <wangle/ssl/SSLContextConfig.h>

#include <string_view>

namespace {
// Not in the common header list, so addressed by name.
constexpr std::string_view kXThriftProtocol{"X-Thrift-Protocol"};
// Proxygen counts a paused stream's unread bytes against the connection window
// too: far above the stream window, a stream the consumer stops reading leaves
// room for the other calls.
constexpr size_t kConnectionWindow = size_t{10} << 20;
} // namespace

using apache::thrift::transport::THeader;
using apache::thrift::transport::TTransportException;
using folly::EventBase;
using proxygen::WheelTimerInstance;
using std::unique_ptr;

namespace apache::thrift {

namespace detail {
THRIFT_PLUGGABLE_FUNC_REGISTER(
    void, setHTTPFrameworkMetadata, THeader*, const RpcOptions&) {}

folly::exception_wrapper toTransportException(
    const proxygen::HTTPException& error) {
  if (error.getProxygenError() == proxygen::ProxygenError::kErrorTimeout) {
    TTransportException ex(TTransportException::TIMED_OUT, "Timed Out");
    ex.setOptions(TTransportException::CHANNEL_IS_VALID);
    return folly::make_exception_wrapper<TTransportException>(std::move(ex));
  }
  return folly::make_exception_wrapper<transport::TTransportException>(
      error.what());
}

folly::exception_wrapper checkSingleResponse(
    const proxygen::HTTPMessage* message, bool hasBody) {
  if (!message || !hasBody) {
    return folly::make_exception_wrapper<transport::TTransportException>(
        message ? fmt::format(
                      "Empty HTTP response, {}, {}",
                      message->getStatusCode(),
                      message->getStatusMessage())
                : "Empty Header");
  }
  if (!message->is2xxResponse()) {
    return folly::make_exception_wrapper<transport::TTransportException>(
        fmt::format(
            "HTTP response error status, {}, {}",
            message->getStatusCode(),
            message->getStatusMessage()));
  }
  return {};
}

THeader::StringToStringMap readResponseHeaders(
    const proxygen::HTTPMessage& message) {
  THeader::StringToStringMap readHeaders;
  message.getHeaders().forEach(
      [&readHeaders](const std::string& key, const std::string& val) {
        readHeaders[key] = val;
      });
  return readHeaders;
}
} // namespace detail

HTTPClientChannel::Ptr HTTPClientChannel::newHTTP2Channel(
    folly::AsyncTransport::UniquePtr transport,
    std::chrono::milliseconds sessionDefaultTimeout) {
  return HTTPClientChannel::Ptr(new HTTPClientChannel(
      std::move(transport),
      std::make_unique<proxygen::HTTP2Codec>(
          proxygen::TransportDirection::UPSTREAM),
      sessionDefaultTimeout));
}

HTTPClientChannel::HTTPClientChannel(
    folly::AsyncTransport::UniquePtr transport,
    std::unique_ptr<proxygen::HTTPCodec> codec,
    std::chrono::milliseconds sessionDefaultTimeout)
    : evb_(transport->getEventBase()) {
  auto localAddress = transport->getLocalAddress();
  auto peerAddress = transport->getPeerAddress();
  const auto streamWindow = codec->getDefaultWindowSize();

  httpSession_ = new proxygen::HTTPUpstreamSession(
      WheelTimerInstance(sessionDefaultTimeout, evb_),
      std::move(transport),
      localAddress,
      peerAddress,
      std::move(codec),
      wangle::TransportInfo(),
      this);
  httpSession_->setFlowControl(streamWindow, streamWindow, kConnectionWindow);
  evbDestructionWatch_.rewatch();
}

HTTPClientChannel::~HTTPClientChannel() {
  closeNow();
}

void HTTPClientChannel::setMaxPendingRequests(uint32_t num) {
  if (httpSession_) {
    httpSession_->setMaxConcurrentOutgoingStreams(num);
  }
}

// apache::thrift::ClientChannel methods

bool HTTPClientChannel::good() {
  auto transport = httpSession_ ? httpSession_->getTransport() : nullptr;
  return transport && transport->good();
}

ClientChannel::SaturationStatus HTTPClientChannel::getSaturationStatus() {
  if (httpSession_) {
    return SaturationStatus(
        httpSession_->getNumOutgoingStreams(),
        httpSession_->getMaxConcurrentOutgoingStreams());
  } else {
    return SaturationStatus();
  }
}

void HTTPClientChannel::closeNow() {
  if (httpSession_) {
    httpSession_->dropConnection();
    httpSession_ = nullptr;
  }
}

void HTTPClientChannel::attachEventBase(EventBase* eventBase) {
  assert(eventBase->isInEventBaseThread());
  if (httpSession_) {
    httpSession_->attachThreadLocals(
        eventBase,
        nullptr,
        WheelTimerInstance(timeout_, eventBase),
        nullptr,
        [](proxygen::HTTPCodecFilter*) {},
        nullptr,
        nullptr);
  }
  evb_ = eventBase;
  evbDestructionWatch_.rewatch();
}

void HTTPClientChannel::detachEventBase() {
  assert(!evb_ || evb_->isInEventBaseThread());
  assert(isDetachable());
  if (httpSession_) {
    httpSession_->detachThreadLocals();
  }
  evb_ = nullptr;
  evbDestructionWatch_.rewatch();
}

bool HTTPClientChannel::isDetachable() {
  return !httpSession_ || httpSession_->isDetachable();
}

// end apache::thrift::ClientChannel methods

// folly::DelayedDestruction methods

void HTTPClientChannel::destroy() {
  if (deferDestroyToEventBase(evb_)) {
    return;
  }
  closeNow();
  folly::DelayedDestruction::destroy();
}

// end folly::DelayedDestruction methods

// apache::thrift::RequestChannel methods

void HTTPClientChannel::sendRequestNoResponse(
    const RpcOptions& rpcOptions,
    MethodMetadata&& methodMetadata,
    SerializedRequest&& serializedRequest,
    std::shared_ptr<THeader> header,
    RequestClientCallback::Ptr cb,
    std::unique_ptr<folly::IOBuf> /*unused - framework metadata unsupported*/) {
  auto buf = LegacySerializedRequest(
                 header->getProtocolId(),
                 methodMetadata.name_view(),
                 std::move(serializedRequest))
                 .buffer;

  sendRequest_(
      rpcOptions, true, std::move(buf), std::move(header), std::move(cb));
}

void HTTPClientChannel::sendRequestResponse(
    const RpcOptions& rpcOptions,
    MethodMetadata&& methodMetadata,
    SerializedRequest&& serializedRequest,
    std::shared_ptr<THeader> header,
    RequestClientCallback::Ptr cb,
    std::unique_ptr<folly::IOBuf> /*unused - framework metadata unsupported*/) {
  auto buf = LegacySerializedRequest(
                 header->getProtocolId(),
                 methodMetadata.name_view(),
                 std::move(serializedRequest))
                 .buffer;

  sendRequest_(
      rpcOptions, false, std::move(buf), std::move(header), std::move(cb));
}

namespace {
class HTTPTransactionCallback
    : public MessageChannel::SendCallback,
      public proxygen::HTTPTransactionHandler,
      public proxygen::HTTPTransaction::TransportCallback {
 public:
  HTTPTransactionCallback(bool oneway, RequestClientCallback::Ptr cb)
      : oneway_(oneway), cb_(std::move(cb)), txn_(nullptr) {}

  ~HTTPTransactionCallback() override {
    if (txn_) {
      txn_->setHandler(nullptr);
      txn_->setTransportCallback(nullptr);
    }
  }

  // MessageChannel::SendCallback methods

  void sendQueued() override {}

  void messageSent() override {
    if (cb_ && oneway_) {
      cb_.release()->onResponse({});
    }
  }

  void messageSendError(folly::exception_wrapper&& ex) override {
    requestError(std::move(ex));
  }

  // end MessageChannel::SendCallback methods

  // proxygen::HTTPTransactionHandler methods

  void setTransaction(proxygen::HTTPTransaction* txn) noexcept override {
    txn_ = txn;
    // If Transaction is created through HTTPSession::newTransaction,
    // handler is already set, thus no need for txn_->setHandler(this);
    txn_->setTransportCallback(this);
  }

  void detachTransaction() noexcept override {
    VLOG(5) << "HTTPTransaction on memory " << this << " is detached.";
    delete this;
  }

  void onHeadersComplete(
      std::unique_ptr<proxygen::HTTPMessage> msg) noexcept override {
    msg_ = std::move(msg);
  }

  void onBody(std::unique_ptr<folly::IOBuf> body) noexcept override {
    if (!body_) {
      body_ = std::make_unique<folly::IOBufQueue>();
    }
    body_->append(std::move(body));
  }

  void onChunkHeader(size_t /* length */) noexcept override {
    // HTTP/1.1 function, do not need attention here
  }

  void onChunkComplete() noexcept override {
    // HTTP/1.1 function, do not need attention here
  }

  void onTrailers(
      std::unique_ptr<proxygen::HTTPHeaders> trailers) noexcept override {
    trailers_ = std::move(trailers);
  }

  void onEOM() noexcept override {
    if (!oneway_ && cb_) {
      if (auto error =
              detail::checkSingleResponse(msg_.get(), body_ != nullptr)) {
        requestError(std::move(error));
        return;
      }

      auto header = std::make_unique<transport::THeader>();
      header->setClientType(THRIFT_HTTP_CLIENT_TYPE);
      header->setReadHeaders(detail::readResponseHeaders(*msg_));
      auto body = body_->move();
      body_.reset();
      cb_.release()->onResponse(
          ClientReceiveState(-1, std::move(body), std::move(header), nullptr));
    }
  }

  void onError(const proxygen::HTTPException& error) noexcept override {
    if (!oneway_) {
      requestError(detail::toTransportException(error));
    }
  }

  void onEgressPaused() noexcept override {
    // we could notify servicerouter to throttle on this channel
    // it is okay not to throttle too,
    // it won't immediately causing any problem
  }

  void onEgressResumed() noexcept override {
    // we could notify servicerouter to stop throttle on this channel
    // it is okay not to throttle too,
    // it won't immediately causing any problem
  }

  // end proxygen::HTTPTransactionHandler methods

  // proxygen::HTTPTransaction::TransportCallback methods

  // most of the methods in TransportCallback is not interesting to us,
  // thus, we don't have to handle them, except the one that notifies the
  // fact the request is sent.

  void firstHeaderByteFlushed() noexcept override {}
  void firstByteFlushed() noexcept override {}

  void lastByteFlushed() noexcept override {
    if (cb_ && oneway_) {
      cb_.release()->onResponse({});
    }
  }

  void lastByteAcked(std::chrono::milliseconds /*latency*/) noexcept override {}
  void headerBytesGenerated(
      proxygen::HTTPHeaderSize& /*size*/) noexcept override {}
  void headerBytesReceived(
      const proxygen::HTTPHeaderSize& /*size*/) noexcept override {}
  void bodyBytesGenerated(size_t /*nbytes*/) noexcept override {}
  void bodyBytesReceived(size_t /*size*/) noexcept override {}

  // end proxygen::HTTPTransaction::TransportCallback methods

  void requestError(folly::exception_wrapper ex) {
    if (cb_) {
      cb_.release()->onResponseError(std::move(ex));
    }
  }

 private:
  bool oneway_;

  RequestClientCallback::Ptr cb_;

  proxygen::HTTPTransaction* txn_;
  std::unique_ptr<proxygen::HTTPMessage> msg_;
  std::unique_ptr<folly::IOBufQueue> body_;
  std::unique_ptr<proxygen::HTTPHeaders> trailers_;
};
} // namespace

void HTTPClientChannel::sendRequest_(
    const RpcOptions& rpcOptions,
    bool oneway,
    unique_ptr<IOBuf> buf,
    std::shared_ptr<THeader> header,
    RequestClientCallback::Ptr cb) {
  DestructorGuard dg(this);

  // Do not try to keep the raw pointer of this out of this function,
  // it is a self-destruct-object, it can dangle at some time later,
  // instead, only react to its callback
  auto httpCallback = new HTTPTransactionCallback(oneway, std::move(cb));

  auto txn = newTransaction(rpcOptions, httpCallback);
  if (txn.hasError()) {
    httpCallback->messageSendError(
        folly::make_exception_wrapper<TTransportException>(
            std::move(txn.error())));
    delete httpCallback;
    return;
  }
  sendHTTPRequest(
      **txn, buildRequestMessage(rpcOptions, *header), std::move(buf));
}

void HTTPClientChannel::sendRequestStream(
    const RpcOptions& rpcOptions,
    MethodMetadata&& methodMetadata,
    SerializedRequest&& serializedRequest,
    std::shared_ptr<THeader> header,
    StreamClientCallback* clientCallback,
    std::unique_ptr<folly::IOBuf> /*unused - framework metadata unsupported*/) {
  DestructorGuard dg(this);
  auto buf = LegacySerializedRequest(
                 header->getProtocolId(),
                 methodMetadata.name_view(),
                 std::move(serializedRequest))
                 .buffer;

  auto* streamCallback =
      HTTPStreamCallback::create(clientCallback, evb_, rpcOptions);
  auto txn = newTransaction(rpcOptions, streamCallback);
  if (txn.hasError()) {
    streamCallback->failToStart(
        folly::make_exception_wrapper<TTransportException>(
            std::move(txn.error())));
    return;
  }
  auto message = buildRequestMessage(rpcOptions, *header);
  message.getHeaders().set(
      proxygen::HTTP_HEADER_RPCKIND,
      folly::to<std::string>(
          static_cast<int32_t>(RpcKind::SINGLE_REQUEST_STREAMING_RESPONSE)));
  sendHTTPRequest(**txn, message, std::move(buf));
}

folly::Expected<proxygen::HTTPTransaction*, TTransportException>
HTTPClientChannel::newTransaction(
    const RpcOptions& rpcOptions, proxygen::HTTPTransactionHandler* handler) {
  if (!httpSession_) {
    return folly::makeUnexpected(TTransportException(
        TTransportException::NOT_OPEN, "HTTPSession is not open"));
  }

  if (!httpSession_->supportsMoreTransactions()) {
    TTransportException ex(
        TTransportException::NOT_OPEN, "HTTPSession is saturated");
    // Might be able to create another transaction soon
    ex.setOptions(TTransportException::CHANNEL_IS_VALID);
    return folly::makeUnexpected(std::move(ex));
  }

  auto res = httpSession_->newTransactionWithError(handler);
  if (res.hasError()) {
    TTransportException ex(TTransportException::NOT_OPEN, res.error());
    // Might be able to create another transaction soon
    ex.setOptions(TTransportException::CHANNEL_IS_VALID);
    return folly::makeUnexpected(std::move(ex));
  }
  auto* txn = res.value();

  std::chrono::milliseconds timeout(timeout_);
  if (rpcOptions.getTimeout() > std::chrono::milliseconds(0)) {
    timeout = rpcOptions.getTimeout();
  }
  if (timeout.count()) {
    txn->setIdleTimeout(timeout);
  }
  if (transactionObserverCreator_) {
    if (auto observer = transactionObserverCreator_->create(*txn, rpcOptions)) {
      txn->addObserver(std::move(observer));
    }
  }
  return txn;
}

void HTTPClientChannel::sendHTTPRequest(
    proxygen::HTTPTransaction& txn,
    const proxygen::HTTPMessage& message,
    std::unique_ptr<folly::IOBuf> body) {
  txn.sendHeaders(message);
  txn.sendBody(std::move(body));
  txn.sendEOM();
}

proxygen::HTTPMessage HTTPClientChannel::buildRequestMessage(
    const RpcOptions& rpcOptions, THeader& header) {
  setRequestHeaderOptions(&header);
  addRpcOptionHeaders(&header, rpcOptions);
  detail::setHTTPFrameworkMetadata(&header, rpcOptions);

  return buildHTTPMessage(&header);
}

// end apache::thrift::RequestChannel methods

// HTTPSession::InfoCallback methods

void HTTPClientChannel::onDestroy(const proxygen::HTTPSessionBase&) {
  if (closeCallback_) {
    closeCallback_->channelClosed();
  }
  httpSession_ = nullptr;
  closeCallback_ = nullptr;
}

// end HTTPSession::InfoCallback methods

void HTTPClientChannel::setRequestHeaderOptions(THeader* header) {
  header->setClientType(THRIFT_HTTP_CLIENT_TYPE);
  header->forceClientType(true);
}

namespace {
std::pair<std::string, std::string> encodeHeader(
    const std::string& header, const std::string& value) {
  static constexpr std::string_view kHeaderPrefix{"encode_"};
  std::string encodedHeader;
  {
    folly::resizeWithoutInitialization(
        encodedHeader,
        kHeaderPrefix.size() + folly::base64URLEncodedSize(header.size()));
    auto out = std::copy(
        kHeaderPrefix.begin(), kHeaderPrefix.end(), encodedHeader.begin());
    folly::base64URLEncodeRuntime(
        header.data(), header.data() + header.size(), std::to_address(out));
  }
  std::string encodedValue;
  {
    const std::string_view encodedName{
        encodedHeader.begin() + kHeaderPrefix.size(),
        encodedHeader.end(),
    };
    folly::resizeWithoutInitialization(
        encodedValue,
        encodedName.size() + 1 + folly::base64URLEncodedSize(value.size()));
    auto out =
        std::copy(encodedName.begin(), encodedName.end(), encodedValue.begin());
    *out++ = '_';
    folly::base64URLEncodeRuntime(
        value.data(), value.data() + value.size(), std::to_address(out));
  }
  return {std::move(encodedHeader), std::move(encodedValue)};
}
} // namespace

void HTTPClientChannel::setHeaders(
    proxygen::HTTPHeaders& dstHeaders,
    transport::THeader::StringToStringMap&& srcHeaders) {
  for (auto&& [header, value] : srcHeaders) {
    if (header.find(':') != std::string::npos) {
      auto&& [encodedHeader, encodedValue] = encodeHeader(header, value);
      dstHeaders.add(std::move(encodedHeader), std::move(encodedValue));
    } else {
      dstHeaders.add(header, std::move(value));
    }
  }
}

proxygen::HTTPMessage HTTPClientChannel::buildHTTPMessage(THeader* header) {
  preprocessHeader(header);

  proxygen::HTTPMessage msg;
  msg.setMethod(proxygen::HTTPMethod::POST);
  msg.setURL(httpUrl_);
  msg.setHTTPVersion(1, 1);
  msg.setIsChunked(false);

  auto& headers = msg.getHeaders();
  setHeaders(headers, header->extractAllWriteHeaders());

  headers.set(proxygen::HTTPHeaderCode::HTTP_HEADER_HOST, httpHost_);
  headers.set(
      proxygen::HTTPHeaderCode::HTTP_HEADER_USER_AGENT, "C++/THttpClient");
  headers.set(
      proxygen::HTTPHeaderCode::HTTP_HEADER_CONTENT_TYPE,
      "application/x-thrift");

  switch (protocolId_) {
    case protocol::T_BINARY_PROTOCOL:
      headers.set(kXThriftProtocol, "binary");
      break;
    case protocol::T_COMPACT_PROTOCOL:
      headers.set(kXThriftProtocol, "compact");
      break;
    case protocol::T_JSON_PROTOCOL:
      headers.set(kXThriftProtocol, "json");
      break;
    case protocol::T_SIMPLE_JSON_PROTOCOL:
      headers.set(kXThriftProtocol, "simplejson");
      break;
    default:
      // Do nothing
      break;
  }

  return msg;
}

void HTTPClientChannel::enablePingProbes(
    std::chrono::seconds interval,
    std::chrono::seconds timeout,
    bool extendIntervalOnIngress,
    bool immediate) {
  if (httpSession_) {
    httpSession_->enablePingProbes(
        interval, timeout, extendIntervalOnIngress, immediate);
  }
}

void HTTPClientChannel::setFlowControl(
    size_t initialReceiveWindow,
    size_t receiveStreamWindowSize,
    size_t receiveSessionWindowSize) {
  if (httpSession_) {
    httpSession_->setFlowControl(
        initialReceiveWindow,
        receiveStreamWindowSize,
        receiveSessionWindowSize);
  }
}

void HTTPClientChannel::setSessionWriteBufferLimit(uint32_t limit) {
  if (httpSession_) {
    httpSession_->setWriteBufferLimit(limit);
  }
}

// HTTPTransactionCallback methods

} // namespace apache::thrift

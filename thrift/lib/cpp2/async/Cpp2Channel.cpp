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

#include <thrift/lib/cpp2/async/Cpp2Channel.h>

#include <glog/logging.h>

#include <folly/io/Cursor.h>
#include <folly/io/IOBufQueue.h>
#include <thrift/lib/cpp/transport/TTransportException.h>

using namespace apache::thrift::transport;
using folly::EventBase;

namespace apache::thrift {

namespace {

// Reports one write's outcome to the callback passed with that write.
void completeSend(
    MessageChannel::SendCallback* cb, folly::Try<folly::Unit>&& t) noexcept {
  if (!t.hasException()) {
    if (cb) {
      cb->messageSent();
    }
    return;
  }
  VLOG(5) << "Got a write error: " << folly::exceptionStr(t.exception());
  if (!cb) {
    return;
  }
  auto& ew = t.exception();
  if (ew.is_compatible_with<TTransportException>()) {
    cb->messageSendError(std::move(ew));
  } else if (auto* ex = ew.get_exception<std::exception>()) {
    cb->messageSendError(
        folly::make_exception_wrapper<TTransportException>(ex->what()));
  } else {
    cb->messageSendError(
        folly::make_exception_wrapper<TTransportException>(
            "Unknown write error"));
  }
}

} // namespace

Cpp2Channel::Cpp2Channel(
    const std::shared_ptr<folly::AsyncTransport>& transport,
    std::unique_ptr<FramingHandler> framingHandler)
    : transport_(transport),
      evb_(transport->getEventBase()),
      recvCallback_(nullptr),
      eofInvoked_(false),
      outputBufferingHandler_(
          std::make_shared<wangle::OutputBufferingHandler>()),
      framingHandler_(std::move(framingHandler)) {
  pipeline_ = Pipeline::create(
      TAsyncTransportHandler(transport),
      outputBufferingHandler_,
      framingHandler_,
      this);
  // Let the pipeline know that this handler owns the pipeline itself.
  // The pipeline will then avoid destruction order issues.
  // CHECK that this operation is successful.
  CHECK(pipeline_->setOwner(this));
  pipeline_->transportActive();
  // TODO getHandler() with no index should return first valid handler?
  transportHandler_ = pipeline_->getHandler<TAsyncTransportHandler>(0);
}

folly::Future<folly::Unit> Cpp2Channel::close(Context* ctx) {
  DestructorGuard dg(this);
  if (transport_) {
    // If transport is taken over, no need to call processReadEOF. This can
    // happen when processing HTTP GET request, where the ownership of the
    // socket is transferred to GetHandler.
    processReadEOF();
  }
  return CHECK_NOTNULL(ctx)->fireClose();
}

void Cpp2Channel::closeNow() {
  // closeNow can invoke callbacks
  DestructorGuard dg(this);

  // close() runs callbacks inline, and they may close the channel again. Only
  // this outermost call owns the pipeline: a nested call must not clear
  // transportHandler_, because the transport stays open until close() reaches
  // the transport handler.
  auto pipeline = std::move(pipeline_);
  if (!pipeline) {
    return;
  }
  pipeline->close();
  // Freed with the pipeline.
  transportHandler_ = nullptr;
}

void Cpp2Channel::destroy() {
  closeNow();
  MessageChannel::destroy();
}

void Cpp2Channel::attachEventBase(EventBase* eventBase) {
  evb_ = eventBase;
  if (transportHandler_) {
    transportHandler_->attachEventBase(eventBase);
  } else if (eventBase && transport_ && !transport_->getEventBase()) {
    // Closed: move the transport as TAsyncTransportHandler::attachEventBase
    // would, since destroying the channel closes it on this EventBase.
    transport_->attachEventBase(eventBase);
  }
}

void Cpp2Channel::detachEventBase() {
  CHECK_NOTNULL(getEventBase())->dcheckIsInEventBaseThread();
  evb_ = nullptr;
  outputBufferingHandler_->cleanUp();
  if (transportHandler_) {
    transportHandler_->detachEventBase();
  } else if (transport_ && transport_->getEventBase()) {
    // Closed: a transport left on this EventBase would be closed against it.
    transport_->detachEventBase();
  }
}

EventBase* Cpp2Channel::getEventBase() {
  return evb_;
}

void Cpp2Channel::read(
    Context*,
    std::pair<std::unique_ptr<folly::IOBuf>, std::unique_ptr<THeader>>
        bufAndHeader) {
  DestructorGuard dg(this);

  if (!recvCallback_) {
    VLOG(5) << "Received a message, but no recvCallback_ installed!";
    return;
  }

  recvCallback_->messageReceived(
      std::move(bufAndHeader.first), std::move(bufAndHeader.second));
}

void Cpp2Channel::readEOF(Context*) {
  processReadEOF();
}

void Cpp2Channel::readException(Context*, folly::exception_wrapper e) {
  DestructorGuard dg(this);
  VLOG(5) << "Got a read error: " << folly::exceptionStr(e);
  if (recvCallback_) {
    recvCallback_->messageReceiveErrorWrapped(std::move(e));
  }
  processReadEOF();
}

void Cpp2Channel::processReadEOF() noexcept {
  transport_->setReadCB(nullptr);

  VLOG(5) << "Got an EOF on channel";
  if (recvCallback_ && !eofInvoked_) {
    eofInvoked_ = true;
    recvCallback_->messageChannelEOF();
  }
}

// Low level interface
void Cpp2Channel::sendMessage(
    SendCallback* callback,
    std::unique_ptr<folly::IOBuf>&& buf,
    apache::thrift::transport::THeader* header) {
  // Callback may be null.
  assert(buf);

  DestructorGuard dg(this);

  if (!transport_->good()) {
    VLOG(5) << "Channel is !good() in sendMessage";
    // Callback must be last thing in sendMessage, or use guard
    if (callback) {
      callback->messageSendError(
          folly::make_exception_wrapper<TTransportException>(
              "Channel is !good()"));
    }
    return;
  }

  if (callback) {
    callback->sendQueued();
  }

  if (getDestroyPending() || !pipeline_) {
    if (callback) {
      callback->messageSendError(
          folly::make_exception_wrapper<TTransportException>(
              "Channel is closed"));
    }
    return;
  }

  auto future = pipeline_->write(std::make_pair(std::move(buf), header));
  std::move(future).thenTry([dg, callback](folly::Try<folly::Unit>&& t) {
    completeSend(callback, std::move(t));
  });
}

void Cpp2Channel::setReceiveCallback(RecvCallback* callback) {
  if (recvCallback_ == callback) {
    return;
  }

  // Still want to set recvCallback_ for outstanding EOFs
  recvCallback_ = callback;

  if (!transport_->good()) {
    transport_->setReadCB(nullptr);
    return;
  }

  auto& transportHandler = *CHECK_NOTNULL(transportHandler_);
  if (callback) {
    transportHandler.attachReadCallback();
  } else {
    transportHandler.detachReadCallback();
  }

  // Transport might have gotten into a bad state (e.g., closed) while attaching
  // the read callback, which itself may have tried immediately reading from the
  // transport.
  // Note also that the call to attachReadCallback() may have indirectly stolen
  // transport_, which we must guard against.
  if (transport_ && !transport_->good()) {
    throw TTransportException("Channel is !good()");
  }
}

} // namespace apache::thrift

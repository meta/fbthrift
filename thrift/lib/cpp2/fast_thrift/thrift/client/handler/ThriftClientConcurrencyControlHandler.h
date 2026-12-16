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

#include <algorithm>
#include <concepts>
#include <cstdint>
#include <utility>

#include <folly/ExceptionWrapper.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/common/ThriftClientConcurrencyControlState.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/client/common/ThriftRequestContext.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ConcurrencyControlState.h>

namespace apache::thrift::fast_thrift::thrift::client::handler {

// Sends every request while the transport accepts writes. Once a write returns
// Backpressure, later requests wait in this connection's FIFO until the
// transport signals write-ready; when the EventBase's queued requests reach
// `maximumQueued`, a new request is rejected with LOADSHEDDING instead. There
// is no limit on requests in flight.
//
// The holder outlives all connection pipelines and admitted request contexts.
class ThriftClientConcurrencyControlHandler final {
 public:
  ThriftClientConcurrencyControlHandler(
      uint64_t maximumQueued,
      ThriftClientConcurrencyControlStateHolder& holder) noexcept
      : maximumQueued_(maximumQueued), holder_(holder) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept
    requires std::same_as<
        typename Context::ExecutionDomainType,
        channel_pipeline::EvbExecutionDomain>
  {
    state_ = &holder_.stateFor(*ctx.executionDomain().getExecutor());
    connection_ = state_->connections.emplace(state_->connections.end());
  }

  template <typename Context>
  void handlerRemoved(Context& ctx) noexcept {
    onPipelineInactive(ctx);
    state_->connections.erase(connection_);
    connection_ = {};
    state_ = nullptr;
  }

  template <typename Context>
  void onPipelineActive(Context&) noexcept {
    connection_->failed = false;
  }

  template <typename Context>
  void onPipelineInactive(Context& ctx) noexcept {
    connection_->failed = true;
    ctx.cancelAwaitWriteReady();
    if (!connection_->pending.empty()) {
      clearPending(
          ctx,
          folly::make_exception_wrapper<
              apache::thrift::transport::TTransportException>(
              apache::thrift::transport::TTransportException::NOT_OPEN,
              "Thrift client connection closed"));
    }
  }

  template <typename Context>
  channel_pipeline::Result onWrite(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    auto& request = msg.template get<ThriftRequestMessage>();
    if (connection_->failed) {
      reject(
          ctx,
          std::move(msg),
          folly::make_exception_wrapper<
              apache::thrift::transport::TTransportException>(
              apache::thrift::transport::TTransportException::NOT_OPEN,
              "Thrift client connection is not accepting requests"));
      return channel_pipeline::Result::Success;
    }
    if (!request.requestContext) {
      return ctx.fireWrite(std::move(msg));
    }
    if (connection_->pending.empty() && !ctx.isAwaitingWriteReady()) {
      ++state_->admission.admitted;
      const auto result = dispatch(ctx, std::move(msg));
      return result == channel_pipeline::Result::Error
          ? result
          : channel_pipeline::Result::Success;
    }
    if (state_->queued() >= maximumQueued_) {
      reject(
          ctx,
          std::move(msg),
          folly::make_exception_wrapper<TApplicationException>(
              TApplicationException::LOADSHEDDING,
              "Thrift client request queue is full"));
      return channel_pipeline::Result::Success;
    }
    ++state_->admission.admitted;
    connection_->pending.push_back(std::move(msg));
    return channel_pipeline::Result::Success;
  }

  template <typename Context>
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }

  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.cancelAwaitWriteReady();
    if (!connection_->failed) {
      drain(ctx);
    }
  }

  template <typename Context>
  void onReadReady(Context&) noexcept {}

  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& error) noexcept {
    connection_->failed = true;
    clearPending(ctx, error);
    ctx.fireException(std::move(error));
  }

 private:
  template <typename Context>
  static void reject(
      Context& ctx,
      channel_pipeline::TypeErasedBox&& msg,
      folly::exception_wrapper error) noexcept {
    auto request = msg.template take<ThriftRequestMessage>();
    ThriftResponseMessage response{
        .payload = ThriftClientResponseError{.ew = std::move(error)},
        .requestContext = std::move(request.requestContext),
    };
    (void)ctx.fireRead(channel_pipeline::erase_and_box(std::move(response)));
  }

  template <typename Context>
  channel_pipeline::Result dispatch(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    auto& request = msg.template get<ThriftRequestMessage>();
    auto* const context =
        static_cast<ThriftRequestContext*>(request.requestContext.get());
    context->admissionState = &state_->admission;
    ++state_->admission.dispatched;
    const auto result = ctx.fireWrite(std::move(msg));
    if (ctx.pipeline()->isClosed() || connection_->failed) {
      return channel_pipeline::Result::Error;
    }
    if (result == channel_pipeline::Result::Backpressure) {
      ctx.awaitWriteReady();
    } else if (result == channel_pipeline::Result::Error) {
      connection_->failed = true;
      if (!connection_->pending.empty()) {
        clearPending(
            ctx,
            folly::make_exception_wrapper<
                apache::thrift::transport::TTransportException>(
                apache::thrift::transport::TTransportException::NOT_OPEN,
                "Thrift client write failed"));
      }
    }
    return result;
  }

  template <typename Context>
  void drain(Context& ctx) noexcept {
    while (!connection_->pending.empty()) {
      auto msg = std::move(connection_->pending.front());
      connection_->pending.pop_front();
      if (dispatch(ctx, std::move(msg)) != channel_pipeline::Result::Success) {
        return;
      }
    }
  }

  template <typename Context>
  void clearPending(
      Context& ctx, const folly::exception_wrapper& error) noexcept {
    while (!connection_->pending.empty()) {
      auto msg = std::move(connection_->pending.front());
      connection_->pending.pop_front();
      ++state_->admission.released;
      reject(ctx, std::move(msg), error);
    }
  }

  uint64_t maximumQueued_;
  ThriftClientConcurrencyControlStateHolder& holder_;
  ThriftClientConcurrencyControlEventBaseState* state_{nullptr};
  ThriftClientConcurrencyControlEventBaseState::Connections::iterator
      connection_;
};

} // namespace apache::thrift::fast_thrift::thrift::client::handler

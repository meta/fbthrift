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

#include <stdexcept>
#include <utility>

#include <folly/ExceptionWrapper.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/RpcMessage.h>
#include <thrift/lib/cpp2/protocol/BinaryProtocol.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>

namespace apache::thrift::fast_thrift::thrift::application {

template <typename Message, typename Codec>
class ServerRequestDeserializer {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& error) noexcept {
    ctx.fireException(std::move(error));
  }

  template <typename Context>
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& box) noexcept {
    auto& payload = box.template get<Message>().payload;
    if (!payload.template is<SerializedRpcMessage>()) {
      return ctx.fireRead(std::move(box));
    }
    auto& serialized = payload.template get<SerializedRpcMessage>();
    try {
      if (!serialized.rpc.context) {
        throw std::invalid_argument("Missing RPC request context");
      }
      if (!serialized.data) {
        throw std::invalid_argument("Missing serialized RPC body");
      }
      typename Message::Payload decoded;
      switch (serialized.rpc.protocol) {
        case apache::thrift::ProtocolId::BINARY:
          decoded =
              Codec::template decode<apache::thrift::BinaryProtocolReader>(
                  serialized);
          break;
        case apache::thrift::ProtocolId::COMPACT:
          decoded =
              Codec::template decode<apache::thrift::CompactProtocolReader>(
                  serialized);
          break;
        default:
          throw std::invalid_argument("Unsupported RPC body protocol");
      }
      payload = std::move(decoded);
    } catch (...) {
      auto rpc = std::move(serialized.rpc);
      payload = UndeclaredException{
          std::move(rpc), folly::exception_wrapper(std::current_exception())};
      const auto result = ctx.fireWrite(std::move(box));
      // A write can accept the error while asking future writes to pause.
      // It does not leave a request waiting on the inbound path.
      return result == channel_pipeline::Result::Error
          ? channel_pipeline::Result::Error
          : channel_pipeline::Result::Success;
    }
    return ctx.fireRead(std::move(box));
  }
};

} // namespace apache::thrift::fast_thrift::thrift::application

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
class ServerResponseSerializer {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context&) noexcept {}

  template <typename Context>
  channel_pipeline::Result onWrite(
      Context& ctx, channel_pipeline::TypeErasedBox&& box) noexcept {
    auto& payload = box.template get<Message>().payload;
    Codec::visitResponse(payload, [&](auto& response) {
      try {
        SerializedRpcMessage serialized;
        switch (response.rpc.protocol) {
          case apache::thrift::ProtocolId::BINARY:
            serialized.data =
                Codec::template encode<apache::thrift::BinaryProtocolWriter>(
                    response.getPayload(), serialized.declaredException);
            break;
          case apache::thrift::ProtocolId::COMPACT:
            serialized.data =
                Codec::template encode<apache::thrift::CompactProtocolWriter>(
                    response.getPayload(), serialized.declaredException);
            break;
          default:
            throw std::invalid_argument("Unsupported RPC body protocol");
        }
        serialized.rpc = std::move(response.rpc);
        payload = std::move(serialized);
      } catch (...) {
        auto rpc = std::move(response.rpc);
        payload = UndeclaredException{
            std::move(rpc), folly::exception_wrapper(std::current_exception())};
      }
    });
    return ctx.fireWrite(std::move(box));
  }
};

} // namespace apache::thrift::fast_thrift::thrift::application

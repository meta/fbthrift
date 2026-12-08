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

#include <optional>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/test/if/gen-cpp2/SerdeService.tcc>

namespace apache::thrift::fast_thrift::thrift::test::serde {
namespace app = application;
using channel_pipeline::Result;
using channel_pipeline::TypeErasedBox;

struct CaptureHead {
  channel_pipeline::SimpleBufferAllocator allocator;
  std::optional<TypeErasedBox> message;
  Result result{Result::Success};
  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&& box) noexcept {
    message.emplace(std::move(box));
    return result;
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

struct CaptureTail {
  std::optional<TypeErasedBox> message;
  Result result{Result::Success};
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&& box) noexcept {
    message.emplace(std::move(box));
    return result;
  }
  void onWriteReady() noexcept {}
  void onException(folly::exception_wrapper&&) noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

HANDLER_TAG(service_decode);

inline auto decoderPipelineBuilder(
    folly::EventBase& evb, CaptureHead& head, CaptureTail& tail) {
  return channel_pipeline::StaticPipelineBuilder<CaptureHead, CaptureTail>(
             channel_pipeline::EvbExecutionDomain{evb})
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&head.allocator)
      .addNextInbound<app::ServerDeserializationHandler<SerdeService>>(
          service_decode_tag);
}

inline auto decoderPipeline(
    folly::EventBase& evb, CaptureHead& head, CaptureTail& tail) {
  return decoderPipelineBuilder(evb, head, tail).build();
}

HANDLER_TAG(service_encode);

inline auto serdePipelineBuilder(
    folly::EventBase& evb, CaptureHead& head, CaptureTail& tail) {
  return decoderPipelineBuilder(evb, head, tail)
      .addNextOutbound<app::ServerSerializationHandler<SerdeService>>(
          service_encode_tag);
}

template <typename Presult>
void decodeResult(const app::SerializedRpcMessage& message, Presult& result) {
  folly::io::Cursor cursor(message.data.get());
  if (message.rpc.protocol == ProtocolId::BINARY) {
    BinaryProtocolReader reader;
    reader.setInput(cursor);
    result.read(&reader);
  } else {
    CompactProtocolReader reader;
    reader.setInput(cursor);
    result.read(&reader);
  }
}

template <typename Response>
TypeErasedBox responseBox(app::RpcState rpc, Response response) {
  return TypeErasedBox{SerdeServiceServerAppMessage{
      app::makeRpcMessage(std::move(rpc), std::move(response))}};
}

inline app::RpcState rpcState(
    std::string method, ProtocolId protocol = ProtocolId::COMPACT) {
  auto context = ThriftRequestContextPtr(new ThriftRequestContext);
  context->setMethodName(std::move(method));
  context->setResponseHeader("app-header", "kept");
  return {.streamId = 17, .protocol = protocol, .context = std::move(context)};
}

template <typename Writer, typename Args>
std::unique_ptr<folly::IOBuf> encodeArgs(Args& args) {
  folly::IOBufQueue queue(folly::IOBufQueue::cacheChainLength());
  Writer writer;
  writer.setOutput(&queue);
  args.write(&writer);
  return queue.move();
}

template <typename Args>
TypeErasedBox request(std::string method, ProtocolId protocol, Args& args) {
  auto data = protocol == ProtocolId::BINARY
      ? encodeArgs<BinaryProtocolWriter>(args)
      : encodeArgs<CompactProtocolWriter>(args);
  return TypeErasedBox{SerdeServiceServerAppMessage{app::SerializedRpcMessage{
      .rpc = rpcState(std::move(method), protocol),
      .data = std::move(data),
      .declaredException = nullptr}}};
}

inline TypeErasedBox addRequest(
    std::string method, ProtocolId protocol, int64_t a = 3, int64_t b = 4) {
  SerdeService_add_pargs args;
  args.get<0>().value = &a;
  args.get<1>().value = &b;
  return request(std::move(method), protocol, args);
}
} // namespace apache::thrift::fast_thrift::thrift::test::serde

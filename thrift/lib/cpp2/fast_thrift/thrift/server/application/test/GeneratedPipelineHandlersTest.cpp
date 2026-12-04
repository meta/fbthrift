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

#include <thrift/lib/cpp2/fast_thrift/thrift/test/if/gen-cpp2/SerdeServiceServerPipelineHandlers.h>

#include <optional>
#include <gtest/gtest.h>

namespace apache::thrift::fast_thrift::thrift::test::serde {
namespace {
namespace app = application;

struct CaptureContext {
  std::optional<channel_pipeline::TypeErasedBox> message;

  channel_pipeline::Result fireRead(channel_pipeline::TypeErasedBox&& box) {
    message.emplace(std::move(box));
    return channel_pipeline::Result::Success;
  }

  channel_pipeline::Result fireWrite(channel_pipeline::TypeErasedBox&& box) {
    message.emplace(std::move(box));
    return channel_pipeline::Result::Success;
  }
};

TEST(GeneratedServerPipelineHandlersTest, DecodesWithoutServiceHeader) {
  int64_t a = 3;
  int64_t b = 4;
  using Pargs = ThriftPresult<
      false,
      FieldData<1, type_class::integral, int64_t*>,
      FieldData<2, type_class::integral, int64_t*>>;
  Pargs pargs;
  pargs.get<0>().value = &a;
  pargs.get<1>().value = &b;
  folly::IOBufQueue queue(folly::IOBufQueue::cacheChainLength());
  CompactProtocolWriter writer;
  writer.setOutput(&queue);
  pargs.write(&writer);
  auto data = queue.move();

  app::RpcState state;
  state.protocol = ProtocolId::COMPACT;
  state.context = ThriftRequestContextPtr(new ThriftRequestContext);
  state.context->setMethodName("add");
  CaptureContext capture;
  app::ServerDeserializationHandler<SerdeService> handler;
  EXPECT_EQ(
      handler.onRead(
          capture,
          channel_pipeline::TypeErasedBox{
              SerdeServiceServerAppMessage{app::SerializedRpcMessage{
                  .rpc = std::move(state),
                  .data = std::move(data),
                  .declaredException = nullptr}}}),
      channel_pipeline::Result::Success);
  ASSERT_TRUE(capture.message);
  const auto& payload =
      capture.message->get<SerdeServiceServerAppMessage>().payload;
  ASSERT_TRUE(payload.is<app::RpcMessage<SerdeService_add_Args>>());
  const auto& args =
      payload.get<app::RpcMessage<SerdeService_add_Args>>().getPayload();
  EXPECT_EQ(args.a, 3);
  EXPECT_EQ(args.b, 4);
}

TEST(GeneratedServerPipelineHandlersTest, EncodesWithoutServiceHeader) {
  SerdeService_add_Response response;
  response.payload.emplace<SerdeService_add_Success>().value = 42;
  app::RpcState state;
  state.protocol = ProtocolId::COMPACT;
  CaptureContext capture;
  app::ServerSerializationHandler<SerdeService> handler;
  EXPECT_EQ(
      handler.onWrite(
          capture,
          channel_pipeline::TypeErasedBox{SerdeServiceServerAppMessage{
              app::makeRpcMessage(std::move(state), std::move(response))}}),
      channel_pipeline::Result::Success);
  ASSERT_TRUE(capture.message);
  const auto& payload =
      capture.message->get<SerdeServiceServerAppMessage>().payload;
  ASSERT_TRUE(payload.is<app::SerializedRpcMessage>());
  const auto& serialized = payload.get<app::SerializedRpcMessage>();
  int64_t value = 0;
  ThriftPresult<true, FieldData<0, type_class::integral, int64_t*>> result;
  result.get<0>().value = &value;
  CompactProtocolReader reader;
  reader.setInput(folly::io::Cursor(serialized.data.get()));
  result.read(&reader);
  EXPECT_TRUE(result.getIsSet(0));
  EXPECT_EQ(value, 42);
  EXPECT_FALSE(serialized.declaredException);
}

TEST(
    GeneratedServerPipelineHandlersTest,
    EncodesDeclaredExceptionWithoutServiceHeader) {
  SerdeService_lookup_Response response;
  response.payload.emplace<SerdeService_lookup_Declared_missing>()
      .value.message() = "missing";
  app::RpcState state;
  state.protocol = ProtocolId::BINARY;
  CaptureContext capture;
  app::ServerSerializationHandler<SerdeService> handler;
  EXPECT_EQ(
      handler.onWrite(
          capture,
          channel_pipeline::TypeErasedBox{SerdeServiceServerAppMessage{
              app::makeRpcMessage(std::move(state), std::move(response))}}),
      channel_pipeline::Result::Success);
  ASSERT_TRUE(capture.message);
  const auto& payload =
      capture.message->get<SerdeServiceServerAppMessage>().payload;
  ASSERT_TRUE(payload.is<app::SerializedRpcMessage>());
  const auto& serialized = payload.get<app::SerializedRpcMessage>();
  std::string value;
  Missing exception;
  ThriftPresult<
      true,
      FieldData<0, type_class::string, std::string*>,
      FieldData<3, type_class::structure, Missing*>>
      result;
  result.get<0>().value = &value;
  result.get<1>().value = &exception;
  BinaryProtocolReader reader;
  reader.setInput(folly::io::Cursor(serialized.data.get()));
  result.read(&reader);
  EXPECT_FALSE(result.getIsSet(0));
  EXPECT_TRUE(result.getIsSet(1));
  EXPECT_EQ(*exception.message(), "missing");
  ASSERT_TRUE(serialized.declaredException);
  EXPECT_EQ(serialized.declaredException->what, exception.what());
}
} // namespace
} // namespace apache::thrift::fast_thrift::thrift::test::serde

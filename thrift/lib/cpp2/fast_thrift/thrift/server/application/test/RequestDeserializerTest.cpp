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

#include <gtest/gtest.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/test/SerdeTestSupport.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/test/if/gen-cpp2/NoUnarySerdeServiceServerPipelineHandlers.h>

namespace apache::thrift::fast_thrift::thrift::test::serde {
namespace {
constexpr ProtocolId kProtocols[] = {ProtocolId::BINARY, ProtocolId::COMPACT};

TEST(RequestDeserializerTest, SelectsMethodAndPreservesState) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = decoderPipeline(evb, head, tail);
    pipeline->activate();
    auto box = addRequest("subtract", protocol);
    auto* context = box.get<SerdeServiceServerAppMessage>()
                        .payload.get<app::SerializedRpcMessage>()
                        .rpc.context.get();
    EXPECT_EQ(pipeline->fireRead(std::move(box)), Result::Success);
    ASSERT_TRUE(tail.message);
    const auto& payload =
        tail.message->get<SerdeServiceServerAppMessage>().payload;
    ASSERT_TRUE(payload.is<app::RpcMessage<SerdeService_subtract_Args>>());
    const auto& rpc =
        payload.get<app::RpcMessage<SerdeService_subtract_Args>>();
    EXPECT_EQ(rpc.getPayload().a, 3);
    EXPECT_EQ(rpc.getPayload().b, 4);
    EXPECT_EQ(rpc.rpc.streamId, 17);
    EXPECT_EQ(rpc.rpc.protocol, protocol);
    EXPECT_EQ(rpc.rpc.context.get(), context);
    EXPECT_EQ(*context->getResponseHeader("app-header"), "kept");
    EXPECT_FALSE(head.message);
  }
}

TEST(RequestDeserializerTest, OwnsComplexAndLargeArguments) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = decoderPipeline(evb, head, tail);
    pipeline->activate();
    std::string text(200, 'a');
    SerdeService_echo_pargs echoArgs;
    echoArgs.get<0>().value = &text;
    ASSERT_EQ(
        pipeline->fireRead(request("echo", protocol, echoArgs)),
        Result::Success);
    text.clear();
    ASSERT_TRUE(tail.message);
    const auto& echo =
        tail.message->get<SerdeServiceServerAppMessage>()
            .payload.get<app::RpcMessage<SerdeService_echo_Args>>();
    EXPECT_EQ(echo.getPayload().value, std::string(200, 'a'));

    LargePayload large;
    large.field0() = 9;
    large.field15() = 99;
    SerdeService_large_pargs largeArgs;
    largeArgs.get<0>().value = &large;
    ASSERT_EQ(
        pipeline->fireRead(request("large", protocol, largeArgs)),
        Result::Success);
    large.field15() = 0;
    const auto& decoded =
        tail.message->get<SerdeServiceServerAppMessage>()
            .payload.get<app::RpcMessage<SerdeService_large_Args>>();
    EXPECT_EQ(*decoded.getPayload().value.field0(), 9);
    EXPECT_EQ(*decoded.getPayload().value.field15(), 99);
  }
}

TEST(RequestDeserializerTest, DecodesVoidArgs) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = decoderPipeline(evb, head, tail);
    pipeline->activate();
    SerdeService_ping_pargs args;
    ASSERT_EQ(
        pipeline->fireRead(request("ping", protocol, args)), Result::Success);
    ASSERT_TRUE(tail.message->get<SerdeServiceServerAppMessage>()
                    .payload.is<app::RpcMessage<SerdeService_ping_Args>>());
  }
}

TEST(RequestDeserializerTest, SelectsDistinctMethodsWithMatchingArguments) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = decoderPipeline(evb, head, tail);
    pipeline->activate();
    int32_t id = 42;
    SerdeService_lookup_pargs args;
    args.get<0>().value = &id;
    ASSERT_EQ(
        pipeline->fireRead(request("lookup", protocol, args)), Result::Success);
    ASSERT_TRUE(tail.message);
    const auto& lookup =
        tail.message->get<SerdeServiceServerAppMessage>().payload;
    ASSERT_TRUE(lookup.is<app::RpcMessage<SerdeService_lookup_Args>>());
    EXPECT_EQ(
        lookup.get<app::RpcMessage<SerdeService_lookup_Args>>().getPayload().id,
        42);
    ASSERT_EQ(
        pipeline->fireRead(request("secureLookup", protocol, args)),
        Result::Success);
    const auto& secure =
        tail.message->get<SerdeServiceServerAppMessage>().payload;
    ASSERT_TRUE(secure.is<app::RpcMessage<SerdeService_secureLookup_Args>>());
    EXPECT_EQ(
        secure.get<app::RpcMessage<SerdeService_secureLookup_Args>>()
            .getPayload()
            .id,
        42);
  }
}

TEST(RequestDeserializerTest, UnknownMethodsStopBeforeApplication) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = decoderPipeline(evb, head, tail);
    pipeline->activate();
    auto box = addRequest("unknown", protocol);
    auto* context = box.get<SerdeServiceServerAppMessage>()
                        .payload.get<app::SerializedRpcMessage>()
                        .rpc.context.get();
    ASSERT_EQ(pipeline->fireRead(std::move(box)), Result::Success);
    EXPECT_FALSE(tail.message);
    ASSERT_TRUE(head.message);
    const auto& payload =
        head.message->get<SerdeServiceServerAppMessage>().payload;
    ASSERT_TRUE(payload.is<app::UndeclaredException>());
    const auto& error = payload.get<app::UndeclaredException>();
    const auto* exception =
        error.exception.get_exception<TApplicationException>();
    ASSERT_NE(exception, nullptr);
    EXPECT_EQ(exception->getType(), TApplicationException::UNKNOWN_METHOD);
    EXPECT_EQ(error.rpc.context.get(), context);
    EXPECT_EQ(error.rpc.streamId, 17);
  }
}

TEST(RequestDeserializerTest, RejectsMethodsWhenServiceHasNoUnaryMethods) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline =
        channel_pipeline::StaticPipelineBuilder<CaptureHead, CaptureTail>(
            channel_pipeline::EvbExecutionDomain{evb})
            .setHead(&head)
            .setTail(&tail)
            .setAllocator(&head.allocator)
            .addNextInbound<
                app::ServerDeserializationHandler<NoUnarySerdeService>>(
                service_decode_tag)
            .build();
    pipeline->activate();
    auto rpc = rpcState("streamValues", protocol);
    auto* context = rpc.context.get();
    ThriftPresult<false> args;
    auto data = protocol == ProtocolId::BINARY
        ? encodeArgs<BinaryProtocolWriter>(args)
        : encodeArgs<CompactProtocolWriter>(args);
    ASSERT_EQ(
        pipeline->fireRead(
            TypeErasedBox{
                NoUnarySerdeServiceServerAppMessage{app::SerializedRpcMessage{
                    .rpc = std::move(rpc),
                    .data = std::move(data),
                    .declaredException = nullptr}}}),
        Result::Success);
    EXPECT_FALSE(tail.message);
    ASSERT_TRUE(head.message);
    const auto& payload =
        head.message->get<NoUnarySerdeServiceServerAppMessage>().payload;
    ASSERT_TRUE(payload.is<app::UndeclaredException>());
    const auto& error = payload.get<app::UndeclaredException>();
    const auto* exception =
        error.exception.get_exception<TApplicationException>();
    ASSERT_NE(exception, nullptr);
    EXPECT_EQ(exception->getType(), TApplicationException::UNKNOWN_METHOD);
    EXPECT_EQ(error.rpc.context.get(), context);
    EXPECT_EQ(error.rpc.streamId, 17);
  }
}

TEST(RequestDeserializerTest, PassesTypedMessages) {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  auto pipeline = decoderPipeline(evb, head, tail);
  pipeline->activate();
  ASSERT_EQ(
      pipeline->fireRead(
          TypeErasedBox{SerdeServiceServerAppMessage{app::makeRpcMessage(
              app::RpcState{}, SerdeService_add_Args{5, 6})}}),
      Result::Success);
  EXPECT_EQ(
      tail.message->get<SerdeServiceServerAppMessage>()
          .payload.get<app::RpcMessage<SerdeService_add_Args>>()
          .getPayload()
          .a,
      5);
}

TEST(RequestDeserializerTest, MissingContextStopsBeforeApplication) {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  auto pipeline = decoderPipeline(evb, head, tail);
  pipeline->activate();
  EXPECT_EQ(
      pipeline->fireRead(
          TypeErasedBox{
              SerdeServiceServerAppMessage{app::SerializedRpcMessage{}}}),
      Result::Success);
  EXPECT_FALSE(tail.message);
  ASSERT_TRUE(head.message);
  const auto& payload =
      head.message->get<SerdeServiceServerAppMessage>().payload;
  ASSERT_TRUE(payload.is<app::UndeclaredException>());
  const auto& error = payload.get<app::UndeclaredException>();
  EXPECT_TRUE(error.exception.is_compatible_with<std::invalid_argument>());
  EXPECT_FALSE(error.rpc.context);
}

TEST(RequestDeserializerTest, ErrorsStopBeforeApplication) {
  for (auto protocol : kProtocols) {
    for (int failure = 0; failure != 4; ++failure) {
      folly::EventBase evb;
      CaptureHead head;
      CaptureTail tail;
      auto pipeline = decoderPipeline(evb, head, tail);
      pipeline->activate();
      auto box = addRequest("add", protocol);
      auto& serialized = box.get<SerdeServiceServerAppMessage>()
                             .payload.get<app::SerializedRpcMessage>();
      auto* context = serialized.rpc.context.get();
      if (failure == 0) {
        serialized.data = folly::IOBuf::create(0);
      }
      if (failure == 1) {
        serialized.data.reset();
      }
      if (failure == 2) {
        serialized.rpc.protocol = static_cast<ProtocolId>(99);
      }
      if (failure == 3) {
        serialized.data->trimEnd(1);
      }
      EXPECT_EQ(pipeline->fireRead(std::move(box)), Result::Success);
      EXPECT_FALSE(tail.message);
      ASSERT_TRUE(head.message);
      const auto& payload =
          head.message->get<SerdeServiceServerAppMessage>().payload;
      ASSERT_TRUE(payload.is<app::UndeclaredException>());
      const auto& error = payload.get<app::UndeclaredException>();
      EXPECT_TRUE(error.exception);
      if (failure == 0 || failure == 3) {
        const auto* applicationException =
            error.exception.get_exception<TApplicationException>();
        ASSERT_NE(applicationException, nullptr);
        EXPECT_EQ(
            applicationException->getType(),
            TApplicationException::PROTOCOL_ERROR);
        EXPECT_FALSE(applicationException->getMessage().empty());
      } else {
        EXPECT_TRUE(
            error.exception.is_compatible_with<std::invalid_argument>());
      }
      EXPECT_EQ(error.rpc.context.get(), context);
      EXPECT_EQ(error.rpc.streamId, 17);
      EXPECT_EQ(error.rpc.context->getMethodName(), "add");
    }
  }
}

TEST(RequestDeserializerTest, PropagatesReadBackpressure) {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  tail.result = Result::Backpressure;
  auto pipeline = decoderPipeline(evb, head, tail);
  pipeline->activate();
  EXPECT_EQ(
      pipeline->fireRead(addRequest("add", ProtocolId::COMPACT)),
      Result::Backpressure);
  ASSERT_TRUE(tail.message);
  EXPECT_TRUE(tail.message->get<SerdeServiceServerAppMessage>()
                  .payload.is<app::RpcMessage<SerdeService_add_Args>>());
}

TEST(RequestDeserializerTest, AcceptedErrorWriteDoesNotPauseReads) {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  head.result = Result::Backpressure;
  auto pipeline = decoderPipeline(evb, head, tail);
  pipeline->activate();
  auto box = addRequest("add", ProtocolId::COMPACT);
  box.get<SerdeServiceServerAppMessage>()
      .payload.get<app::SerializedRpcMessage>()
      .data.reset();
  EXPECT_EQ(pipeline->fireRead(std::move(box)), Result::Success);
  EXPECT_TRUE(head.message);
  EXPECT_FALSE(tail.message);
}
} // namespace
} // namespace apache::thrift::fast_thrift::thrift::test::serde

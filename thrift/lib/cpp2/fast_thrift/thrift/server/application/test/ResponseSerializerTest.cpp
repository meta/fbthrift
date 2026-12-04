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
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/test/SerdeTestSupport.h>

namespace apache::thrift::fast_thrift::thrift::test::serde {
namespace {
constexpr ProtocolId kProtocols[] = {ProtocolId::BINARY, ProtocolId::COMPACT};
static_assert(std::is_empty_v<app::ServerDeserializationHandler<SerdeService>>);
static_assert(std::is_empty_v<app::ServerSerializationHandler<SerdeService>>);

const app::SerializedRpcMessage& output(const CaptureHead& head) {
  return head.message->get<SerdeServiceServerAppMessage>()
      .payload.get<app::SerializedRpcMessage>();
}

TEST(ResponseSerializerTest, ScalarSuccessPreservesStateAndHeaders) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = serdePipelineBuilder(evb, head, tail).build();
    pipeline->activate();
    SerdeService_add_Response response;
    response.payload.emplace<SerdeService_add_Success>().value = 7;
    auto state = rpcState("add", protocol);
    auto* context = state.context.get();
    EXPECT_EQ(
        pipeline->fireWrite(responseBox(std::move(state), std::move(response))),
        Result::Success);
    ASSERT_TRUE(head.message);
    const auto& wire = output(head);
    EXPECT_EQ(wire.rpc.context.get(), context);
    EXPECT_EQ(wire.rpc.streamId, 17);
    EXPECT_EQ(wire.rpc.protocol, protocol);
    EXPECT_EQ(*context->getResponseHeader("app-header"), "kept");
    EXPECT_FALSE(wire.declaredException);
    int64_t value = 0;
    SerdeService_add_presult result;
    result.get<0>().value = &value;
    decodeResult(wire, result);
    EXPECT_TRUE(result.getIsSet(0));
    EXPECT_EQ(value, 7);
  }
}

TEST(ResponseSerializerTest, SelectsTypedStringAndLargeResponses) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = serdePipelineBuilder(evb, head, tail).build();
    pipeline->activate();
    SerdeService_echo_Response response;
    response.payload.emplace<SerdeService_echo_Success>().value =
        std::string(200, 'x');
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("add", protocol), std::move(response))),
        Result::Success);
    std::string value;
    SerdeService_echo_presult result;
    result.get<0>().value = &value;
    decodeResult(output(head), result);
    EXPECT_TRUE(result.getIsSet(0));
    EXPECT_EQ(value, std::string(200, 'x'));

    SerdeService_large_Response large;
    auto& native = large.payload.emplace<SerdeService_large_Success>().value;
    native.field0() = 9;
    native.field15() = 99;
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("large", protocol), std::move(large))),
        Result::Success);
    LargePayload decoded;
    SerdeService_large_presult largeResult;
    largeResult.get<0>().value = &decoded;
    decodeResult(output(head), largeResult);
    EXPECT_TRUE(largeResult.getIsSet(0));
    EXPECT_EQ(*decoded.field0(), 9);
    EXPECT_EQ(*decoded.field15(), 99);
    EXPECT_FALSE(output(head).declaredException);
  }
}

TEST(ResponseSerializerTest, VoidSuccessAndDeclaredException) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = serdePipelineBuilder(evb, head, tail).build();
    pipeline->activate();
    SerdeService_ping_Response ping;
    ping.payload.emplace<SerdeService_ping_Success>();
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("ping", protocol), std::move(ping))),
        Result::Success);
    SerdeService_ping_presult pingResult;
    decodeResult(output(head), pingResult);
    EXPECT_FALSE(output(head).declaredException);

    SerdeService_check_Response check;
    auto& missing =
        check.payload.emplace<SerdeService_check_Declared_missing>().value;
    missing.message() = "absent";
    auto what = std::string(missing.what());
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("check", protocol), std::move(check))),
        Result::Success);
    SerdeService_check_presult checkResult;
    decodeResult(output(head), checkResult);
    EXPECT_TRUE(checkResult.getIsSet(0));
    EXPECT_EQ(*checkResult.get<0>().value.message(), "absent");
    ASSERT_TRUE(output(head).declaredException);
    EXPECT_EQ(output(head).declaredException->name, "Missing");
    EXPECT_EQ(output(head).declaredException->what, what);
  }
}

TEST(ResponseSerializerTest, PreservesThrowsFieldIdentity) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = serdePipelineBuilder(evb, head, tail).build();
    pipeline->activate();
    SerdeService_lookup_Response lookup;
    lookup.payload.emplace<SerdeService_lookup_Declared_missing>()
        .value.message() = "id 3";
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("lookup", protocol), std::move(lookup))),
        Result::Success);
    std::string value;
    SerdeService_lookup_presult lookupResult;
    lookupResult.get<0>().value = &value;
    decodeResult(output(head), lookupResult);
    EXPECT_FALSE(lookupResult.getIsSet(0));
    EXPECT_TRUE(lookupResult.getIsSet(1));
    EXPECT_EQ(*lookupResult.get<1>().value.message(), "id 3");

    SerdeService_secureLookup_Response secure;
    secure.payload.emplace<SerdeService_secureLookup_Declared_missing>()
        .value.message() = "id 2";
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("secureLookup", protocol), std::move(secure))),
        Result::Success);
    SerdeService_secureLookup_presult secureResult;
    secureResult.get<0>().value = &value;
    decodeResult(output(head), secureResult);
    EXPECT_FALSE(secureResult.getIsSet(0));
    EXPECT_TRUE(secureResult.getIsSet(1));
    EXPECT_FALSE(secureResult.getIsSet(2));
    EXPECT_EQ(*secureResult.get<1>().value.message(), "id 2");

    SerdeService_secureLookup_Response denied;
    denied.payload.emplace<SerdeService_secureLookup_Declared_denied>()
        .value.reason() = "id 7";
    ASSERT_EQ(
        pipeline->fireWrite(
            responseBox(rpcState("secureLookup", protocol), std::move(denied))),
        Result::Success);
    SerdeService_secureLookup_presult deniedResult;
    deniedResult.get<0>().value = &value;
    decodeResult(output(head), deniedResult);
    EXPECT_FALSE(deniedResult.getIsSet(0));
    EXPECT_FALSE(deniedResult.getIsSet(1));
    EXPECT_TRUE(deniedResult.getIsSet(2));
    EXPECT_EQ(*deniedResult.get<2>().value.reason(), "id 7");
    ASSERT_TRUE(output(head).declaredException);
    EXPECT_EQ(output(head).declaredException->name, "Denied");
    ASSERT_TRUE(output(head).declaredException->classification);
    EXPECT_EQ(
        *output(head).declaredException->classification->kind(),
        ErrorKind::UNSPECIFIED);
  }
}

TEST(ResponseSerializerTest, PreservesCapturedDeclaredExceptionMetadata) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    auto pipeline = serdePipelineBuilder(evb, head, tail).build();
    pipeline->activate();
    Denied denied;
    denied.reason() = "permission";
    auto exception =
        folly::make_exception_wrapper<ExceptionMetadataOverride<Denied>>(
            overrideExceptionMetadata(std::move(denied))
                .setTransient()
                .setClient()
                .setSafe());
    auto name = exception.class_name().toStdString();
    auto what = exception.what().toStdString();
    SerdeService_secureLookup_Response response;
    auto& declared =
        response.payload.emplace<SerdeService_secureLookup_Declared_denied>(
            exception);
    ASSERT_TRUE(declared.metadata);
    const auto* metadata = declared.metadata.get();
    exception = {};
    auto state = rpcState("secureLookup", protocol);
    auto* context = state.context.get();
    ASSERT_EQ(
        pipeline->fireWrite(responseBox(std::move(state), std::move(response))),
        Result::Success);
    ASSERT_TRUE(head.message);
    const auto& wire = output(head);
    EXPECT_EQ(wire.rpc.context.get(), context);
    EXPECT_EQ(wire.rpc.streamId, 17);
    ASSERT_EQ(wire.declaredException.get(), metadata);
    EXPECT_EQ(metadata->name, name);
    EXPECT_EQ(metadata->what, what);
    ASSERT_TRUE(metadata->classification);
    EXPECT_EQ(*metadata->classification->kind(), ErrorKind::TRANSIENT);
    EXPECT_EQ(*metadata->classification->blame(), ErrorBlame::CLIENT);
    EXPECT_EQ(*metadata->classification->safety(), ErrorSafety::SAFE);
    std::string value;
    SerdeService_secureLookup_presult result;
    result.get<0>().value = &value;
    decodeResult(wire, result);
    EXPECT_FALSE(result.getIsSet(0));
    EXPECT_FALSE(result.getIsSet(1));
    EXPECT_TRUE(result.getIsSet(2));
    EXPECT_EQ(*result.get<2>().value.reason(), "permission");
  }
}

TEST(ResponseSerializerTest, EncodeFailuresBecomeSharedErrors) {
  for (auto protocol : kProtocols) {
    for (bool empty : {false, true}) {
      folly::EventBase evb;
      CaptureHead head;
      CaptureTail tail;
      auto pipeline = serdePipelineBuilder(evb, head, tail).build();
      pipeline->activate();
      SerdeService_add_Response response;
      if (!empty) {
        response.payload.emplace<SerdeService_add_Success>().value = 7;
      }
      auto state =
          rpcState("add", empty ? protocol : static_cast<ProtocolId>(99));
      auto* context = state.context.get();
      ASSERT_EQ(
          pipeline->fireWrite(
              responseBox(std::move(state), std::move(response))),
          Result::Success);
      const auto& payload =
          head.message->get<SerdeServiceServerAppMessage>().payload;
      ASSERT_TRUE(payload.is<app::UndeclaredException>());
      const auto& error = payload.get<app::UndeclaredException>();
      EXPECT_TRUE(error.exception);
      EXPECT_EQ(error.rpc.streamId, 17);
      EXPECT_EQ(error.rpc.context.get(), context);
    }
  }
}

TEST(ResponseSerializerTest, PassesNonResponseMessages) {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  auto pipeline = serdePipelineBuilder(evb, head, tail).build();
  pipeline->activate();
  auto box = addRequest("add", ProtocolId::COMPACT);
  auto* data = box.get<SerdeServiceServerAppMessage>()
                   .payload.get<app::SerializedRpcMessage>()
                   .data.get();
  ASSERT_EQ(pipeline->fireWrite(std::move(box)), Result::Success);
  EXPECT_EQ(output(head).data.get(), data);
  auto state = rpcState("add");
  auto* context = state.context.get();
  ASSERT_EQ(
      pipeline->fireWrite(
          TypeErasedBox{SerdeServiceServerAppMessage{app::UndeclaredException{
              std::move(state),
              folly::make_exception_wrapper<std::runtime_error>(
                  "application")}}}),
      Result::Success);
  const auto& payload =
      head.message->get<SerdeServiceServerAppMessage>().payload;
  ASSERT_TRUE(payload.is<app::UndeclaredException>());
  EXPECT_EQ(payload.get<app::UndeclaredException>().rpc.context.get(), context);
  ASSERT_EQ(
      pipeline->fireWrite(
          responseBox(rpcState("add"), SerdeService_add_Args{5, 6})),
      Result::Success);
  const auto& request =
      head.message->get<SerdeServiceServerAppMessage>().payload;
  ASSERT_TRUE(request.is<app::RpcMessage<SerdeService_add_Args>>());
  EXPECT_EQ(
      request.get<app::RpcMessage<SerdeService_add_Args>>().getPayload().a, 5);
  EXPECT_EQ(
      request.get<app::RpcMessage<SerdeService_add_Args>>().getPayload().b, 6);
}

TEST(ResponseSerializerTest, PropagatesWriteBackpressure) {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  head.result = Result::Backpressure;
  auto pipeline = serdePipelineBuilder(evb, head, tail).build();
  pipeline->activate();
  SerdeService_add_Response response;
  response.payload.emplace<SerdeService_add_Success>().value = 7;
  EXPECT_EQ(
      pipeline->fireWrite(responseBox(rpcState("add"), std::move(response))),
      Result::Backpressure);
  EXPECT_TRUE(head.message->get<SerdeServiceServerAppMessage>()
                  .payload.is<app::SerializedRpcMessage>());
}

class AddApplication {
 public:
  explicit AddApplication(int* calls) : calls_(calls) {}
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
  Result onRead(Context& ctx, TypeErasedBox&& box) noexcept {
    auto& payload = box.get<SerdeServiceServerAppMessage>().payload;
    if (!payload.is<app::RpcMessage<SerdeService_add_Args>>()) {
      return ctx.fireRead(std::move(box));
    }
    ++*calls_;
    auto& request = payload.get<app::RpcMessage<SerdeService_add_Args>>();
    SerdeService_add_Response response;
    response.payload.emplace<SerdeService_add_Success>().value =
        request.getPayload().a + request.getPayload().b;
    auto rpc = app::makeRpcMessage(std::move(request.rpc), std::move(response));
    payload = std::move(rpc);
    const auto written = ctx.fireWrite(std::move(box));
    return written == Result::Error ? Result::Error : Result::Success;
  }

 private:
  int* calls_;
};
HANDLER_TAG(application_handler);

TEST(ApplicationSerdeTest, StaticPipelineRoundtripAndFailureBypass) {
  for (auto protocol : kProtocols) {
    folly::EventBase evb;
    CaptureHead head;
    CaptureTail tail;
    int calls = 0;
    auto pipeline =
        serdePipelineBuilder(evb, head, tail)
            .addNextInbound<AddApplication>(application_handler_tag, &calls)
            .build();
    pipeline->activate();
    ASSERT_EQ(
        pipeline->fireRead(addRequest("add", protocol, 13, 29)),
        Result::Success);
    ASSERT_TRUE(head.message);
    EXPECT_EQ(calls, 1);
    int64_t value = 0;
    SerdeService_add_presult result;
    result.get<0>().value = &value;
    decodeResult(output(head), result);
    EXPECT_TRUE(result.getIsSet(0));
    EXPECT_EQ(value, 42);
    EXPECT_FALSE(tail.message);

    auto broken = addRequest("add", protocol);
    broken.get<SerdeServiceServerAppMessage>()
        .payload.get<app::SerializedRpcMessage>()
        .data.reset();
    ASSERT_EQ(pipeline->fireRead(std::move(broken)), Result::Success);
    EXPECT_EQ(calls, 1);
    EXPECT_TRUE(head.message->get<SerdeServiceServerAppMessage>()
                    .payload.is<app::UndeclaredException>());
    EXPECT_FALSE(tail.message);
  }
}
} // namespace
} // namespace apache::thrift::fast_thrift::thrift::test::serde

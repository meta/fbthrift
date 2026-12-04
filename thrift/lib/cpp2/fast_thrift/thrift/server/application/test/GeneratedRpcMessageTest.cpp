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

#include <type_traits>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/test/if/gen-cpp2/SerdeServiceMessages.h>

namespace apache::thrift::fast_thrift::thrift::test::serde {
namespace {
namespace app = application;
using channel_pipeline::TypeErasedBox;
static_assert(!std::same_as<SerdeService_add_Args, SerdeService_subtract_Args>);
static_assert(
    !std::same_as<SerdeService_add_Response, SerdeService_subtract_Response>);
static_assert(app::FitsInline<SerdeService_add_Args>);
static_assert(app::FitsInline<SerdeService_add_Response>);
static_assert(app::FitsInline<SerdeService_echo_Response>);
static_assert(app::ThriftException<Denied>);
static_assert(!app::ThriftException<LargePayload>);
static_assert(!app::FitsInline<SerdeService_large_Args>);
static_assert(!app::FitsInline<SerdeService_large_Response>);
static_assert(TypeErasedBox::fits_inline<SerdeServiceServerAppMessage>());
static_assert(SerdeService_lookup_Declared_missing::kFieldId == 3);
static_assert(SerdeService_secureLookup_Declared_missing::kFieldId == 2);
static_assert(SerdeService_secureLookup_Declared_denied::kFieldId == 7);

TEST(GeneratedRpcMessageTest, ArgsOwnStringsAcrossBoxMoves) {
  SerdeService_echo_Args args{"owned string"};
  SerdeServiceServerAppMessage message{
      app::makeRpcMessage(app::RpcState{}, std::move(args))};
  TypeErasedBox box(std::move(message));
  auto moved = std::move(box);
  EXPECT_EQ(
      moved.get<SerdeServiceServerAppMessage>()
          .payload.get<app::RpcMessage<SerdeService_echo_Args>>()
          .getPayload()
          .value,
      "owned string");
}

TEST(GeneratedRpcMessageTest, ResponseOwnsDeclaredException) {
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
  SerdeServiceServerAppMessage message{
      app::makeRpcMessage(app::RpcState{}, std::move(response))};
  TypeErasedBox box(std::move(message));
  auto moved = std::move(box);
  const auto& result =
      moved.get<SerdeServiceServerAppMessage>()
          .payload.get<app::RpcMessage<SerdeService_secureLookup_Response>>()
          .getPayload();
  const auto& stored =
      result.payload.get<SerdeService_secureLookup_Declared_denied>();
  EXPECT_EQ(*stored.value.reason(), "permission");
  ASSERT_EQ(stored.metadata.get(), metadata);
  EXPECT_EQ(metadata->name, name);
  EXPECT_EQ(metadata->what, what);
  ASSERT_TRUE(metadata->classification);
  EXPECT_EQ(*metadata->classification->kind(), ErrorKind::TRANSIENT);
  EXPECT_EQ(*metadata->classification->blame(), ErrorBlame::CLIENT);
  EXPECT_EQ(*metadata->classification->safety(), ErrorSafety::SAFE);
}

TEST(GeneratedRpcMessageTest, RejectsMismatchedDeclaredException) {
  auto exception = folly::make_exception_wrapper<Missing>();
  EXPECT_THROW(
      SerdeService_secureLookup_Declared_denied{exception},
      std::invalid_argument);
  EXPECT_THROW(
      SerdeService_secureLookup_Declared_denied{folly::exception_wrapper{}},
      std::invalid_argument);
}

TEST(GeneratedRpcMessageTest, LargeMethodDoesNotIndirectSmallMethod) {
  auto rpc = app::makeRpcMessage(app::RpcState{}, SerdeService_add_Args{3, 4});
  auto message = SerdeServiceServerAppMessage{std::move(rpc)};
  TypeErasedBox box(std::move(message));
  const auto& stored =
      box.get<SerdeServiceServerAppMessage>()
          .payload.get<app::RpcMessage<SerdeService_add_Args>>();
  EXPECT_EQ(&stored.payload, &stored.getPayload());
  EXPECT_EQ(stored.getPayload().a + stored.getPayload().b, 7);
}
} // namespace
} // namespace apache::thrift::fast_thrift::thrift::test::serde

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

#include <array>
#include <type_traits>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/RpcMessage.h>

namespace apache::thrift::fast_thrift::thrift::application {
namespace {

struct Small {
  int value{0};
};
struct Large {
  std::array<char, 256> data{};
};
struct alignas(32) Aligned {
  int value{0};
};
struct ThrowingMove {
  [[maybe_unused]] ThrowingMove() = default;
  [[maybe_unused]] ThrowingMove(ThrowingMove&&) noexcept(false) {}
  ThrowingMove& operator=(ThrowingMove&&) = delete;
};
struct Boundary {
  std::array<char, detail::kRpcInlineCapacity - sizeof(RpcState)> data{};
};
struct PastBoundary {
  std::array<char, detail::kRpcInlineCapacity - sizeof(RpcState) + 1> data{};
};

static_assert(FitsInline<Small>);
static_assert(FitsInline<Boundary>);
static_assert(!FitsInline<PastBoundary>);
static_assert(!FitsInline<Large>);
static_assert(!FitsInline<Aligned>);
static_assert(!FitsInline<ThrowingMove>);
static_assert(std::same_as<decltype(RpcMessage<Small>::payload), Small>);
static_assert(
    std::same_as<decltype(RpcMessage<Large>::payload), std::unique_ptr<Large>>);
using Message = ServerAppMessage<
    RpcMessage<Small>,
    RpcMessage<Large>,
    RpcMessage<Boundary>>;
static_assert(channel_pipeline::TypeErasedBox::fits_inline<Message>());

TEST(RpcMessageTest, SmallRemainsInlineWithLargeMethod) {
  Message message{
      makeRpcMessage(RpcState{.streamId = 3, .context = {}}, Small{42})};
  auto box = channel_pipeline::TypeErasedBox(std::move(message));
  const auto& rpc = box.get<Message>().payload.get<RpcMessage<Small>>();
  EXPECT_EQ(rpc.getPayload().value, 42);
  EXPECT_EQ(rpc.rpc.streamId, 3);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(&rpc) % alignof(RpcMessage<Small>), 0);
}

TEST(RpcMessageTest, LargePayloadRetainsIdentityAcrossMoves) {
  RpcMessage<Large> rpc;
  auto* payload = &rpc.getPayload();
  rpc.getPayload().data[0] = 'a';
  Message message{std::move(rpc)};
  auto box = channel_pipeline::TypeErasedBox(std::move(message));
  auto movedBox = std::move(box);
  auto& moved = movedBox.get<Message>().payload.get<RpcMessage<Large>>();
  EXPECT_EQ(&moved.getPayload(), payload);
  EXPECT_EQ(moved.getPayload().data[0], 'a');
}

TEST(RpcMessageTest, RequestStateAndErrorRemainOwned) {
  auto context = ThriftRequestContextPtr(new ThriftRequestContext);
  auto* raw = context.get();
  context->setMethodName("lookup");
  ServerAppMessage<> message{UndeclaredException{
      RpcState{.streamId = 5, .context = std::move(context)},
      folly::make_exception_wrapper<std::runtime_error>("decode")}};
  auto box = channel_pipeline::TypeErasedBox(std::move(message));
  const auto& error =
      box.get<ServerAppMessage<>>().payload.get<UndeclaredException>();
  EXPECT_EQ(error.rpc.context.get(), raw);
  EXPECT_EQ(error.rpc.context->getMethodName(), "lookup");
  EXPECT_TRUE(error.exception.is_compatible_with<std::runtime_error>());
}

} // namespace
} // namespace apache::thrift::fast_thrift::thrift::application

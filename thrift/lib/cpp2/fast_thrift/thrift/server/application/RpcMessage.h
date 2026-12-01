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

#include <concepts>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/common/CompactVariant.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftRequestContext.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift::application {

struct RpcState {
  uint32_t streamId{0};
  apache::thrift::ProtocolId protocol{apache::thrift::ProtocolId::COMPACT};
  ThriftRequestContextPtr context;
};

namespace detail {

// The outer ServerAppMessage needs a discriminator and pointer-aligned padding.
inline constexpr size_t kRpcInlineCapacity =
    channel_pipeline::TypeErasedBox::kInlineCapacity -
    channel_pipeline::TypeErasedBox::kInlineAlign;

template <typename T>
struct InlineRpcLayout {
  RpcState rpc;
  T payload;
};

} // namespace detail

template <typename T>
concept FitsInline =
    sizeof(detail::InlineRpcLayout<T>) <= detail::kRpcInlineCapacity &&
    alignof(detail::InlineRpcLayout<T>) <=
        channel_pipeline::TypeErasedBox::kInlineAlign &&
    std::is_nothrow_move_constructible_v<T>;

template <typename T>
struct RpcMessage {
  RpcState rpc;
  std::unique_ptr<T> payload{std::make_unique<T>()};

  T& getPayload() noexcept { return *payload; }
  const T& getPayload() const noexcept { return *payload; }
};

template <FitsInline T>
struct RpcMessage<T> {
  RpcState rpc;
  T payload{};

  T& getPayload() noexcept { return payload; }
  const T& getPayload() const noexcept { return payload; }
};

template <typename T>
RpcMessage<T> makeRpcMessage(RpcState rpc, T payload) {
  if constexpr (FitsInline<T>) {
    return {std::move(rpc), std::move(payload)};
  } else {
    return {std::move(rpc), std::make_unique<T>(std::move(payload))};
  }
}

struct DeclaredExceptionMetadata {
  std::string name;
  std::string what;
  std::optional<apache::thrift::ErrorClassification> classification;
};

// The bytes contain a Thrift args/result struct, without a message envelope.
// A null declaredException denotes a successful response (or a request).
struct SerializedRpcMessage {
  RpcState rpc;
  std::unique_ptr<folly::IOBuf> data;
  std::unique_ptr<DeclaredExceptionMetadata> declaredException;
};

struct UndeclaredException {
  RpcState rpc;
  folly::exception_wrapper exception;
};

// CompactVariant is packed; its backing storage must start at an address
// aligned for its alternatives. The variant is always the first member.
template <typename... Ts>
struct alignas(compact_variant_detail::maxAlignof<Ts...>) RpcResult {
  CompactVariant<Ts...> payload;
};

template <typename... TypedMessages>
struct alignas(channel_pipeline::TypeErasedBox::kInlineAlign) ServerAppMessage {
  using Payload = CompactVariant<
      SerializedRpcMessage,
      UndeclaredException,
      TypedMessages...>;
  static_assert(
      compact_variant_detail::maxAlignof<
          SerializedRpcMessage,
          UndeclaredException,
          TypedMessages...> <= channel_pipeline::TypeErasedBox::kInlineAlign);
  static_assert(
      sizeof(Payload) <= channel_pipeline::TypeErasedBox::kInlineCapacity);
  static_assert(std::is_nothrow_move_constructible_v<Payload>);

  Payload payload;
};

} // namespace apache::thrift::fast_thrift::thrift::application

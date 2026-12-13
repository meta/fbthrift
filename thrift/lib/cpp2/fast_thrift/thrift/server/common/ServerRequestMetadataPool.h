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
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>

#include <folly/CPortability.h>
#include <folly/lang/Align.h>
#include <folly/lang/Assume.h>
#include <thrift/lib/cpp2/FieldRef.h>
#include <thrift/lib/cpp2/op/Get.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

namespace detail {

// Preserve small F14NodeMap chunk allocations across recycled requests while
// releasing tables that grew unusually large.
constexpr std::size_t kMaxRetainedOtherMetadataBuckets = 32;

constexpr bool isHotRequestMetadataField(int16_t fieldId) noexcept {
  return fieldId == 1 || fieldId == 2 || fieldId == 3 || fieldId == 5 ||
      fieldId == 6 || fieldId == 7 || fieldId == 8;
}

FOLLY_NOINLINE inline void clearColdSetFields(
    apache::thrift::RequestRpcMetadata& metadata) noexcept {
  apache::thrift::op::for_each_field_id<apache::thrift::RequestRpcMetadata>(
      [&]<class Id>(Id) {
        if constexpr (!isHotRequestMetadataField(
                          static_cast<int16_t>(Id::value))) {
          auto field = apache::thrift::op::get<Id>(metadata);
          if (field.has_value()) {
            field.reset();
          }
        }
      });
}

// Every RequestRpcMetadata field is optional, and an unset optional holds its
// default value, so resetting only set fields restores a default-constructed
// object without touching unset fields. Hot fields are checked directly and
// remaining cold isset flags are folded into a single branch.
inline void clearSetFields(
    apache::thrift::RequestRpcMetadata& metadata) noexcept {
  if (auto protocol = metadata.protocol(); protocol.has_value()) [[likely]] {
    protocol.reset();
  }
  if (auto name = metadata.name(); name.has_value()) [[likely]] {
    name.reset();
  }
  if (auto kind = metadata.kind(); kind.has_value()) [[likely]] {
    kind.reset();
  }
  if (auto clientTimeout = metadata.clientTimeoutMs();
      clientTimeout.has_value()) {
    clientTimeout.reset();
  }
  if (auto queueTimeout = metadata.queueTimeoutMs(); queueTimeout.has_value()) {
    queueTimeout.reset();
  }
  if (auto priority = metadata.priority(); priority.has_value()) {
    priority.reset();
  }
  if (auto other = metadata.otherMetadata(); other.has_value()) {
    if (other->bucket_count() <= kMaxRetainedOtherMetadataBuckets) [[likely]] {
      other->clear();
      apache::thrift::detail::field_ref_access::bitref(other) = false;
    } else {
      other.reset();
    }
  }
  bool anyCold = false;
  apache::thrift::op::for_each_field_id<apache::thrift::RequestRpcMetadata>(
      [&]<class Id>(Id) {
        if constexpr (!isHotRequestMetadataField(
                          static_cast<int16_t>(Id::value))) {
          anyCold |= apache::thrift::op::get<Id>(metadata).has_value();
        }
      });
  if (anyCold) [[unlikely]] {
    clearColdSetFields(metadata);
  }
}

} // namespace detail

class alignas(folly::hardware_destructive_interference_size)
    ServerRequestMetadataPool {
 public:
  // Limits above this are clamped to it.
  static constexpr uint32_t kCapacity = 64;

  explicit ServerRequestMetadataPool(uint32_t limit) noexcept
      : limit_(std::min(limit, kCapacity)) {}
  ServerRequestMetadataPool(const ServerRequestMetadataPool&) = delete;
  ServerRequestMetadataPool& operator=(const ServerRequestMetadataPool&) =
      delete;
  ServerRequestMetadataPool(ServerRequestMetadataPool&&) = delete;
  ServerRequestMetadataPool& operator=(ServerRequestMetadataPool&&) = delete;

  ~ServerRequestMetadataPool() {
    for (uint32_t index = 0; index != size_; ++index) {
      delete free_[index];
    }
  }

  std::unique_ptr<apache::thrift::RequestRpcMetadata> take() noexcept {
    if (size_ == 0) {
      return nullptr;
    }
    auto* metadata = free_[--size_];
    folly::assume(metadata != nullptr);
    return std::unique_ptr<apache::thrift::RequestRpcMetadata>{metadata};
  }

  // When the pool is full or metadata is null, leave ownership with the caller.
  void give(
      std::unique_ptr<apache::thrift::RequestRpcMetadata>& metadata) noexcept {
    if (metadata == nullptr || size_ >= limit_) {
      return;
    }
    detail::clearSetFields(*metadata);
    free_[size_++] = metadata.release();
  }

 private:
  const uint32_t limit_;
  uint32_t size_{0};
  std::array<apache::thrift::RequestRpcMetadata*, kCapacity> free_{};
};

struct RequestMetadataPoolBinding {
  ServerRequestMetadataPool* pool;
};

} // namespace apache::thrift::fast_thrift::thrift

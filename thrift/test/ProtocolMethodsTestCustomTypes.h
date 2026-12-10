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
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/io/IOBuf.h>
#include <folly/memory/UninitializedMemoryHacks.h>
#include <thrift/lib/cpp2/protocol/detail/protocol_methods.h>

namespace apache::thrift {

namespace test {

struct MyInt {
  int value{};
  constexpr MyInt() = default;
  MyInt(int value) : value(value) {}
  bool operator==(const MyInt& other) const { return value == other.value; }
};

struct MyString {
  std::string value;
  MyString() = default;
  MyString(const char* value) : value(value) {}
  explicit MyString(std::string value) : value(std::move(value)) {}
  MyString& operator=(std::string bytes) {
    value = std::move(bytes);
    return *this;
  }
  const char* data() const { return value.data(); }
  char* data() { return value.data(); }
  std::size_t size() const { return value.size(); }
  void clear() { value.clear(); }
  void reserve(std::size_t size) { value.reserve(size); }
  void append(const char* data, std::size_t size) { value.append(data, size); }
  void resize_without_initialization(std::size_t size) {
    folly::resizeWithoutInitialization(value, size);
  }
  MyString& operator+=(std::string_view bytes) {
    value += bytes;
    return *this;
  }
  bool operator==(const MyString& other) const { return value == other.value; }
};

// A list that op cannot iterate: it is sized through its `protocol_methods`
// specialization.
template <typename T>
class OpaqueBlobs {
 public:
  OpaqueBlobs() = default;
  explicit OpaqueBlobs(std::vector<T> blobs) : blobs_(std::move(blobs)) {}
  const std::vector<T>& blobs() const { return blobs_; }
  std::vector<T>& blobs() { return blobs_; }
  bool empty() const { return blobs_.empty(); }
  void clear() { blobs_.clear(); }
  bool operator==(const OpaqueBlobs& other) const {
    return std::equal(
        blobs_.begin(),
        blobs_.end(),
        other.blobs_.begin(),
        other.blobs_.end(),
        folly::IOBufEqualTo{});
  }

 private:
  std::vector<T> blobs_;
};

struct IOBufStringAdapter {
  static folly::IOBuf fromThrift(const std::string& value) {
    return folly::IOBuf(folly::IOBuf::COPY_BUFFER, value);
  }
  static std::string toThrift(const folly::IOBuf& value) {
    return value.to<std::string>();
  }
  template <typename Tag, typename Protocol>
  static uint32_t encode(Protocol& prot, const folly::IOBuf& value) {
    return prot.writeBinary(value);
  }
  template <typename Tag, typename Protocol>
  static void decode(Protocol& prot, folly::IOBuf& value) {
    prot.readBinary(value);
  }
  template <bool ZeroCopy, typename Tag, typename Protocol>
  static uint32_t serializedSize(Protocol& prot, const folly::IOBuf& value) {
    return ZeroCopy ? prot.serializedSizeZCBinary(value)
                    : prot.serializedSizeBinary(value);
  }
};

} // namespace test

namespace detail::pm {

template <typename ExpectedTag>
struct protocol_methods<
    type_class::list<type_class::binary>,
    test::OpaqueBlobs<folly::IOBuf>,
    ExpectedTag> {
  template <typename Protocol>
  static void read(Protocol& protocol, test::OpaqueBlobs<folly::IOBuf>& out) {
    out.clear();
    protocol::TType elemType;
    uint32_t size;
    protocol.readListBegin(elemType, size);
    out.blobs().resize(size);
    for (auto& blob : out.blobs()) {
      protocol.readBinary(blob);
    }
    protocol.readListEnd();
  }

  template <typename Protocol>
  static std::size_t write(
      Protocol& protocol, const test::OpaqueBlobs<folly::IOBuf>& in) {
    std::size_t s =
        protocol.writeListBegin(protocol::T_STRING, in.blobs().size());
    for (const auto& blob : in.blobs()) {
      s += protocol.writeBinary(blob);
    }
    return s + protocol.writeListEnd();
  }

  template <bool ZeroCopy, typename Protocol>
  static std::size_t serializedSize(
      Protocol& protocol, const test::OpaqueBlobs<folly::IOBuf>& in) {
    std::size_t s =
        protocol.serializedSizeListBegin(protocol::T_STRING, in.blobs().size());
    for (const auto& blob : in.blobs()) {
      s += ZeroCopy ? protocol.serializedSizeZCBinary(blob)
                    : protocol.serializedSizeBinary(blob);
    }
    return s + protocol.serializedSizeListEnd();
  }
};

template <typename ExpectedTag>
struct protocol_methods<type_class::integral, test::MyInt, ExpectedTag> {
  template <typename Protocol>
  static void read(Protocol& protocol, test::MyInt& out) {
    protocol.readI32(out.value);
  }

  template <typename Protocol>
  static std::size_t write(Protocol& protocol, const test::MyInt& in) {
    return protocol.writeI32(in.value);
  }

  template <bool, typename Protocol>
  static std::size_t serializedSize(Protocol& protocol, const test::MyInt& in) {
    return protocol.serializedSizeI32(in.value);
  }
};

template <typename ExpectedTag>
struct protocol_methods<type_class::string, test::MyString, ExpectedTag> {
  template <typename Protocol>
  static void read(Protocol& protocol, test::MyString& out) {
    protocol.readString(out.value);
  }

  template <typename Protocol>
  static std::size_t write(Protocol& protocol, const test::MyString& in) {
    return protocol.writeString(in.value);
  }

  template <bool, typename Protocol>
  static std::size_t serializedSize(
      Protocol& protocol, const test::MyString& in) {
    return protocol.serializedSizeString(in.value);
  }
};

} // namespace detail::pm

} // namespace apache::thrift

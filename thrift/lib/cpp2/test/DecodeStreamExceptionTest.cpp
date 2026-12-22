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

#include <folly/io/IOBufQueue.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/GeneratedCodeHelper.h>
#include <thrift/lib/cpp2/async/StreamCallbacks.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/test/gen-cpp2/presult_types.h>

using namespace apache::thrift;

namespace {

// The result of a `stream<i32 throws (1: Exception1 ex1)>` element.
using StreamPResult = ThriftPresult<
    true,
    FieldData<0, type_class::integral, int32_t*>,
    FieldData<1, type_class::structure, cpp2::Exception1>>;

std::unique_ptr<folly::IOBuf> serialize(const StreamPResult& result) {
  folly::IOBufQueue queue;
  CompactProtocolWriter writer;
  writer.setOutput(&queue);
  result.write(&writer);
  return queue.move();
}

std::unique_ptr<folly::IOBuf> resultPayload() {
  int32_t value = 7;
  StreamPResult result;
  result.get<0>().value = &value;
  result.setIsSet(0);
  return serialize(result);
}

std::unique_ptr<folly::IOBuf> exception1Payload(int32_t code) {
  StreamPResult result;
  result.get<1>().ref().code() = code;
  result.setIsSet(1);
  return serialize(result);
}

StreamPayloadMetadata declaredExceptionMetadata() {
  PayloadExceptionMetadata exceptionMetadata;
  exceptionMetadata.declaredException() = PayloadDeclaredExceptionMetadata();
  PayloadExceptionMetadataBase base;
  base.metadata() = std::move(exceptionMetadata);
  PayloadMetadata payloadMetadata;
  payloadMetadata.exceptionMetadata() = std::move(base);
  StreamPayloadMetadata metadata;
  metadata.payloadMetadata() = std::move(payloadMetadata);
  return metadata;
}

folly::exception_wrapper decode(folly::exception_wrapper ew) {
  return detail::ap::
      decode_stream_exception<CompactProtocolReader, StreamPResult, int32_t>(
          std::move(ew));
}

folly::exception_wrapper decodeStreamError(
    std::unique_ptr<folly::IOBuf> payload, StreamPayloadMetadata metadata) {
  return decode(
      folly::make_exception_wrapper<detail::EncodedStreamError>(
          StreamPayload(std::move(payload), std::move(metadata))));
}

} // namespace

TEST(DecodeStreamExceptionTest, declaredExceptionDecodes) {
  auto ew =
      decodeStreamError(exception1Payload(5), declaredExceptionMetadata());

  auto* ex = ew.get_exception<cpp2::Exception1>();
  ASSERT_NE(ex, nullptr);
  EXPECT_EQ(*ex->code(), 5);
}

TEST(DecodeStreamExceptionTest, declaredExceptionHoldingAResultFails) {
  auto ew = decodeStreamError(resultPayload(), declaredExceptionMetadata());

  auto* ex = ew.get_exception<TApplicationException>();
  ASSERT_NE(ex, nullptr);
  EXPECT_STREQ(ex->what(), "Failed to parse declared exception");
}

TEST(DecodeStreamExceptionTest, streamErrorWithoutExceptionMetadataFails) {
  auto ew = decodeStreamError(resultPayload(), StreamPayloadMetadata());

  auto* ex = ew.get_exception<TApplicationException>();
  ASSERT_NE(ex, nullptr);
  EXPECT_STREQ(ex->what(), "Missing payload exception metadata");
}

TEST(DecodeStreamExceptionTest, encodedErrorHoldingAResultFails) {
  auto ew = decode(
      folly::make_exception_wrapper<detail::EncodedError>(resultPayload()));

  EXPECT_TRUE(ew.is_compatible_with<TApplicationException>());
}

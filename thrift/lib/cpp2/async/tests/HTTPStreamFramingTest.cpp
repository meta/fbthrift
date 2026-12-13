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

#include <thrift/lib/cpp2/async/HTTPStreamFraming.h>

#include <string>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

namespace apache::thrift::detail::http_stream {
namespace {

std::string toString(const folly::IOBuf& buf) {
  return buf.to<std::string>();
}

std::unique_ptr<folly::IOBuf> body(std::string_view text) {
  return folly::IOBuf::copyBuffer(text);
}

TEST(HTTPStreamFramingTest, FramesComeOutAsTheyWentIn) {
  StreamPayloadMetadata metadata;
  metadata.otherMetadata().ensure()["k"] = "v";
  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  queue.append(encodeFrame(FrameType::FIRST_RESPONSE, body("first")));
  queue.append(encodePayloadFrame(
      FrameType::PAYLOAD, StreamPayload(body("item"), std::move(metadata))));
  queue.append(encodeFrame(FrameType::COMPLETE));

  auto first = popFrame(queue);
  ASSERT_TRUE(first);
  EXPECT_EQ(first->type, FrameType::FIRST_RESPONSE);
  EXPECT_EQ(toString(*first->body), "first");

  auto payloadFrame = popFrame(queue);
  ASSERT_TRUE(payloadFrame);
  EXPECT_EQ(payloadFrame->type, FrameType::PAYLOAD);
  auto payload = decodePayload(std::move(payloadFrame->body));
  EXPECT_EQ(toString(*payload.payload), "item");
  EXPECT_EQ(payload.metadata.otherMetadata()->at("k"), "v");

  auto complete = popFrame(queue);
  ASSERT_TRUE(complete);
  EXPECT_EQ(complete->type, FrameType::COMPLETE);
  EXPECT_TRUE(complete->body->empty());
  EXPECT_FALSE(popFrame(queue));
}

// Not in a buffer of the writer's 16 KB default growth.
TEST(HTTPStreamFramingTest, HeaderAndMetadataShareOneSmallBuffer) {
  StreamPayloadMetadata metadata;
  metadata.otherMetadata().ensure()["k"] = "v";

  auto frame = encodePayloadFrame(
      FrameType::PAYLOAD, StreamPayload(body("item"), std::move(metadata)));

  EXPECT_EQ(frame->countChainElements(), 2);
  EXPECT_LT(frame->capacity(), 1024);
}

TEST(HTTPStreamFramingTest, IncompleteFrameWaitsForTheRest) {
  auto frame = encodeFrame(FrameType::FIRST_RESPONSE, body("response"));
  frame->coalesce();
  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  for (size_t i = 0; i < frame->length(); ++i) {
    EXPECT_FALSE(popFrame(queue)) << i;
    queue.append(folly::IOBuf::copyBuffer(frame->data() + i, 1));
  }
  auto popped = popFrame(queue);
  ASSERT_TRUE(popped);
  EXPECT_EQ(popped->type, FrameType::FIRST_RESPONSE);
  EXPECT_EQ(toString(*popped->body), "response");
}

TEST(HTTPStreamFramingTest, EmptyFrameIsCorrupt) {
  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  queue.append(folly::IOBuf::copyBuffer(std::string(4, '\0')));
  EXPECT_THROW(popFrame(queue), transport::TTransportException);
}

TEST(HTTPStreamFramingTest, BodyTooLargeForTheLengthThrows) {
  // 4 GiB of body, all of it the same 1 MiB buffer.
  static const std::string kMiB(1 << 20, 'x');
  auto body = folly::IOBuf::wrapBuffer(kMiB.data(), kMiB.size());
  for (int i = 1; i < 4096; ++i) {
    body->appendToChain(folly::IOBuf::wrapBuffer(kMiB.data(), kMiB.size()));
  }
  EXPECT_THROW(
      encodeFrame(FrameType::PAYLOAD, std::move(body)),
      transport::TTransportException);
}

TEST(HTTPStreamFramingTest, Headers) {
  HeadersPayloadContent headers;
  headers.otherMetadata().ensure()["item"] = "1";
  folly::IOBufQueue queue{folly::IOBufQueue::cacheChainLength()};
  queue.append(encodeHeadersFrame(headers));
  auto frame = popFrame(queue);
  ASSERT_TRUE(frame);
  EXPECT_EQ(frame->type, FrameType::HEADERS);
  EXPECT_EQ(decodeHeaders(*frame->body).otherMetadata()->at("item"), "1");
}

TEST(HTTPStreamFramingTest, TruncatedPayloadMetadataThrows) {
  StreamPayloadMetadata metadata;
  metadata.otherMetadata().ensure()["key"] = "value";
  auto body = CompactSerializer::serialize<folly::IOBufQueue>(metadata).move();
  body->coalesce();
  body->trimEnd(3);
  EXPECT_ANY_THROW(decodePayload(std::move(body)));
  EXPECT_ANY_THROW(decodePayload(folly::IOBuf::create(0)));
}

} // namespace
} // namespace apache::thrift::detail::http_stream

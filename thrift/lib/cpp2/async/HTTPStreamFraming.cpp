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

#include <limits>

#include <folly/Utility.h>
#include <folly/io/Cursor.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

namespace apache::thrift::detail::http_stream {

namespace {

constexpr size_t kHeaderSize = sizeof(uint32_t) + 1;

uint32_t frameLength(size_t bodyLength) {
  if (bodyLength >= std::numeric_limits<uint32_t>::max()) {
    throw transport::TTransportException(
        transport::TTransportException::INVALID_FRAME_SIZE,
        "Stream frame too large");
  }
  return static_cast<uint32_t>(1 + bodyLength);
}

// Sized for header and metadata: the writer's default growth is 16 KB.
template <typename Metadata>
std::unique_ptr<folly::IOBuf> encodeMetadataFrame(
    FrameType type,
    const Metadata& metadata,
    std::unique_ptr<folly::IOBuf> payload = nullptr) {
  folly::IOBufQueue queue;
  CompactProtocolWriter writer;
  folly::io::QueueAppender appender(
      &queue, kHeaderSize + metadata.serializedSize(&writer));
  appender.writeBE<uint32_t>(0);
  appender.write(folly::to_underlying(type));
  writer.setOutput(std::move(appender));
  metadata.write(&writer);
  queue.append(std::move(payload));
  auto frame = queue.move();
  folly::io::RWPrivateCursor(frame.get())
      .writeBE(frameLength(frame->computeChainDataLength() - kHeaderSize));
  return frame;
}

} // namespace

std::unique_ptr<folly::IOBuf> encodeFrame(
    FrameType type, std::unique_ptr<folly::IOBuf> body) {
  const uint32_t length =
      frameLength(body ? body->computeChainDataLength() : 0);
  auto frame = folly::IOBuf::create(kHeaderSize);
  folly::io::Appender appender(frame.get(), 0);
  appender.writeBE<uint32_t>(length);
  appender.write(folly::to_underlying(type));
  if (body) {
    frame->appendToChain(std::move(body));
  }
  return frame;
}

std::unique_ptr<folly::IOBuf> encodePayloadFrame(
    FrameType type, StreamPayload&& payload) {
  return encodeMetadataFrame(
      type, payload.metadata, std::move(payload.payload));
}

std::unique_ptr<folly::IOBuf> encodeHeadersFrame(
    const HeadersPayloadContent& headers) {
  return encodeMetadataFrame(FrameType::HEADERS, headers);
}

std::optional<Frame> popFrame(folly::IOBufQueue& queue) {
  if (queue.chainLength() < sizeof(uint32_t)) {
    return std::nullopt;
  }
  const auto length = folly::io::Cursor(queue.front()).readBE<uint32_t>();
  if (length == 0) {
    throw transport::TTransportException(
        transport::TTransportException::CORRUPTED_DATA, "Empty stream frame");
  }
  if (queue.chainLength() - sizeof(uint32_t) < length) {
    return std::nullopt;
  }
  queue.trimStart(sizeof(uint32_t));
  const auto type = folly::io::Cursor(queue.front()).read<uint8_t>();
  queue.trimStart(1);
  auto body = length > 1 ? queue.split(length - 1) : folly::IOBuf::create(0);
  return Frame{static_cast<FrameType>(type), std::move(body)};
}

HeadersPayloadContent decodeHeaders(const folly::IOBuf& body) {
  return CompactSerializer::deserialize<HeadersPayloadContent>(&body);
}

StreamPayload decodePayload(std::unique_ptr<folly::IOBuf> body) {
  folly::io::Cursor cursor(body.get());
  // A compact struct ends with its stop field: the payload follows.
  auto metadata = CompactSerializer::deserialize<StreamPayloadMetadata>(cursor);
  std::unique_ptr<folly::IOBuf> payload;
  cursor.clone(payload, cursor.totalLength());
  return StreamPayload(std::move(payload), std::move(metadata));
}

} // namespace apache::thrift::detail::http_stream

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
#include <thrift/lib/cpp2/protocol/Serializer.h>

namespace apache::thrift::detail::http_stream {

std::unique_ptr<folly::IOBuf> encodeFrame(
    FrameType type, std::unique_ptr<folly::IOBuf> body) {
  const size_t bodyLength = body ? body->computeChainDataLength() : 0;
  if (bodyLength >= std::numeric_limits<uint32_t>::max()) {
    throw transport::TTransportException(
        transport::TTransportException::INVALID_FRAME_SIZE,
        "Stream frame too large");
  }
  auto frame = folly::IOBuf::create(sizeof(uint32_t) + 1);
  folly::io::Appender appender(frame.get(), 0);
  appender.writeBE<uint32_t>(static_cast<uint32_t>(1 + bodyLength));
  appender.write(folly::to_underlying(type));
  if (body) {
    frame->appendToChain(std::move(body));
  }
  return frame;
}

std::unique_ptr<folly::IOBuf> encodePayloadFrame(
    FrameType type, StreamPayload&& payload) {
  folly::IOBufQueue body;
  CompactSerializer::serialize(payload.metadata, &body);
  body.append(std::move(payload.payload));
  return encodeFrame(type, body.move());
}

std::unique_ptr<folly::IOBuf> encodeHeadersFrame(
    const HeadersPayloadContent& headers) {
  return encodeFrame(
      FrameType::HEADERS,
      CompactSerializer::serialize<folly::IOBufQueue>(headers).move());
}

std::unique_ptr<folly::IOBuf> encodeRequestFrame(
    uint32_t credits, std::unique_ptr<folly::IOBuf> request) {
  auto body = folly::IOBuf::create(sizeof(uint32_t));
  folly::io::Appender(body.get(), 0).writeBE<uint32_t>(credits);
  if (request) {
    body->appendToChain(std::move(request));
  }
  return encodeFrame(FrameType::REQUEST, std::move(body));
}

std::unique_ptr<folly::IOBuf> encodeRequestNFrame(uint32_t credits) {
  auto body = folly::IOBuf::create(sizeof(uint32_t));
  folly::io::Appender(body.get(), 0).writeBE<uint32_t>(credits);
  return encodeFrame(FrameType::REQUEST_N, std::move(body));
}

std::optional<FrameHeader> peekFrameHeader(const folly::IOBufQueue& queue) {
  if (queue.chainLength() < sizeof(uint32_t) + 1) {
    return std::nullopt;
  }
  folly::io::Cursor cursor(queue.front());
  const auto length = cursor.readBE<uint32_t>();
  return FrameHeader{static_cast<FrameType>(cursor.read<uint8_t>()), length};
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

StreamRequest decodeRequest(std::unique_ptr<folly::IOBuf> body) {
  folly::io::Cursor cursor(body.get());
  uint32_t credits = 0;
  if (!cursor.tryReadBE(credits) || credits == 0) {
    throw transport::TTransportException(
        transport::TTransportException::CORRUPTED_DATA, "Bad REQUEST frame");
  }
  std::unique_ptr<folly::IOBuf> request;
  cursor.clone(request, cursor.totalLength());
  return {credits, std::move(request)};
}

uint32_t decodeRequestN(const folly::IOBuf& body) {
  if (body.computeChainDataLength() != sizeof(uint32_t)) {
    throw transport::TTransportException(
        transport::TTransportException::CORRUPTED_DATA, "Bad REQUEST_N frame");
  }
  return folly::io::Cursor(&body).readBE<uint32_t>();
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

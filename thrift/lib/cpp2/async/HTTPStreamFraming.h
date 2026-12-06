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

#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>

#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <thrift/lib/cpp2/async/StreamPayload.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

// Server streams over HTTP/2. The client sends the request as a single request
// is, with `rpckind: 4` (SINGLE_REQUEST_STREAMING_RESPONSE). A server that
// streams answers with the `thrift-stream: 1` response header and a body of
// frames; any other answer is a single response, as for a request-response
// call. The response ends after a COMPLETE, ERROR or RPC_ERROR frame. HTTP/2
// flow control holds the server back while the client does not read, and the
// client cancels by resetting the HTTP/2 stream.
//
// A frame is a 4-byte big-endian length, a 1-byte type and a body; the length
// counts the type and the body.
//   FIRST_RESPONSE: the first response, enveloped as a single response is.
//   PAYLOAD, ERROR: a compact StreamPayloadMetadata, then the payload.
//   COMPLETE: empty.
//   RPC_ERROR: a compact StreamRpcError.
//   HEADERS: a compact HeadersPayloadContent, an unordered stream header.
namespace apache::thrift::detail::http_stream {

inline constexpr std::string_view kHeader = "thrift-stream";
inline constexpr std::string_view kVersion = "1";

enum class FrameType : uint8_t {
  FIRST_RESPONSE = 1,
  PAYLOAD = 2,
  COMPLETE = 3,
  ERROR = 4,
  RPC_ERROR = 5,
  HEADERS = 6,
};

struct Frame {
  FrameType type;
  // Never null.
  std::unique_ptr<folly::IOBuf> body;
};

// Throws if the body does not fit the 4-byte length.
std::unique_ptr<folly::IOBuf> encodeFrame(
    FrameType type, std::unique_ptr<folly::IOBuf> body = nullptr);

// A PAYLOAD or ERROR frame.
std::unique_ptr<folly::IOBuf> encodePayloadFrame(
    FrameType type, StreamPayload&& payload);

std::unique_ptr<folly::IOBuf> encodeHeadersFrame(
    const HeadersPayloadContent& headers);

// Removes the first frame from `queue`, which must cache its chain length.
// Returns nullopt while the frame is incomplete.
std::optional<Frame> popFrame(folly::IOBufQueue& queue);

HeadersPayloadContent decodeHeaders(const folly::IOBuf& body);

// Decodes the body of a PAYLOAD or ERROR frame.
StreamPayload decodePayload(std::unique_ptr<folly::IOBuf> body);

} // namespace apache::thrift::detail::http_stream

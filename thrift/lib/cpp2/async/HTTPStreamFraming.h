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

// Server streams over HTTP/2. The client sends the request with
// `rpckind: 4` (SINGLE_REQUEST_STREAMING_RESPONSE), and its request body is
// frames: a REQUEST frame, then a REQUEST_N frame for each grant of credits
// after the first response. It ends the body once the stream has ended. A
// server that streams answers with the `thrift-stream: 1` response header and
// a body of frames; any other answer is a single response, as for a
// request-response call. The response ends after a COMPLETE, ERROR or
// RPC_ERROR frame. The client cancels by resetting the HTTP/2 stream.
//
// Credits, as on Rocket: the REQUEST frame's credits let the server send that
// many responses, the first response included, and each REQUEST_N grants
// more.
//
// A frame is a 4-byte big-endian length, a 1-byte type and a body; the length
// counts the type and the body.
//   FIRST_RESPONSE: the first response, enveloped as a single response is.
//   PAYLOAD, ERROR: a compact StreamPayloadMetadata, then the payload.
//   COMPLETE: empty.
//   RPC_ERROR: a compact StreamRpcError.
//   HEADERS: a compact HeadersPayloadContent, an unordered stream header.
//   REQUEST (client): a 4-byte big-endian number of credits, at least 1, then
//     the request, enveloped as a single request is.
//   REQUEST_N (client): a 4-byte big-endian number of credits.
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
  REQUEST = 7,
  REQUEST_N = 8,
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

std::unique_ptr<folly::IOBuf> encodeRequestFrame(
    uint32_t credits, std::unique_ptr<folly::IOBuf> request);

std::unique_ptr<folly::IOBuf> encodeRequestNFrame(uint32_t credits);

struct FrameHeader {
  FrameType type;
  // Counts the type and the body.
  uint32_t length;
};

// The first frame's type and length, once they have arrived: a receiver can
// reject a frame before its body arrives.
std::optional<FrameHeader> peekFrameHeader(const folly::IOBufQueue& queue);

// Removes the first frame from `queue`, which must cache its chain length.
// Returns nullopt while the frame is incomplete.
std::optional<Frame> popFrame(folly::IOBufQueue& queue);

struct StreamRequest {
  uint32_t credits;
  std::unique_ptr<folly::IOBuf> request;
};

// Throws if the body is shorter than the credits, or the credits are 0.
StreamRequest decodeRequest(std::unique_ptr<folly::IOBuf> body);

uint32_t decodeRequestN(const folly::IOBuf& body);

HeadersPayloadContent decodeHeaders(const folly::IOBuf& body);

// Decodes the body of a PAYLOAD or ERROR frame.
StreamPayload decodePayload(std::unique_ptr<folly::IOBuf> body);

} // namespace apache::thrift::detail::http_stream

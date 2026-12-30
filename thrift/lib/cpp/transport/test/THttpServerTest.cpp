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

#include <thrift/lib/cpp/transport/THttpServer.h>

#include <array>
#include <cstdint>
#include <memory>
#include <string>

#include <gtest/gtest.h>

#include <thrift/lib/cpp/transport/TBufferTransports.h>
#include <thrift/lib/cpp/transport/TTransportException.h>

using apache::thrift::transport::THttpServer;
using apache::thrift::transport::TMemoryBuffer;
using apache::thrift::transport::TTransportException;

namespace {

constexpr size_t kMaxReadCalls = 8;

// Drives THttpServer over a request the way the fuzzer does and returns the
// body it hands back.
std::string readRequest(const std::string& request) {
  auto input = std::make_shared<TMemoryBuffer>();
  input->write(
      reinterpret_cast<const uint8_t*>(request.data()),
      static_cast<uint32_t>(request.size()));
  THttpServer server(input);

  std::string body;
  std::array<uint8_t, 256> buf{};
  for (size_t i = 0; i < kMaxReadCalls; ++i) {
    uint32_t got = server.read(buf.data(), static_cast<uint32_t>(buf.size()));
    if (got == 0) {
      break;
    }
    body.append(reinterpret_cast<const char*>(buf.data()), got);
  }
  server.readEnd();
  return body;
}

std::string chunkedRequest(const std::string& chunkSize) {
  return "POST /thrift HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n" +
      chunkSize + "\r\nhello\r\n0\r\n\r\n";
}

} // namespace

TEST(THttpServerTest, chunk_size_must_be_hex_digits) {
  // Signed, whitespace-prefixed, 0x-prefixed, trailing junk, non-numeric, and
  // 2^32, which does not fit the uint32_t the size is read into.
  for (const auto* chunkSize :
       {"-1", "+5", " 5", "0x5", "5junk", "zz", "100000000"}) {
    std::string message;
    try {
      readRequest(chunkedRequest(chunkSize));
    } catch (const TTransportException& ex) {
      message = ex.what();
    }
    EXPECT_NE(message.find("Invalid HTTP chunk size"), std::string::npos)
        << "chunk-size \"" << chunkSize << "\" was not rejected, got \""
        << message << '"';
  }
}

TEST(THttpServerTest, reads_chunked_body) {
  EXPECT_EQ(
      readRequest(
          "POST /thrift HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"
          "5\r\nhello\r\n3;ext=1\r\n it\r\n0\r\n\r\n"),
      "hello it");
}

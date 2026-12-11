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

#include <stdexcept>

#include <folly/compression/Compression.h>
#include <folly/lang/Exception.h>
#include <thrift/lib/cpp2/IOBufChain.h>

namespace apache::thrift::rocket {

/**
 * Holds a custom compressor implementation for a single connection.
 *
 * Implementations must be thread-safe: compressBuffer() and uncompressBuffer()
 * may be called concurrently from multiple threads, including concurrently
 * with each other, for requests and responses in flight on the same
 * connection.
 */
struct CustomCompressor {
  virtual ~CustomCompressor() = default;

  /**
   * Like `folly::compression::Codec::compress()`: `buffer` is only read and
   * stays owned by the caller, so it is intact afterwards, even if this
   * throws. The compressor must not retain `buffer` or a raw pointer into its
   * memory once this returns; the result may share its data only through a
   * refcounted clone.
   */
  virtual std::unique_ptr<folly::IOBuf> compressBuffer(
      const folly::IOBuf* buffer) = 0;

  // Like `compressBuffer()`: `buffer` is only read and stays with the caller.
  virtual std::unique_ptr<folly::IOBuf> uncompressBuffer(
      const folly::IOBuf* buffer) = 0;

  virtual IOBufChain uncompressBuffer(const IOBufChain&) {
    folly::throw_exception<std::runtime_error>(
        "Custom compressor does not support IOBufChain input");
  }
};

} // namespace apache::thrift::rocket

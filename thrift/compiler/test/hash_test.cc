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

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <thrift/compiler/detail/hash.h>

namespace apache::thrift::compiler::detail {
namespace {

template <std::size_t N>
std::string to_hex(const std::array<std::uint8_t, N>& digest) {
  std::string hex;
  for (std::uint8_t byte : digest) {
    hex += fmt::format("{:02x}", byte);
  }
  return hex;
}

// Test vectors from NIST's SHA-256 examples (FIPS 180-4 example values).
TEST(HashTest, Sha256) {
  EXPECT_EQ(
      to_hex(sha256("")),
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  EXPECT_EQ(
      to_hex(sha256("abc")),
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  EXPECT_EQ(
      to_hex(sha256(std::string(1000000, 'a'))),
      "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}

// Padding boundaries: 55 bytes leave room for the 0x80 byte and the 8-byte
// length in one block, 56 and 63 need a second block, and 64 fills a block.
// Expected values are from GNU coreutils `sha256sum` and `md5sum`.
TEST(HashTest, PaddingBoundaries) {
  EXPECT_EQ(
      to_hex(sha256(std::string(55, 'a'))),
      "9f4390f8d30c2dd92ec9f095b65e2b9ae9b0a925a5258e241c9f1e910f734318");
  EXPECT_EQ(
      to_hex(sha256(std::string(56, 'a'))),
      "b35439a4ac6f0948b6d6f9e3c6af0f5f590ce20f1bde7090ef7970686ec6738a");
  EXPECT_EQ(
      to_hex(sha256(std::string(63, 'a'))),
      "7d3e74a05d7db15bce4ad9ec0658ea98e3f06eeecf16b4c6fff2da457ddc2f34");
  EXPECT_EQ(
      to_hex(sha256(std::string(64, 'a'))),
      "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb");
  EXPECT_EQ(
      to_hex(md5(std::string(55, 'a'))), "ef1772b6dff9a122358552954ad0df65");
  EXPECT_EQ(
      to_hex(md5(std::string(56, 'a'))), "3b0c8ac703f828b04c6c197006d17218");
  EXPECT_EQ(
      to_hex(md5(std::string(63, 'a'))), "b06521f39153d618550606be297466d5");
  EXPECT_EQ(
      to_hex(md5(std::string(64, 'a'))), "014842d480b571495a4a0363793f7367");
}

// Test vectors from RFC 1321, appendix A.5.
TEST(HashTest, Md5) {
  EXPECT_EQ(to_hex(md5("")), "d41d8cd98f00b204e9800998ecf8427e");
  EXPECT_EQ(to_hex(md5("abc")), "900150983cd24fb0d6963f7d28e17f72");
  EXPECT_EQ(
      to_hex(
          md5("1234567890123456789012345678901234567890"
              "1234567890123456789012345678901234567890")),
      "57edf4a22be3c955ac49da2e2107b67a");
}

} // namespace
} // namespace apache::thrift::compiler::detail

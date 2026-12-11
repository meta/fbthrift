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

#include <array>
#include <cstdint>
#include <string_view>

// SHA-256 (FIPS 180-4) and MD5 (RFC 1321) digests that the compiler uses to
// derive stable identifiers and checksums for generated code. They are not
// meant for security: the implementations make no attempt to be constant time
// or to resist side channels.
namespace apache::thrift::compiler::detail {

std::array<std::uint8_t, 32> sha256(std::string_view data);

std::array<std::uint8_t, 16> md5(std::string_view data);

} // namespace apache::thrift::compiler::detail

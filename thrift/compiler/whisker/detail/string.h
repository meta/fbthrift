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

#include <thrift/common/detail/string.h>

#include <cstdint>
#include <cstring>
#include <string_view>

// This file contains string-related helper functions commonly used throughout
// Whisker's different layers: lexing, parsing, and evaluator.
namespace whisker::detail {

inline bool is_newline(char c) {
  return c == '\r' || c == '\n' || c == '\f';
}
bool is_whitespace(char c);
bool is_letter(char c);
bool is_digit(char c);

inline bool equal_names(std::string_view a, std::string_view b) noexcept {
  const std::size_t n = a.size();
  if (n != b.size()) {
    return false;
  }
  if (n == 0) {
    return true;
  }
  if (a[0] != b[0]) {
    return false;
  }
  if (n <= 8) {
    if (n >= 4) {
      std::uint32_t a1, b1, a2, b2;
      std::memcpy(&a1, a.data(), 4);
      std::memcpy(&b1, b.data(), 4);
      std::memcpy(&a2, a.data() + n - 4, 4);
      std::memcpy(&b2, b.data() + n - 4, 4);
      return a1 == b1 && a2 == b2;
    }
    return n == 1 || (a[1] == b[1] && a[n - 1] == b[n - 1]);
  }
  return std::memcmp(a.data(), b.data(), n) == 0;
}

using apache::thrift::detail::escape;

} // namespace whisker::detail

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

#include "thrift/compiler/test/parser_test_helpers.h"

#include <algorithm>
#include <cstddef>
#include <fstream>
#include <limits>
#include <string_view>
#include <utility>
#include <vector>
#include <glog/logging.h>
#include <thrift/compiler/ast/t_program_bundle.h>
#include <thrift/compiler/test/temp_dir.h>

namespace apache::thrift::compiler {

namespace {

size_t indentation(std::string_view line) {
  return std::min(line.find_first_not_of(" \t"), line.size());
}

// Removes the first line if it is blank, blanks out the last line if it is
// blank, and removes the common indentation of the non-blank lines from every
// line. Blank lines shorter than that indentation become empty.
std::string strip_left_margin(std::string_view source) {
  std::vector<std::string_view> lines;
  for (size_t begin = 0;;) {
    const size_t end = source.find('\n', begin);
    lines.push_back(source.substr(begin, end - begin));
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
  }
  auto is_blank = [](std::string_view line) {
    return indentation(line) == line.size();
  };
  if (is_blank(lines.back())) {
    lines.back() = {};
  }
  if (is_blank(lines.front())) {
    lines.erase(lines.begin());
  }

  size_t indent = std::numeric_limits<size_t>::max();
  size_t max_blank_size = 0;
  for (std::string_view line : lines) {
    if (is_blank(line)) {
      max_blank_size = std::max(max_blank_size, line.size());
    } else {
      indent = std::min(indent, indentation(line));
    }
  }
  if (indent == std::numeric_limits<size_t>::max()) {
    indent = max_blank_size;
  }

  std::string result;
  for (size_t i = 0; i < lines.size(); ++i) {
    if (i != 0) {
      result += '\n';
    }
    if (lines[i].size() >= indent) {
      result += lines[i].substr(indent);
    }
  }
  return result;
}

} // namespace

std::shared_ptr<t_program> dedent_and_parse_to_program(
    source_manager& sm,
    std::string source,
    const parsing_params& params,
    sema_params sparams) {
  auto dir = std::make_shared<const test::temp_dir>();
  const auto path = (dir->path() / "test.thrift").string();
  std::ofstream(path) << strip_left_margin(source);
  diagnostics_engine diags = diagnostics_engine::ignore_all(sm);
  std::shared_ptr<t_program_bundle> bundle =
      parse_ast(sm, diags, path, params, &sparams);
  return {bundle->root_program(), [bundle, dir](auto) {}};
}

} // namespace apache::thrift::compiler

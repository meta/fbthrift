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

#include <cstdint>
#include <cstdio>
#include <string>

#include <folly/FileUtil.h>
#include <folly/init/Init.h>
#include <folly/io/IOBuf.h>
#include <folly/portability/GFlags.h>
#include <thrift/lib/cpp2/protocol/SimpleJSONProtocol.h>

DEFINE_string(input, "", "Input file; if empty, read from stdin");
DEFINE_uint64(reps, 1, "Number of times to parse the input in a loop");

namespace {

struct cli_options {
  std::string input;
  uint64_t reps;
};

static std::string read_input(cli_options const& opts) {
  std::string str;
  opts.input.empty() //
      ? folly::readFile(STDIN_FILENO, str)
      : folly::readFile(opts.input.c_str(), str);
  auto const pos = str.find_last_not_of(" \n\r\t");
  str.erase(pos + 1);
  return str;
}

static void do_skip(folly::io::Cursor cur) {
  apache::thrift::SimpleJSONProtocolReader reader;
  reader.setInput(cur);
  while (!reader.getCursor().isAtEnd()) {
    reader.skip(apache::thrift::protocol::TType::T_STRUCT);
  }
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  if (argc > 1) {
    fprintf(stderr, "unexpected positional argument: %s\n", argv[1]);
    return 1;
  }

  cli_options const opts{FLAGS_input, FLAGS_reps};
  auto const in = read_input(opts);

  folly::IOBuf const buf(folly::IOBuf::WRAP_BUFFER, folly::StringPiece(in));
  folly::io::Cursor const cur{&buf};

  for (uint64_t i = 0; i < opts.reps; ++i) {
    do_skip(cur);
  }

  return 0;
}

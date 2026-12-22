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

// Writes the `schema` suite: for each type of `if/type_system_fixture.thrift`,
// and for all of them, the type system C++ builds for it. Each language must
// return the same bytes for the types it generates.

#include <folly/init/Init.h>
#include <thrift/conformance/cpp2/SchemaRunner.h>
#include <thrift/conformance/data/TestGenerator.h>
#include <thrift/conformance/if/gen-cpp2/test_suite_types.h>

namespace {

using namespace apache::thrift::conformance;

TestCase makeCase(std::string name, std::vector<std::string> uris) {
  SchemaTestCase schemaCase;
  schemaCase.request()->uris() = std::move(uris);
  schemaCase.response() = runSchemaRequest(*schemaCase.request());
  TestCase testCase;
  testCase.name() = std::move(name);
  testCase.test()->schema_ref() = std::move(schemaCase);
  return testCase;
}

TestSuite createSchemaSuite() {
  constexpr std::string_view kPackage =
      "facebook.com/thrift/conformance/fixture/";
  Test test;
  test.name() = "Schema";
  std::vector<std::string> all;
  for (std::string_view name :
       {"Color",
        "Everything",
        "Failure",
        "NestedAnnotations",
        "Note",
        "Point",
        "RecordDefaults",
        "Renamed",
        "RenamedKind",
        "Shape"}) {
    auto uri = std::string(kPackage) + std::string(name);
    all.push_back(uri);
    test.testCases()->push_back(makeCase(std::string(name), {std::move(uri)}));
  }
  test.testCases()->push_back(makeCase("all", std::move(all)));
  TestSuite suite;
  suite.name() = "SchemaTest";
  suite.tests()->push_back(std::move(test));
  return suite;
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  data::serializeToFile<apache::thrift::BinaryProtocolWriter>(
      createSchemaSuite(), stdout);
}

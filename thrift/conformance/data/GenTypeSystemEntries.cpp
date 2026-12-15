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

// Writes the compact `SerializableTypeSystem` that C++ builds for the types in
// `if/type_system_fixture.thrift`. Other languages' converters must produce
// the same bytes. Source info is left out: its locator names the file C++
// was built from, which other languages don't share.

#include <folly/init/Init.h>
#include <thrift/conformance/data/TestGenerator.h>
#include <thrift/conformance/if/gen-cpp2/type_system_fixture_types.h> // @manual
#include <thrift/lib/cpp2/dynamic/SerializableTypeSystemBuilder.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/runtime/SchemaRegistry.h>

namespace {

using apache::thrift::SchemaRegistry;
using apache::thrift::type_system::SerializableTypeSystemBuilder;
namespace fixture = apache::thrift::conformance::fixture;

template <typename... T>
void addDefinitions(SerializableTypeSystemBuilder& builder) {
  const auto& registry = SchemaRegistry::get();
  (builder.addDefinition(registry.getTypeSystemDefinitionRef<T>().uri()), ...);
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  auto builder =
      SerializableTypeSystemBuilder::withoutSourceInfo(SchemaRegistry::get());
  addDefinitions<
      fixture::Color,
      fixture::Everything,
      fixture::Failure,
      fixture::Note,
      fixture::Point,
      fixture::Shape>(builder);
  apache::thrift::conformance::data::serializeToFile<
      apache::thrift::CompactProtocolWriter>(
      *std::move(builder).build(), stdout);
}

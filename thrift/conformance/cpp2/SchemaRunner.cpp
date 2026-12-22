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

#include <thrift/conformance/cpp2/SchemaRunner.h>

#include <thrift/conformance/if/gen-cpp2/type_system_fixture_types.h>
#include <thrift/lib/cpp2/dynamic/SerializableTypeSystemBuilder.h>
#include <thrift/lib/cpp2/dynamic/TypeSystemDigest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/runtime/SchemaRegistry.h>

namespace apache::thrift::conformance {
namespace {

// Generated types register with `SchemaRegistry` from their generated code;
// naming the fixture's types keeps the linker from dropping that code.
template <typename... T>
void requireRegistered() {
  (SchemaRegistry::get().getTypeSystemDefinitionRef<T>(), ...);
}

std::string digestBytes(const type_system::TypeSystemDigest& digest) {
  return std::string(
      reinterpret_cast<const char*>(digest.data()), digest.size());
}

} // namespace

SchemaResponse runSchemaRequest(const SchemaRequest& request) {
  requireRegistered<
      fixture::Color,
      fixture::Everything,
      fixture::Failure,
      fixture::NestedAnnotations,
      fixture::Note,
      fixture::Point,
      fixture::RecordDefaults,
      fixture::Shape>();
  auto builder = type_system::SerializableTypeSystemBuilder::withoutSourceInfo(
      SchemaRegistry::get());
  for (const auto& uri : *request.uris()) {
    builder.addDefinition(uri);
  }
  const auto typeSystem = *std::move(builder).build();
  SchemaResponse response;
  response.typeSystem() = CompactSerializer::serialize<std::string>(typeSystem);
  response.digest() = digestBytes(type_system::TypeSystemHasher{}(typeSystem));
  response.structuralDigest() = digestBytes(
      type_system::TypeSystemHasher{
          .mode = type_system::DigestMode::Structural}(typeSystem));
  return response;
}

} // namespace apache::thrift::conformance

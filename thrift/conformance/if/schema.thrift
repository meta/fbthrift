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

namespace cpp2 apache.thrift.conformance
namespace go thrift.conformance.schema
namespace php apache_thrift
namespace py thrift.conformance.schema
namespace py.asyncio thrift_asyncio.conformance.schema
namespace py3 thrift.conformance
namespace java.swift org.apache.thrift.conformance
namespace csharp Apache.Thrift.Conformance.Schema

package "facebook.com/thrift/conformance/schema"

// Asks a server for the definitions of generated types it links in, as the
// type system it would ship them in. The types are those of
// `type_system_fixture.thrift`; a server answers for the ones it links in.
struct SchemaRequest {
  // The URIs of the types to define. Their dependencies are defined too.
  1: list<string> uris;
}

struct SchemaResponse {
  // The compact-encoded `thrift/lib/thrift/type_system.thrift`
  // `SerializableTypeSystem`, without source information: its locator names
  // the file a language was built from, which languages don't share.
  1: binary typeSystem;
  // That type system's SHA-256 digests (C++ `TypeSystemHasher`): of the full
  // definitions, and structural, which excludes annotations and custom
  // defaults.
  2: binary digest;
  3: binary structuralDigest;
}

struct SchemaTestCase {
  1: SchemaRequest request;
  2: SchemaResponse response;
}

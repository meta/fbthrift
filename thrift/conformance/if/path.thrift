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
namespace go thrift.conformance.path
namespace php apache_thrift
namespace py thrift.conformance.path
namespace py.asyncio thrift_asyncio.conformance.path
namespace py3 thrift.conformance
namespace java.swift org.apache.thrift.conformance
namespace csharp Apache.Thrift.Conformance.Path

package "facebook.com/thrift/conformance/path"

// Type systems, types and values are compact-encoded
// `thrift/lib/thrift/type_system.thrift` structs, since not every language
// generates that library.

// One step of a path, as `PathBuilder` takes it.
union PathStep {
  1: string fieldName;
  2: i16 fieldId;
  3: i64 listIndex;
  // A `SerializableRecord` of the element type.
  4: binary setElement;
  // A `SerializableRecord` of the key type.
  5: binary mapKey;
  6: binary mapValue;
  // A `TypeId`.
  7: binary anyType;
}

struct PathRequest {
  // A `SerializableTypeSystem` defining every type the path refers to.
  1: binary typeSystem;
  // The `TypeId` of the root.
  2: binary rootType;
  // Applied in order when `parse` is unset.
  3: list<PathStep> steps;
  // Parsed with `PathBuilder::fromString` when set.
  4: optional string parse;
  // A `SerializableRecord` of the root type to follow the steps through
  // (`DynamicConstRef::traverse`). Used only when `parse` is unset.
  5: optional binary value;
  // A `StandardProtocol` (`thrift/lib/thrift/standard.thrift`) to store the
  // selected value in an `any` with (`Any::store`). Used only with `value` or
  // `valueAny`, and only when `selected` is set.
  6: optional i32 storeAs;
  // The root value as a compact `AnyStruct` (`Any::load` of the root type),
  // followed in place of `value`. It can hold what a record can't, such as an
  // `any` field.
  7: optional binary valueAny;
}

enum PathError {
  NONE = 0,
  // `InvalidPathAccessError`: a step doesn't apply to the current type, or the
  // string doesn't parse.
  INVALID_PATH_ACCESS = 1,
  // `InvalidTypeError`: a type id or URI doesn't resolve.
  INVALID_TYPE = 2,
  // A key or value record no Thrift value can hold (empty, NaN, -0.0, text
  // that isn't UTF-8, a repeated set element or map key), or a value record
  // that doesn't fit the root type.
  INVALID_RECORD = 3,
}

struct PathResponse {
  // The printed path; empty on error.
  1: string path;
  // The parsed steps, fields by id; empty unless `parse` was set.
  2: list<PathStep> steps;
  3: PathError error;
  // The `SerializableRecord` of the value the path selects in `value` or
  // `valueAny`; unset when neither is set, the path selects nothing, or the
  // selected value is an `any`, which records can't hold.
  4: optional binary selected;
  // With `storeAs`: the compact `AnyStruct` holding the selected value, and
  // the `SerializableRecord` of the value loaded back from it (`Any::load`).
  5: optional binary any;
  6: optional binary loaded;
}

struct PathTestCase {
  1: PathRequest request;
  2: PathResponse response;
}

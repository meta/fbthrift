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

namespace cpp2 apache.thrift.conformance.fixture
namespace php apache_thrift_fixture
namespace py3 thrift.conformance

package "facebook.com/thrift/conformance/fixture"

// Types whose `SerializableTypeDefinitionEntry` every language must produce
// byte-identical to C++ `SerializableTypeSystemBuilder`. Together they hold
// most facts an entry records; there is no opaque alias.

include "thrift/annotation/cpp.thrift"
include "thrift/annotation/go.thrift"
include "thrift/annotation/hack.thrift"
include "thrift/annotation/python.thrift"
include "thrift/annotation/rust.thrift"
include "thrift/annotation/thrift.thrift"
include "thrift/lib/thrift/any.thrift"

struct Note {
  1: string text;
  2: i32 level;
  3: list<string> tags;
  4: optional Point origin;
  5: optional Shape shape;
  6: optional map<string, Point> points;
}

@Note{text = "color", level = 1}
enum Color {
  RED = 0,
  @Note{text = "green"}
  GREEN = 1,
  BLUE = 2,
}

@thrift.Sealed
struct Point {
  1: i32 x;
  2: i32 y;
}

union Shape {
  1: i32 circle;
  2: Point square;
}

exception Failure {
  1: string message;
}

typedef i64 UserId

@Note{text = "everything", level = 2, tags = ["a", "b"]}
struct Everything {
  1: bool boolField = true;
  2: byte byteField = 1;
  3: i16 i16Field = 2;
  4: i32 i32Field = 3;
  5: i64 i64Field = 4;
  6: float floatField = 1.5;
  7: double doubleField = 2.25;
  8: string stringField = "text";
  9: binary binaryField = "bytes";
  10: Color enumField = Color.GREEN;
  11: list<i32> listField = [1, 2];
  12: set<string> setField = ["x"];
  13: map<string, i64> mapField = {"k": 1};
  14: Point structField = Point{x = 1, y = 2};
  15: Shape unionField = Shape{circle = 3};
  16: optional string optionalField;
  @thrift.TerseWrite
  17: string terseField;
  18: required i32 requiredField;
  @Note{text = "field"}
  19: UserId aliasField;
  20: list<Everything> children;
  21: any.Any anyField;
  22: map<Color, list<Point>> nested;
}

// Custom defaults in the record shapes a digest writes without a count, a
// nested list and a field set inside a field set, and a map, whose entries a
// digest orders by key digest. Each language's digest must match C++'s
// bytes for them, collisions included.
struct RecordDefaults {
  1: list<list<i32>> nestedList = [[1], [2, 3]];
  2: Shape nestedStruct = Shape{square = Point{x = 1, y = 2}};
  3: map<string, i64> twoEntries = {"a": 1, "b": 2};
}

// Struct, union and map-of-struct values inside an annotation. `origin`
// leaves `y` unset.
@Note{
  text = "nested",
  origin = Point{x = 1},
  shape = Shape{square = Point{x = 2, y = 3}},
  points = {"p": Point{x = 4, y = 5}},
}
struct NestedAnnotations {
  1: i32 value;
}

// Renamed in each language that generates code for it. Entries keep the IDL
// names.
@cpp.Name{value = "CppRenamedKind"}
@hack.Name{name = "HackRenamedKind"}
@python.Name{name = "PyRenamedKind"}
@rust.Name{name = "RustRenamedKind"}
enum RenamedKind {
  @cpp.Name{value = "CPP_FIRST"}
  @hack.Name{name = "HACK_FIRST"}
  @python.Name{name = "PY_FIRST"}
  @rust.Name{name = "RustFirst"}
  FIRST = 1,
}

@cpp.Name{value = "CppRenamed"}
@go.Name{name = "GoRenamed"}
@hack.Name{name = "HackRenamed"}
@python.Name{name = "PyRenamed"}
@rust.Name{name = "RustRenamed"}
struct Renamed {
  @cpp.Name{value = "cpp_count"}
  @go.Name{name = "GoCount"}
  @hack.Name{name = "hack_count"}
  @python.Name{name = "py_count"}
  @rust.Name{name = "rust_count"}
  1: i32 count;
  2: RenamedKind kind;
}

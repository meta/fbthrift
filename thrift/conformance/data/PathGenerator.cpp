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

#include <thrift/conformance/data/PathGenerator.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

#include <fmt/core.h>
#include <folly/io/IOBuf.h>
#include <thrift/conformance/cpp2/PathRunner.h>
#include <thrift/lib/cpp2/dynamic/AnnotationValue.h>
#include <thrift/lib/cpp2/dynamic/Any.h>
#include <thrift/lib/cpp2/dynamic/TypeSystemBuilder.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/thrift/gen-cpp2/standard_types.h>

namespace apache::thrift::conformance::data {
namespace {

using def = type_system::TypeSystemBuilder::DefinitionHelper;
using type_system::SerializableRecord;
using type_system::TypeId;
using type_system::TypeIds;

constexpr auto kColor = "meta.com/thrift/conformance/path/Color";
constexpr auto kPoint = "meta.com/thrift/conformance/path/Point";
constexpr auto kProfile = "meta.com/thrift/conformance/path/Profile";
constexpr auto kChoice = "meta.com/thrift/conformance/path/Choice";
constexpr auto kIntList = "meta.com/thrift/conformance/path/IntList";
constexpr auto kIntSet = "meta.com/thrift/conformance/path/IntSet";
constexpr auto kIntMap = "meta.com/thrift/conformance/path/IntMap";
// Its name starts with a primitive type name, as does its URI.
constexpr auto kBoolRecord = "bool.example/thrift/conformance/path/boolRecord";
constexpr auto kDefaults = "meta.com/thrift/conformance/path/Defaults";
constexpr auto kRoot = "meta.com/thrift/conformance/path/Root";

type_system::SerializableFieldDefinition field(
    int16_t id, std::string_view name, TypeId type) {
  return def::Field(
      def::Identity(id, name), def::AlwaysPresent, std::move(type));
}

type_system::SerializableFieldDefinition optionalField(
    int16_t id, std::string_view name, TypeId type) {
  return def::Field(def::Identity(id, name), def::Optional, std::move(type));
}

// enum Color { RED = 1, GREEN = 2 }
// struct Point { 1: i32 x; 2: i32 y; }
// struct Profile { 1: string name; 2: list<i32> scores; 3: set<i32> tags;
//                  4: optional any metadata; }
// union Choice { 1: i32 number; 2: Point point; }
// IntList, IntSet, IntMap: opaque aliases of list<i32>, set<i32> and
//   map<i32, string>
// struct boolRecord { 1: i32 value; }
// struct Defaults { 1: i32 count = 7; }
// struct Root { 1: map<string, Profile> users; 2: map<i32, string> counts;
//               3..14: map<K, i32> for every key kind; 15: set<string> names;
//               16: Choice choice; 17: list<Profile> profiles;
//               18: IntList ints; 19: map<IntList, i32> aliasKeys; }
std::string fixtureTypeSystem() {
  type_system::SerializableTypeSystem types;
  auto add = [&](const char* uri) -> type_system::SerializableTypeDefinition& {
    return types.types()[uri].definition().value();
  };
  add(kColor).enumDef_ref() = def::Enum({{"RED", 1}, {"GREEN", 2}});
  add(kPoint).structDef_ref() =
      def::Struct({field(1, "x", TypeIds::I32), field(2, "y", TypeIds::I32)});
  add(kProfile).structDef_ref() = def::Struct({
      field(1, "name", TypeIds::String),
      field(2, "scores", TypeIds::list(TypeIds::I32)),
      field(3, "tags", TypeIds::set(TypeIds::I32)),
      optionalField(4, "metadata", TypeIds::Any),
  });
  add(kChoice).unionDef_ref() = def::Union({
      optionalField(1, "number", TypeIds::I32),
      optionalField(2, "point", TypeIds::uri(kPoint)),
  });
  add(kIntList).opaqueAliasDef_ref() =
      def::OpaqueAlias(TypeIds::list(TypeIds::I32));
  add(kIntSet).opaqueAliasDef_ref() =
      def::OpaqueAlias(TypeIds::set(TypeIds::I32));
  add(kIntMap).opaqueAliasDef_ref() =
      def::OpaqueAlias(TypeIds::map(TypeIds::I32, TypeIds::String));
  add(kBoolRecord).structDef_ref() =
      def::Struct({field(1, "value", TypeIds::I32)});
  add(kDefaults).structDef_ref() = def::Struct({def::Field(
      def::Identity(1, "count"),
      def::AlwaysPresent,
      TypeIds::I32,
      SerializableRecord::Int32{7})});
  add(kRoot).structDef_ref() = def::Struct({
      field(1, "users", TypeIds::map(TypeIds::String, TypeIds::uri(kProfile))),
      field(2, "counts", TypeIds::map(TypeIds::I32, TypeIds::String)),
      field(3, "bools", TypeIds::map(TypeIds::Bool, TypeIds::I32)),
      field(4, "bytes", TypeIds::map(TypeIds::Byte, TypeIds::I32)),
      field(5, "shorts", TypeIds::map(TypeIds::I16, TypeIds::I32)),
      field(6, "longs", TypeIds::map(TypeIds::I64, TypeIds::I32)),
      field(7, "floats", TypeIds::map(TypeIds::Float, TypeIds::I32)),
      field(8, "doubles", TypeIds::map(TypeIds::Double, TypeIds::I32)),
      field(9, "binaries", TypeIds::map(TypeIds::Binary, TypeIds::I32)),
      field(10, "colors", TypeIds::map(TypeIds::uri(kColor), TypeIds::I32)),
      field(11, "points", TypeIds::map(TypeIds::uri(kPoint), TypeIds::I32)),
      field(
          12, "lists", TypeIds::map(TypeIds::list(TypeIds::I32), TypeIds::I32)),
      field(13, "sets", TypeIds::map(TypeIds::set(TypeIds::I32), TypeIds::I32)),
      field(
          14,
          "maps",
          TypeIds::map(TypeIds::map(TypeIds::I32, TypeIds::I32), TypeIds::I32)),
      field(15, "names", TypeIds::set(TypeIds::String)),
      field(16, "choice", TypeIds::uri(kChoice)),
      field(17, "profiles", TypeIds::list(TypeIds::uri(kProfile))),
      field(18, "ints", TypeIds::uri(kIntList)),
      field(
          19, "aliasKeys", TypeIds::map(TypeIds::uri(kIntList), TypeIds::I32)),
  });
  return CompactSerializer::serialize<std::string>(types);
}

std::string encodeType(const TypeId& type) {
  return CompactSerializer::serialize<std::string>(type.toThrift());
}

std::string encodeRecord(const SerializableRecord& record) {
  return CompactSerializer::serialize<std::string>(
      SerializableRecord::toThrift(record));
}

// A record as sent on the wire, unchecked, for records C++ rejects.
std::string encodeUnchecked(
    const type_system::SerializableRecordUnion& record) {
  return CompactSerializer::serialize<std::string>(record);
}

type_system::SerializableRecordUnion i32Datum(int32_t value) {
  type_system::SerializableRecordUnion record;
  record.int32Datum_ref() = value;
  return record;
}

type_system::SerializableRecordMapEntry i32Entry(int32_t key, int32_t value) {
  type_system::SerializableRecordMapEntry entry;
  entry.key() = i32Datum(key);
  entry.value() = i32Datum(value);
  return entry;
}

SerializableRecord i32(int32_t value) {
  return SerializableRecord::Int32{value};
}

SerializableRecord text(std::string_view value) {
  return SerializableRecord::text(value);
}

SerializableRecord bytes(std::string_view value) {
  return SerializableRecord::ByteArray(folly::IOBuf::copyBuffer(value));
}

SerializableRecord point(int32_t x, int32_t y) {
  SerializableRecord::FieldSet fields;
  fields.emplace(type::FieldId{1}, i32(x));
  fields.emplace(type::FieldId{2}, i32(y));
  return SerializableRecord(std::move(fields));
}

template <typename Container>
SerializableRecord container(std::initializer_list<SerializableRecord> items) {
  Container result;
  for (const auto& item : items) {
    result.insert(result.end(), item);
  }
  return SerializableRecord(std::move(result));
}

SerializableRecord entry(
    const SerializableRecord& key, const SerializableRecord& value) {
  SerializableRecord::Map map;
  map.emplace(key, value);
  return SerializableRecord(std::move(map));
}

SerializableRecord fields(
    std::initializer_list<std::pair<int16_t, SerializableRecord>> values) {
  SerializableRecord::FieldSet result;
  for (const auto& [id, value] : values) {
    result.emplace(type::FieldId{id}, value);
  }
  return SerializableRecord(std::move(result));
}

PathStep name(std::string_view value) {
  PathStep step;
  step.fieldName_ref() = std::string(value);
  return step;
}

PathStep id(int16_t value) {
  PathStep step;
  step.fieldId_ref() = value;
  return step;
}

PathStep index(int64_t value) {
  PathStep step;
  step.listIndex_ref() = value;
  return step;
}

PathStep setElement(const SerializableRecord& value) {
  PathStep step;
  step.setElement_ref() = encodeRecord(value);
  return step;
}

PathStep mapKey(const SerializableRecord& key) {
  PathStep step;
  step.mapKey_ref() = encodeRecord(key);
  return step;
}

PathStep mapValue(const SerializableRecord& key) {
  PathStep step;
  step.mapValue_ref() = encodeRecord(key);
  return step;
}

PathStep anyType(const TypeId& type) {
  PathStep step;
  step.anyType_ref() = encodeType(type);
  return step;
}

struct BuildCase {
  std::string name;
  TypeId root;
  std::vector<PathStep> steps;
};

std::vector<BuildCase> buildCases() {
  const auto root = TypeIds::uri(kRoot);
  const auto inf = std::numeric_limits<double>::infinity();
  std::vector<BuildCase> cases = {
      {"root", root, {}},
      {"field/name", root, {name("users")}},
      {"field/id", root, {id(2)}},
      {"map/value_string_key",
       root,
       {name("users"), mapValue(text("alice")), name("name")}},
      {"map/key", root, {name("counts"), mapKey(i32(7))}},
      {"map/value", root, {name("counts"), mapValue(i32(-7))}},
      {"list/element",
       root,
       {name("users"), mapValue(text("bob")), name("scores"), index(3)}},
      {"set/element",
       root,
       {name("users"),
        mapValue(text("bob")),
        name("tags"),
        setElement(i32(5))}},
      {"any/type",
       root,
       {name("users"),
        mapValue(text("bob")),
        name("metadata"),
        anyType(TypeIds::uri(kPoint)),
        name("x")}},
      {"any/container_type",
       root,
       {name("users"),
        mapValue(text("bob")),
        name("metadata"),
        anyType(TypeIds::map(TypeIds::String, TypeIds::I32)),
        mapValue(text("k"))}},
      {"key/bool",
       root,
       {name("bools"), mapValue(SerializableRecord::Bool{true})}},
      {"key/byte",
       root,
       {name("bytes"), mapValue(SerializableRecord::Int8{-1})}},
      {"key/i16",
       root,
       {name("shorts"), mapValue(SerializableRecord::Int16{300})}},
      {"key/i64",
       root,
       {name("longs"), mapValue(SerializableRecord::Int64{-5000000000})}},
      {"key/enum", root, {name("colors"), mapValue(i32(1))}},
      {"key/enum_undefined", root, {name("colors"), mapValue(i32(7))}},
      {"key/struct", root, {name("points"), mapValue(point(1, -2))}},
      {"key/list",
       root,
       {name("lists"),
        mapValue(
            SerializableRecord(SerializableRecord::List{i32(1), i32(2)}))}},
      {"key/set", root, {name("sets"), mapValue([] {
                           SerializableRecord::Set set;
                           set.insert(i32(3));
                           return SerializableRecord(std::move(set));
                         }())}},
      {"key/map", root, {name("maps"), mapValue([] {
                           SerializableRecord::Map map;
                           map.emplace(i32(1), i32(2));
                           return SerializableRecord(std::move(map));
                         }())}},
      {"key/alias",
       root,
       {name("aliasKeys"),
        mapValue(
            SerializableRecord(SerializableRecord::List{i32(1), i32(2)}))}},
      {"set/string", root, {name("names"), setElement(text("x"))}},
      {"union/field", root, {name("choice"), name("point"), name("y")}},
      {"list/struct", root, {name("profiles"), index(0), name("name")}},
      {"alias/list", root, {name("ints"), index(2)}},
      {"alias/set", TypeIds::uri(kIntSet), {setElement(i32(3))}},
      {"alias/map", TypeIds::uri(kIntMap), {mapValue(i32(4))}},
      {"key/i32_min",
       root,
       {name("counts"), mapValue(i32(std::numeric_limits<int32_t>::min()))}},
      {"key/i64_min",
       root,
       {name("longs"),
        mapValue(
            SerializableRecord::Int64{std::numeric_limits<int64_t>::min()})}},
      {"key/i64_max",
       root,
       {name("longs"),
        mapValue(
            SerializableRecord::Int64{std::numeric_limits<int64_t>::max()})}},
      {"key/byte_min",
       root,
       {name("bytes"), mapValue(SerializableRecord::Int8{-128})}},
      {"key/byte_max",
       root,
       {name("bytes"), mapValue(SerializableRecord::Int8{127})}},
      {"list/large_index",
       TypeIds::list(TypeIds::I32),
       {index(std::numeric_limits<int64_t>::max())}},
      {"root/primitive", TypeIds::I32, {}},
      {"root/list", TypeIds::list(TypeIds::I32), {index(1)}},
      {"root/set", TypeIds::set(TypeIds::String), {setElement(text("a"))}},
      {"root/map",
       TypeIds::map(TypeIds::String, TypeIds::I32),
       {mapValue(text("a.b[0]{\"x\"}"))}},
      {"root/any", TypeIds::Any, {anyType(TypeIds::uri(kPoint)), name("x")}},
      {"root/alias", TypeIds::uri(kIntList), {index(0)}},
      {"root/nested_containers",
       TypeIds::map(TypeIds::String, TypeIds::list(TypeIds::set(TypeIds::I64))),
       {mapValue(text("key")),
        index(3),
        setElement(SerializableRecord::Int64{-1})}},
      {"root/name_starts_with_primitive",
       TypeIds::uri(kBoolRecord),
       {name("value")}},
      {"any/uri_starts_with_primitive",
       TypeIds::Any,
       {anyType(TypeIds::uri(kBoolRecord)), name("value")}},
      {"any/primitive", TypeIds::Any, {anyType(TypeIds::I32)}},
      {"any/any", TypeIds::Any, {anyType(TypeIds::Any), anyType(TypeIds::I32)}},
      {"invalid/unknown_field_name", root, {name("nope")}},
      {"invalid/unknown_field_id", root, {id(99)}},
      {"invalid/list_on_struct", root, {index(0)}},
      {"invalid/set_on_map", root, {name("counts"), setElement(i32(1))}},
      {"invalid/map_on_list", TypeIds::list(TypeIds::I32), {mapValue(i32(1))}},
      {"invalid/any_on_struct", root, {anyType(TypeIds::I32)}},
      {"invalid/negative_index", TypeIds::list(TypeIds::I32), {index(-1)}},
      {"invalid/field_on_primitive", TypeIds::I32, {name("x")}},
      {"invalid/field_on_any", TypeIds::Any, {name("x")}},
      {"invalid/unresolved_any_type",
       TypeIds::Any,
       {anyType(TypeIds::uri("unknown.example/Type"))}},
  };

  const std::vector<std::pair<std::string, std::string>> strings = {
      {"empty", ""},
      {"quote_backslash", "\"\\"},
      {"path_delimiters", "a.b[0]{\"x\"}"},
      {"utf8", "é😀"},
      {"control", std::string("\x01\x1f\x7f\n", 4)},
      {"non_utf8", "\xff"},
  };
  for (const auto& [label, value] : strings) {
    // Text records must be valid UTF-8.
    if (label != "non_utf8") {
      cases.push_back(
          {"key/string_" + label,
           root,
           {name("users"), mapValue(text(value))}});
    }
    cases.push_back(
        {"key/binary_" + label,
         root,
         {name("binaries"), mapValue(bytes(value))}});
    // `{}` steps print their key the same way as `[]` steps.
    if (label != "non_utf8") {
      cases.push_back(
          {"map_key/string_" + label,
           root,
           {name("users"), mapKey(text(value))}});
    }
    cases.push_back(
        {"map_key/binary_" + label,
         root,
         {name("binaries"), mapKey(bytes(value))}});
  }

  // Records can't hold -0.0 or NaN.
  const std::vector<std::pair<std::string, double>> doubles = {
      {"zero", 0.0},
      {"tenth", 0.1},
      {"negative_tenth", -0.1},
      {"1e_minus_7", 1e-7},
      {"1e21", 1e21},
      {"lowest", std::numeric_limits<double>::lowest()},
      {"small", 1e-5},
      {"fraction", 123456789.125},
      {"1e15", 1e15},
      {"1e16", 1e16},
      {"max", std::numeric_limits<double>::max()},
      {"min_subnormal", std::numeric_limits<double>::denorm_min()},
      {"infinity", inf},
      {"negative_infinity", -inf},
  };
  for (const auto& [label, value] : doubles) {
    cases.push_back(
        {"key/double_" + label,
         root,
         {name("doubles"), mapValue(SerializableRecord::Float64{value})}});
  }

  const std::vector<std::pair<std::string, float>> floats = {
      {"zero", 0.0f},
      {"tenth", 0.1f},
      {"negative_tenth", -0.1f},
      {"small", 1e-5f},
      {"lowest", std::numeric_limits<float>::lowest()},
      {"min_subnormal", std::numeric_limits<float>::denorm_min()},
      {"1e6", 1e6f},
      {"1e7", 1e7f},
      {"max", std::numeric_limits<float>::max()},
      {"infinity", std::numeric_limits<float>::infinity()},
  };
  for (const auto& [label, value] : floats) {
    cases.push_back(
        {"key/float_" + label,
         root,
         {name("floats"), mapValue(SerializableRecord::Float32{value})}});
  }
  return cases;
}

// Profile { name: "alice", scores: [10, 20], tags: {5} }
SerializableRecord profileValue() {
  return fields({
      {1, text("alice")},
      {2, container<SerializableRecord::List>({i32(10), i32(20)})},
      {3, container<SerializableRecord::Set>({i32(5)})},
  });
}

// Root { users: {"alice": profile}, counts: {7: "seven"},
//        points: {Point{1, -2}: 3}, choice: {number: 3},
//        profiles: [profile] }, other fields empty. Maps and sets have at
// most one entry, since C++ records keep them in hash order.
SerializableRecord rootValue() {
  return fields({
      {1, entry(text("alice"), profileValue())},
      {2, entry(i32(7), text("seven"))},
      {11, entry(point(1, -2), i32(3))},
      {16, fields({{1, i32(3)}})},
      {17, container<SerializableRecord::List>({profileValue()})},
  });
}

// Steps followed through `rootValue()`.
std::vector<std::pair<std::string, std::vector<PathStep>>> traverseCases() {
  const auto alice = [](std::vector<PathStep> steps) {
    steps.insert(steps.begin(), {name("users"), mapValue(text("alice"))});
    return steps;
  };
  return {
      {"root", {}},
      {"struct", alice({})},
      {"field", alice({name("name")})},
      {"field/optional_unset", alice({name("metadata")})},
      {"list/element", alice({name("scores"), index(1)})},
      {"list/past_end", alice({name("scores"), index(2)})},
      {"set/element", alice({name("tags"), setElement(i32(5))})},
      {"set/missing", alice({name("tags"), setElement(i32(6))})},
      {"map/key", {name("counts"), mapKey(i32(7))}},
      {"map/key_missing", {name("counts"), mapKey(i32(8))}},
      {"map/value_missing", {name("users"), mapValue(text("bob"))}},
      {"map/struct_key", {name("points"), mapValue(point(1, -2))}},
      {"union/active", {name("choice"), name("number")}},
      {"union/inactive", {name("choice"), name("point")}},
      {"list/struct_field", {name("profiles"), index(0), name("name")}},
      {"set/element_wrong_type", alice({name("tags"), setElement(text("5"))})},
      {"map/key_wrong_type", {name("counts"), mapKey(text("7"))}},
      {"map/value_wrong_type", {name("users"), mapValue(i32(1))}},
  };
}

// `profileValue()` with `metadata` holding `Point{1, -2}`, in a compact `any`.
std::string profileAny(const type_system::TypeSystem& typeSystem) {
  auto profile = dynamic::fromSerializableRecord(
      profileValue(), typeSystem.resolveTypeId(TypeIds::uri(kProfile)));
  profile.asStruct().setField(
      "metadata",
      dynamic::DynamicValue::makeAny(
          dynamic::fromSerializableRecord(
              point(1, -2), typeSystem.resolveTypeId(TypeIds::uri(kPoint)))));
  return CompactSerializer::serialize<std::string>(
      dynamic::Any::store(profile).toThrift());
}

// Steps followed through `profileAny()`, rooted at `Profile`. Nothing selects
// a value holding the `any`, which records can't hold.
std::vector<std::pair<std::string, std::vector<PathStep>>> anyRootCases() {
  return {
      {"any_root/field", {name("scores")}},
      {"any_root/list/element", {name("scores"), index(0)}},
      {"any_root/any_field", {name("metadata")}},
      {"any_root/any_type", {name("metadata"), anyType(TypeIds::uri(kPoint))}},
  };
}

struct ValueCase {
  std::string name;
  TypeId root;
  std::vector<PathStep> steps;
  std::optional<std::string> value;
};

// Records no Thrift value can hold, as a traversed value or a step's key.
std::vector<ValueCase> invalidRecordCases() {
  const auto i32Map = TypeIds::map(TypeIds::I32, TypeIds::I32);
  type_system::SerializableRecordUnion repeatedElement;
  repeatedElement.setDatum_ref() = {i32Datum(1), i32Datum(1)};
  type_system::SerializableRecordUnion repeatedKey;
  repeatedKey.mapDatum_ref() = {i32Entry(1, 2), i32Entry(1, 3)};
  type_system::SerializableRecordUnion nan;
  nan.float64Datum_ref() = std::numeric_limits<double>::quiet_NaN();
  PathStep emptyKey;
  emptyKey.mapValue_ref() =
      encodeUnchecked(type_system::SerializableRecordUnion());
  return {
      {"record/repeated_set_element",
       TypeIds::set(TypeIds::I32),
       {},
       encodeUnchecked(repeatedElement)},
      {"record/repeated_map_key", i32Map, {}, encodeUnchecked(repeatedKey)},
      {"record/nan", TypeIds::Double, {}, encodeUnchecked(nan)},
      {"record/empty",
       TypeIds::I32,
       {},
       encodeUnchecked(type_system::SerializableRecordUnion())},
      {"record/empty_key", i32Map, {std::move(emptyKey)}, std::nullopt},
  };
}

// Values other than `rootValue()`: opaque alias values, fields and keys,
// struct and union records with fields their type doesn't define or leaves
// out, and keys no value can hold.
std::vector<ValueCase> valueCases() {
  const auto list = [](std::initializer_list<SerializableRecord> items) {
    return container<SerializableRecord::List>(items);
  };
  type_system::SerializableRecordUnion negativeZero;
  negativeZero.float64Datum_ref() = -0.0;
  type_system::SerializableRecordUnion notUtf8;
  notUtf8.textDatum_ref() = "\xff";
  PathStep negativeZeroKey;
  negativeZeroKey.mapValue_ref() = encodeUnchecked(negativeZero);
  PathStep notUtf8Key;
  notUtf8Key.mapValue_ref() = encodeUnchecked(notUtf8);
  const auto pointWithExtra =
      encodeRecord(fields({{1, i32(1)}, {2, i32(2)}, {3, i32(9)}}));
  return {
      {"alias/value",
       TypeIds::uri(kIntList),
       {},
       encodeRecord(list({i32(1), i32(2)}))},
      {"alias/field",
       TypeIds::uri(kRoot),
       {name("ints")},
       encodeRecord(fields({{18, list({i32(5)})}}))},
      {"alias/key",
       TypeIds::uri(kRoot),
       {name("aliasKeys"), mapValue(list({i32(1)}))},
       encodeRecord(fields({{19, entry(list({i32(1)}), i32(2))}}))},
      {"record/struct_unknown_field", TypeIds::uri(kPoint), {}, pointWithExtra},
      {"record/struct_unknown_field/select",
       TypeIds::uri(kPoint),
       {name("y")},
       pointWithExtra},
      {"record/union_unknown_field",
       TypeIds::uri(kChoice),
       {},
       encodeRecord(fields({{5, i32(1)}}))},
      {"record/union_two_fields",
       TypeIds::uri(kChoice),
       {},
       encodeRecord(fields({{1, i32(3)}, {2, point(1, 2)}}))},
      {"record/custom_default",
       TypeIds::uri(kDefaults),
       {name("count")},
       encodeRecord(fields({}))},
      {"record/custom_default/supplied",
       TypeIds::uri(kDefaults),
       {name("count")},
       encodeRecord(fields({{1, i32(3)}}))},
      {"record/negative_zero_key",
       TypeIds::map(TypeIds::Double, TypeIds::I32),
       {std::move(negativeZeroKey)},
       std::nullopt},
      {"record/not_utf8_key",
       TypeIds::map(TypeIds::String, TypeIds::I32),
       {std::move(notUtf8Key)},
       std::nullopt},
  };
}

struct ParseCase {
  std::string name;
  TypeId root;
  std::string string;
};

// Strings C++ rejects, from `PathTest`.
std::vector<ParseCase> invalidStrings() {
  const auto root = TypeIds::uri(kRoot);
  const auto list = TypeIds::list(TypeIds::I32);
  const auto set = TypeIds::set(TypeIds::String);
  const auto map = TypeIds::map(TypeIds::I32, TypeIds::String);
  const std::string point = kPoint;
  return {
      {"trailing_dot", root, "Root."},
      {"unknown_field", root, "Root.unknown"},
      {"field_trailing_dot", root, "Root.users."},
      {"missing_dot", root, "Root.users[\"alice\"]name"},
      {"bad_separator", root, "Root.users-name"},
      {"list/empty_index", list, "list<i32>[]"},
      {"list/negative_index", list, "list<i32>[-1]"},
      {"list/non_numeric_index", list, "list<i32>[abc]"},
      {"list/unclosed_index", list, "list<i32>[1"},
      {"list/trailing_text", list, "list<i32>[1]trailing"},
      {"list/index_overflow", list, "list<i32>[184467440737095516160]"},
      {"list/unclosed_type", list, "list<i32[0]"},
      {"list/unclosed_nested_type", TypeIds::list(list), "list<list<i32>[0]"},
      {"set/brackets", set, "set<string>[\"value\"]"},
      {"set/not_json", set, "set<string>{not-json}"},
      {"set/trailing_text", set, "set<string>{\"value\"}trailing"},
      {"set/mismatched_close", set, "set<string>{\"value\"]"},
      {"set/unclosed_quote", set, "set<string>{\"value"},
      {"map/parens", map, "map<i32, string>(42)"},
      {"map/key_wrong_type", map, "map<i32, string>{\"wrong type\"}"},
      {"map/missing_comma", map, "map<i32 string>[42]"},
      {"map/unclosed_value", map, "map<i32, string>[42"},
      {"map/mismatched_close", map, "map<i32, string>{42]"},
      {"map/trailing_text", map, "map<i32, string>[42]trailing"},
      {"map/unclosed_type", map, "map<i32, string[42]"},
      {"any/empty", TypeIds::Any, "any[]"},
      {"any/unknown_type", TypeIds::Any, "any[unknown.example/Type]"},
      {"any/bad_type", TypeIds::Any, "any[list<i32,junk>]"},
      {"any/unclosed", TypeIds::Any, "any[" + point},
      {"any/trailing_text", TypeIds::Any, "any[" + point + "]trailing"},
      {"primitive/index", TypeIds::I32, "i32[0]"},
      {"primitive/field", TypeIds::Bool, "bool.value"},
      {"primitive/set_element", TypeIds::String, "string{\"value\"}"},
  };
}

// Strings other than C++'s printed forms: other spellings of a path, and
// forms the fixture's printed paths never contain. `PathBuilder` rejects steps
// on an opaque alias, so only these strings reach one.
std::vector<ParseCase> otherStrings() {
  const auto root = TypeIds::uri(kRoot);
  const std::string boolRecord = kBoolRecord;
  return {
      {"no_root_name", root, ".users[\"alice\"].name"},
      {"other_root_name", root, "Other.users[\"alice\"].name"},
      {"key_whitespace", root, "Root.users[ \"alice\" ].name"},
      {"key_escape", root, "Root.users[\"\\u0061lice\"].name"},
      {"map_key_whitespace", root, "Root.counts{ 7 }"},
      {"double_exponent", root, "Root.doubles[1E0]"},
      {"alias_list", TypeIds::uri(kIntList), "IntList[2]"},
      {"alias_set", TypeIds::uri(kIntSet), "IntSet{3}"},
      {"alias_map", TypeIds::uri(kIntMap), "IntMap[4]"},
      {"name_starts_with_primitive",
       TypeIds::uri(kBoolRecord),
       "boolRecord.value"},
      {"any_uri_starts_with_primitive",
       TypeIds::Any,
       "any[" + boolRecord + "].value"},
  };
}

TestCase makeCase(std::string name, PathRequest request) {
  PathTestCase pathCase;
  pathCase.response() = runPathRequest(request);
  pathCase.request() = std::move(request);
  TestCase testCase;
  testCase.name() = std::move(name);
  testCase.test()->path_ref() = std::move(pathCase);
  return testCase;
}

} // namespace

TestSuite createPathSuite() {
  const auto typeSystem = fixtureTypeSystem();
  auto makeRequest = [&](const TypeId& root) {
    PathRequest request;
    request.typeSystem() = typeSystem;
    request.rootType() = encodeType(root);
    return request;
  };

  Test build;
  build.name() = "PathBuild";
  Test parse;
  parse.name() = "PathParse";
  for (auto& buildCase : buildCases()) {
    auto buildRequest = makeRequest(buildCase.root);
    buildRequest.steps() = std::move(buildCase.steps);
    auto testCase = makeCase(buildCase.name, std::move(buildRequest));
    const auto& response = *testCase.test()->path_ref()->response();
    if (*response.error() == PathError::NONE) {
      auto parseRequest = makeRequest(buildCase.root);
      parseRequest.parse() = *response.path();
      parse.testCases()->push_back(
          makeCase(buildCase.name, std::move(parseRequest)));
    }
    build.testCases()->push_back(std::move(testCase));
  }
  for (auto& invalid : invalidStrings()) {
    auto parseRequest = makeRequest(invalid.root);
    parseRequest.parse() = std::move(invalid.string);
    parse.testCases()->push_back(
        makeCase("invalid/" + invalid.name, std::move(parseRequest)));
  }
  for (auto& other : otherStrings()) {
    auto parseRequest = makeRequest(other.root);
    parseRequest.parse() = std::move(other.string);
    parse.testCases()->push_back(
        makeCase("string/" + other.name, std::move(parseRequest)));
  }

  Test traverse;
  traverse.name() = "PathTraverse";
  const auto value = encodeRecord(rootValue());
  for (auto& [name, steps] : traverseCases()) {
    auto traverseRequest = makeRequest(TypeIds::uri(kRoot));
    traverseRequest.steps() = std::move(steps);
    traverseRequest.value() = value;
    traverse.testCases()->push_back(
        makeCase(std::move(name), std::move(traverseRequest)));
  }

  // Selected values stored in an `any` and loaded back. Their sets and maps
  // hold at most one entry, since C++ writes larger ones in hash order.
  const std::vector<std::pair<std::string_view, type::StandardProtocol>>
      protocols = {
          {"binary", type::StandardProtocol::Binary},
          {"compact", type::StandardProtocol::Compact},
          {"simple_json", type::StandardProtocol::SimpleJson},
      };
  const std::vector<std::string_view> stored = {
      "struct", "field", "list/element", "map/struct_key", "union/active"};
  for (const auto& [protocolName, protocol] : protocols) {
    for (auto& [name, steps] : traverseCases()) {
      if (std::find(stored.begin(), stored.end(), name) == stored.end()) {
        continue;
      }
      auto request = makeRequest(TypeIds::uri(kRoot));
      request.steps() = std::move(steps);
      request.value() = value;
      request.storeAs() = static_cast<int32_t>(protocol);
      traverse.testCases()->push_back(makeCase(
          fmt::format("any/{}/{}", protocolName, name), std::move(request)));
    }
  }

  const auto anyRoot = profileAny(*type_system::fromSerializable(
      CompactSerializer::deserialize<type_system::SerializableTypeSystem>(
          typeSystem)));
  for (auto& [name, steps] : anyRootCases()) {
    auto request = makeRequest(TypeIds::uri(kProfile));
    request.steps() = std::move(steps);
    request.valueAny() = anyRoot;
    traverse.testCases()->push_back(
        makeCase(std::move(name), std::move(request)));
  }
  for (const auto& [protocolName, protocol] : protocols) {
    auto request = makeRequest(TypeIds::uri(kProfile));
    request.steps() = {name("scores")};
    request.valueAny() = anyRoot;
    request.storeAs() = static_cast<int32_t>(protocol);
    traverse.testCases()->push_back(makeCase(
        fmt::format("any_root/{}/field", protocolName), std::move(request)));
  }

  for (auto cases : {invalidRecordCases(), valueCases()}) {
    for (auto& valueCase : cases) {
      auto request = makeRequest(valueCase.root);
      request.steps() = std::move(valueCase.steps);
      if (valueCase.value) {
        request.value() = std::move(*valueCase.value);
      }
      traverse.testCases()->push_back(
          makeCase(std::move(valueCase.name), std::move(request)));
    }
  }

  TestSuite suite;
  suite.name() = "PathTest";
  suite.tests()->push_back(std::move(build));
  suite.tests()->push_back(std::move(parse));
  suite.tests()->push_back(std::move(traverse));
  return suite;
}

} // namespace apache::thrift::conformance::data

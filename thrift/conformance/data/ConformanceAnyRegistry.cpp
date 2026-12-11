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

#include <thrift/conformance/data/ConformanceAnyRegistry.h>

#include <type_traits>
#include <utility>

#include <glog/logging.h>
#include <folly/Traits.h>

#include <thrift/conformance/cpp2/AnyStructSerializer.h>
#include <thrift/conformance/cpp2/ThriftTypeInfo.h>
#include <thrift/conformance/cpp2/internal/AnyStructSerializer.h>
#include <thrift/conformance/data/internal/TestGenerator.h>
#include <thrift/lib/cpp2/protocol/Json5Protocol.h>
#include <thrift/lib/cpp2/protocol/Object.h>
#include <thrift/lib/cpp2/type/Tag.h>
#include <thrift/test/testset/Testset.h>
#include <thrift/test/testset/gen-cpp2/Enum_types.h>
#include <thrift/test/testset/gen-cpp2/Terse_types.h>

namespace apache::thrift::conformance::detail {

template <>
struct ProtocolHelper<StandardProtocol::Json5> {
  using reader = apache::thrift::json5::detail::Json5ProtocolReader;
  using writer = apache::thrift::json5::detail::Json5ProtocolWriter;
};

} // namespace apache::thrift::conformance::detail

namespace apache::thrift::conformance::data {
namespace {

using apache::thrift::test::testset::FieldModifier;
using apache::thrift::test::testset::detail::exception_ByFieldType;
using apache::thrift::test::testset::detail::mod_set;
using apache::thrift::test::testset::detail::struct_ByFieldType;
using apache::thrift::test::testset::detail::union_ByFieldType;

template <typename Tag, typename ModSet>
using StructOf = typename struct_ByFieldType<Tag, ModSet>::type;

template <typename Tag>
using UnionOf = typename union_ByFieldType<Tag, mod_set<>>::type;

template <typename Tag>
using ExceptionOf = typename exception_ByFieldType<Tag, mod_set<>>::type;

template <typename... Ts, typename F>
void forEachType(F&& f) {
  (f(std::type_identity<Ts>{}), ...);
}

template <typename T, StandardProtocol P>
void registerSerializer(AnyRegistry& registry) {
  if (registry.getSerializer<T, P>() == nullptr) {
    CHECK(registry.registerSerializer<T>(&getAnyStandardSerializer<T, P>()));
  }
}

// Several suites store the same type, so registering a type or a serializer
// again is a no-op.
template <typename T, StandardProtocol... Ps>
void registerType(AnyRegistry& registry) {
  if (registry.getTypeUri<T>().empty()) {
    CHECK(registry.registerType(typeid(T), getGeneratedThriftTypeInfo<T>()));
  }
  (registerSerializer<T, Ps>(registry), ...);
}

// The protocols the `any` codegen option registers.
template <typename T>
void registerStandard(AnyRegistry& registry) {
  registerType<
      T,
      StandardProtocol::Binary,
      StandardProtocol::Compact,
      StandardProtocol::SimpleJson>(registry);
}

// The round-trip suite also runs over Json5 (`gen-round-trip-json5`).
template <typename T>
void registerRoundTrip(AnyRegistry& registry) {
  registerType<
      T,
      StandardProtocol::Binary,
      StandardProtocol::Compact,
      StandardProtocol::SimpleJson,
      StandardProtocol::Json5>(registry);
}

// TestGenerator.cpp: createRoundTripTest and createTerseRoundTripTest.
void registerRoundTripTypes(AnyRegistry& registry) {
  registerRoundTrip<protocol::Value>(registry);
  detail::forEachRoundTripTag([&](auto tag) {
    using Tag = decltype(tag);
    registerRoundTrip<StructOf<Tag, mod_set<>>>(registry);
    registerRoundTrip<StructOf<Tag, mod_set<FieldModifier::Optional>>>(
        registry);
    registerRoundTrip<StructOf<Tag, mod_set<FieldModifier::Terse>>>(registry);
    registerRoundTrip<UnionOf<Tag>>(registry);
  });

  using namespace apache::thrift::test::testset;
  forEachType<
      TerseEnumStruct,
      TerseUnionStruct,
      TerseNewTypeI32Struct,
      TerseNewTypeStringStruct,
      TerseNewTypeListI32Struct,
      TerseEmptiableStruct,
      TerseNonEmptiableStruct,
      TerseEmptiableExceptionStruct,
      TerseAdaptedFieldStruct,
      TerseAdaptedTypedefStruct,
      TerseNestedAdaptedFieldStruct>([&](auto type) {
    registerRoundTrip<typename decltype(type)::type>(registry);
  });
}

// CompatibilityGenerator.cpp stores the new type of each test case.
void registerCompatibilityTypes(AnyRegistry& registry) {
  detail::forEachTag(detail::PrimaryTypeTags{}, [&](auto tag) {
    using Tag = decltype(tag);
    // addField, removeField and switchSingularAndContainer.
    registerStandard<StructOf<Tag, mod_set<>>>(registry);
    registerStandard<StructOf<type::list<Tag>, mod_set<>>>(registry);
    // addFieldWithCustomDefault, addOptionalFieldWithCustomDefault and
    // changeFieldCustomDefault.
    registerStandard<StructOf<Tag, mod_set<FieldModifier::CustomDefault>>>(
        registry);
    registerStandard<StructOf<
        Tag,
        mod_set<FieldModifier::Optional, FieldModifier::CustomDefault>>>(
        registry);
    registerStandard<
        StructOf<Tag, mod_set<FieldModifier::AlternativeCustomDefault>>>(
        registry);
    registerStandard<StructOf<
        Tag,
        mod_set<
            FieldModifier::Optional,
            FieldModifier::AlternativeCustomDefault>>>(registry);
    // changeStructType.
    registerStandard<UnionOf<Tag>>(registry);
    registerStandard<ExceptionOf<Tag>>(registry);
  });

  // changeFieldTypeTestCase.
  detail::forEachTag(
      folly::tag_t<
          type::i16_t,
          type::i64_t,
          type::string_t,
          type::binary_t,
          type::list<type::i64_t>,
          type::set<type::i64_t>>{},
      [&](auto tag) {
        registerStandard<
            StructOf<decltype(tag), mod_set<FieldModifier::Optional>>>(
            registry);
      });

  // changeQualifierTestCase.
  using ListI32 = type::list<type::i32_t>;
  registerStandard<StructOf<ListI32, mod_set<>>>(registry);
  registerStandard<StructOf<ListI32, mod_set<FieldModifier::Optional>>>(
      registry);
  registerStandard<StructOf<ListI32, mod_set<FieldModifier::Required>>>(
      registry);
  registerStandard<StructOf<ListI32, mod_set<FieldModifier::Terse>>>(registry);

  // changeEnumValueTestCases.
  using namespace apache::thrift::test::testset;
  forEachType<
      StandardEnumStruct,
      NoZeroEnumStruct,
      LessFieldEnumStruct,
      DifferentNameEnumStruct,
      DifferentValueEnumStruct,
      TerseStandardEnumStruct>([&](auto type) {
    registerStandard<typename decltype(type)::type>(registry);
  });
}

// ToleranceGenerator.cpp: multipleFieldsInUnionTestCase.
void registerToleranceTypes(AnyRegistry& registry) {
  detail::forEachTag(detail::PrimaryTypeTags{}, [&](auto tag) {
    registerStandard<UnionOf<decltype(tag)>>(registry);
  });
}

} // namespace

const AnyRegistry& conformanceAnyRegistry() {
  // PatchGenerator.cpp stores only protocol::Value, which the round-trip types
  // include.
  static const AnyRegistry* const kRegistry = [] {
    auto* registry = new AnyRegistry();
    registerRoundTripTypes(*registry);
    registerCompatibilityTypes(*registry);
    registerToleranceTypes(*registry);
    return registry;
  }();
  return *kRegistry;
}

} // namespace apache::thrift::conformance::data

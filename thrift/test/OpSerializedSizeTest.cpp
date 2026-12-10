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

// Checks that the reflective op sizes of the testset structs, unions and
// exceptions equal what the generated `serializedSize` and `serializedSizeZC`
// return and, in Binary, whose sizes are exact, the number of bytes written.

#include <random>
#include <string>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/op/Get.h>
#include <thrift/lib/cpp2/op/detail/Encode.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/test/testset/Populator.h>
#include <thrift/test/testset/Testset.h>
#include <thrift/test/testset/gen-cpp2/testset_types.tcc>

namespace apache::thrift {
namespace {

using test::testset::FieldModifier;
namespace type = apache::thrift::type;

template <bool ZeroCopy, typename T, typename Writer>
std::size_t opSize(const Writer& writer, const T& value) {
  if constexpr (is_thrift_union_v<T>) {
    return op::detail::UnionSerializedSize<ZeroCopy, T>{}(writer, value);
  } else {
    return op::detail::StructSerializedSize<ZeroCopy, T>{}(writer, value);
  }
}

template <typename T>
constexpr bool kHasLazyFields = []<std::size_t... I>(
                                    std::index_sequence<I...>) {
  return (
      detail::st::private_access::
          is_lazy_field<T, op::get_ident<T, type::detail::pos_to_ordinal<I>>> ||
      ...);
}(std::make_index_sequence<op::num_fields<T>>{});

// Sizing can deserialize lazy fields, which changes what the next sizing of
// the same value does, so every size is taken of a fresh value from `make`.
// Only Binary sizes are exact. Compact and SimpleJSON sizes are upper bounds,
// so they are only compared with the generated ones.
template <typename Serializer, typename Make>
void expectOpSizeMatchesGeneratedIn(const Make& make) {
  using Writer = typename Serializer::ProtocolWriter;
  const Writer writer;
  EXPECT_EQ(opSize<false>(writer, make()), make().serializedSize(&writer));
  EXPECT_EQ(opSize<true>(writer, make()), make().serializedSizeZC(&writer));
  // Binary also writes an index of the lazy fields, which no size counts.
  if constexpr (
      std::is_same_v<Serializer, BinarySerializer> &&
      !kHasLazyFields<std::invoke_result_t<Make>>) {
    EXPECT_EQ(
        opSize<false>(writer, make()),
        Serializer::template serialize<std::string>(make()).size());
  }
}

template <typename Make>
void expectOpSizeMatchesGeneratedInEveryProtocol(const Make& make) {
  expectOpSizeMatchesGeneratedIn<BinarySerializer>(make);
  expectOpSizeMatchesGeneratedIn<CompactSerializer>(make);
  expectOpSizeMatchesGeneratedIn<SimpleJSONSerializer>(make);
}

// Every cpp.ref field of a struct, or the active cpp.ref member of a union,
// set to null, which only setters and direct access to the pointer can do.
template <typename T>
T withNullRefs(T value) {
  op::for_each_field_id<T>([&]<typename Id>(Id) {
    auto&& field = op::get<Id>(value);
    using Field = std::remove_cvref_t<decltype(field)>;
    if constexpr (detail::is_shared_or_unique_ptr_v<Field>) {
      field = nullptr;
    } else if constexpr (requires { detail::union_field_storage(field); }) {
      if (field.has_value()) {
        using Storage =
            std::remove_cvref_t<decltype(detail::union_field_storage(field))>;
        if constexpr (detail::is_shared_or_unique_ptr_v<Storage>) {
          detail::union_emplace_storage(field, Storage{});
        }
      }
    }
  });
  return value;
}

template <typename T>
class OpSerializedSizeTest : public testing::Test {};

TYPED_TEST_SUITE_P(OpSerializedSizeTest);

TYPED_TEST_P(OpSerializedSizeTest, Default) {
  expectOpSizeMatchesGeneratedInEveryProtocol([] { return TypeParam{}; });
}

TYPED_TEST_P(OpSerializedSizeTest, Populated) {
  std::mt19937 rng;
  for (int i = 0; i < 3; ++i) {
    const auto value = test::populated<TypeParam>(rng);
    expectOpSizeMatchesGeneratedInEveryProtocol(
        [&] { return TypeParam(value); });
    // Copying a union whose active cpp.ref member is null crashes, so each
    // value with null refs is made anew.
    expectOpSizeMatchesGeneratedInEveryProtocol(
        [&] { return withNullRefs(value); });
  }
}

// Lazy fields read from Binary or Compact stay serialized until they are
// accessed. Sizing them in another protocol deserializes them.
TYPED_TEST_P(OpSerializedSizeTest, Deserialized) {
  std::mt19937 rng;
  const auto value = test::populated<TypeParam>(rng);
  auto read = [&]<typename Serializer>(Serializer) {
    return [bytes = Serializer::template serialize<std::string>(value)] {
      return Serializer::template deserialize<TypeParam>(bytes);
    };
  };
  expectOpSizeMatchesGeneratedIn<CompactSerializer>(read(BinarySerializer{}));
  expectOpSizeMatchesGeneratedIn<SimpleJSONSerializer>(
      read(BinarySerializer{}));
  expectOpSizeMatchesGeneratedIn<BinarySerializer>(read(CompactSerializer{}));
  expectOpSizeMatchesGeneratedIn<SimpleJSONSerializer>(
      read(CompactSerializer{}));
}

REGISTER_TYPED_TEST_SUITE_P(
    OpSerializedSizeTest, Default, Populated, Deserialized);

THRIFT_INST_TESTSET_ALL(OpSerializedSizeTest);

// The testset type list has no exceptions.
using ExceptionTypes = testing::Types<
    test::testset::exception_with<type::string_t>,
    test::testset::
        exception_with<type::list<type::i32_t>, FieldModifier::Reference>,
    test::testset::
        exception_with<type::list<type::i32_t>, FieldModifier::SharedReference>,
    test::testset::exception_with<
        type::list<type::i32_t>,
        FieldModifier::Optional,
        FieldModifier::Reference>,
    test::testset::exception_with<
        type::list<type::i32_t>,
        FieldModifier::Terse,
        FieldModifier::Reference>,
    test::testset::exception_with<
        type::map<type::string_t, type::i32_t>,
        FieldModifier::Terse>,
    test::testset::exception_with<
        type::map<type::string_t, type::i32_t>,
        FieldModifier::Lazy>>;
INSTANTIATE_TYPED_TEST_SUITE_P(
    exceptions, OpSerializedSizeTest, ExceptionTypes);

} // namespace
} // namespace apache::thrift

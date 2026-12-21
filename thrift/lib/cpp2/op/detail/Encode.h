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

#pragma once

#include <algorithm>
#include <iterator>
#include <memory>
#include <vector>

#include <folly/CPortability.h>
#include <folly/Range.h>
#include <folly/Utility.h>
#include <folly/container/Reserve.h>
#include <thrift/lib/cpp/protocol/TType.h>
#include <thrift/lib/cpp2/FieldRef.h>
#include <thrift/lib/cpp2/IOBufChain.h>
#include <thrift/lib/cpp2/Thrift.h>
#include <thrift/lib/cpp2/gen/tcc_struct_traits.h>
#include <thrift/lib/cpp2/op/Clear.h>
#include <thrift/lib/cpp2/op/Compare.h>
#include <thrift/lib/cpp2/op/Create.h>
#include <thrift/lib/cpp2/op/Get.h>
#include <thrift/lib/cpp2/op/detail/EncodeHelpers.h>
#include <thrift/lib/cpp2/protocol/Protocol.h>
#include <thrift/lib/cpp2/protocol/ProtocolReaderWireTypeInfo.h>
#include <thrift/lib/cpp2/type/NativeType.h>
#include <thrift/lib/cpp2/type/Tag.h>
#include <thrift/lib/cpp2/type/detail/TypeClassFromTypeTag.h>

namespace apache::thrift {

class BinaryProtocolWriter;
class CompactProtocolWriter;
class SimpleJSONProtocolWriter;
class BinaryProtocolReader;
class BinaryProtocolChainReader;
class CompactProtocolReader;
class SimpleJSONProtocolReader;

namespace json5::detail {
class Json5ProtocolReader;
} // namespace json5::detail

namespace op::detail {

template <class Protocol>
FieldOrder getFieldOrder(const Protocol& prot) {
  if constexpr (requires { prot.fieldOrder(); }) {
    return prot.fieldOrder();
  }
  return FieldOrder::Serialization;
}

template <typename T, typename Tag>
inline constexpr bool kIsStrongType = std::is_enum_v<std::remove_cvref_t<T>> &&
    type::is_a_v<Tag, type::integral_c>;

template <typename T, typename Tag>
inline constexpr bool kIsIntegral = type::is_a_v<Tag, type::integral_c>;

using apache::thrift::protocol::TType;

template <typename>
struct TypeTagToTType;

template <>
struct TypeTagToTType<type::bool_t> {
  static constexpr TType value = TType::T_BOOL;
};
template <>
struct TypeTagToTType<type::byte_t> {
  static constexpr TType value = TType::T_BYTE;
};
template <>
struct TypeTagToTType<type::i16_t> {
  static constexpr TType value = TType::T_I16;
};
template <>
struct TypeTagToTType<type::i32_t> {
  static constexpr TType value = TType::T_I32;
};
template <>
struct TypeTagToTType<type::i64_t> {
  static constexpr TType value = TType::T_I64;
};
template <>
struct TypeTagToTType<type::float_t> {
  static constexpr TType value = TType::T_FLOAT;
};
template <>
struct TypeTagToTType<type::double_t> {
  static constexpr TType value = TType::T_DOUBLE;
};
template <>
struct TypeTagToTType<type::string_t> {
  static constexpr TType value = TType::T_STRING;
};
template <>
struct TypeTagToTType<type::binary_t> {
  static constexpr TType value = TType::T_STRING;
};
template <typename Tag>
struct TypeTagToTType<type::list<Tag>> {
  static constexpr TType value = TType::T_LIST;
};
template <typename Tag>
struct TypeTagToTType<type::set<Tag>> {
  static constexpr TType value = TType::T_SET;
};
template <typename KTag, typename ValueTag>
struct TypeTagToTType<type::map<KTag, ValueTag>> {
  static constexpr TType value = TType::T_MAP;
};
template <typename Tag>
struct TypeTagToTType<type::enum_t<Tag>> {
  static constexpr TType value = TType::T_I32;
};
template <typename Tag>
struct TypeTagToTType<type::struct_t<Tag>> {
  static constexpr TType value = TType::T_STRUCT;
};
template <typename Tag>
struct TypeTagToTType<type::union_t<Tag>> {
  static constexpr TType value = TType::T_STRUCT;
};
template <typename Tag>
struct TypeTagToTType<type::exception_t<Tag>> {
  static constexpr TType value = TType::T_STRUCT;
};
template <typename Adapter, typename Tag>
struct TypeTagToTType<type::adapted<Adapter, Tag>> {
  static constexpr TType value = TypeTagToTType<Tag>::value;
};
template <typename T, typename Tag>
struct TypeTagToTType<type::cpp_type<T, Tag>> {
  static constexpr TType value = TypeTagToTType<Tag>::value;
};

template <typename Tag>
inline constexpr apache::thrift::protocol::TType typeTagToTType =
    detail::TypeTagToTType<Tag>::value;

template <bool, typename>
struct SerializedSize;

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::bool_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, bool t) const {
    return prot.serializedSizeBool(t);
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::byte_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int8_t i) const {
    return prot.serializedSizeByte(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint8_t i) const {
    return prot.serializedSizeByte(folly::to_signed(i));
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::i16_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int16_t i) const {
    return prot.serializedSizeI16(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint16_t i) const {
    return prot.serializedSizeI16(folly::to_signed(i));
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::i32_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int32_t i) const {
    return prot.serializedSizeI32(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint32_t i) const {
    return prot.serializedSizeI32(folly::to_signed(i));
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::i64_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int64_t i) const {
    return prot.serializedSizeI64(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint64_t i) const {
    return prot.serializedSizeI64(folly::to_signed(i));
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::float_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, float i) const {
    return prot.serializedSizeFloat(i);
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::double_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, double i) const {
    return prot.serializedSizeDouble(i);
  }
};

template <bool ZeroCopy>
struct SerializedSize<ZeroCopy, type::string_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, folly::StringPiece s) const {
    return prot.serializedSizeString(s);
  }
};

template <>
struct SerializedSize<false, type::binary_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, folly::StringPiece s) const {
    return prot.serializedSizeBinary(s);
  }

  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const folly::IOBuf& s) const {
    return prot.serializedSizeBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const IOBufChain& s) const {
    return prot.serializedSizeBinary(s);
  }

  template <typename Protocol>
  std::size_t operator()(
      Protocol& prot, const std::unique_ptr<folly::IOBuf>& s) const {
    return prot.serializedSizeBinary(s);
  }
};

template <>
struct SerializedSize<true, type::binary_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, folly::StringPiece s) const {
    return prot.serializedSizeZCBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const folly::IOBuf& s) const {
    return prot.serializedSizeZCBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const IOBufChain& s) const {
    return prot.serializedSizeZCBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(
      Protocol& prot, const std::unique_ptr<folly::IOBuf>& s) const {
    return prot.serializedSizeZCBinary(s);
  }
};

template <typename T>
struct SerializedSize<false, type::struct_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return s.serializedSize(&prot);
  }
};

template <typename T>
struct SerializedSize<true, type::struct_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return s.serializedSizeZC(&prot);
  }
};

template <typename T>
struct SerializedSize<false, type::union_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return s.serializedSize(&prot);
  }
};

template <typename T>
struct SerializedSize<true, type::union_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return s.serializedSizeZC(&prot);
  }
};

template <typename T>
struct SerializedSize<false, type::exception_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return s.serializedSize(&prot);
  }
};

template <typename T>
struct SerializedSize<true, type::exception_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return s.serializedSizeZC(&prot);
  }
};

template <bool ZeroCopy, typename T>
struct SerializedSize<ZeroCopy, type::enum_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return serializedSizeEnum(prot, s);
  }
};

// `is_a_v` looks through `adapted` and `cpp_type`, but an adapter may size
// values itself.
template <typename Tag>
inline constexpr bool kIsUnadaptedNumber = type::is_a_v<Tag, type::number_c>;
template <typename Adapter, typename Tag>
inline constexpr bool kIsUnadaptedNumber<type::adapted<Adapter, Tag>> = false;
template <typename T, typename Tag>
inline constexpr bool kIsUnadaptedNumber<type::cpp_type<T, Tag>> =
    kIsUnadaptedNumber<Tag>;

// A protocol declares `kHasFixedSerializedSizeForNumbers()` true when its
// serializedSize for a number or enum depends only on the type, not on the
// value.
template <typename Protocol, typename Tag>
inline constexpr bool kHasFixedSerializedSize = kIsUnadaptedNumber<Tag> &&
    requires { requires Protocol::kHasFixedSerializedSizeForNumbers(); };

template <bool ZeroCopy, typename Tag, typename Protocol, typename Container>
std::size_t serializedSizeElements(Protocol& prot, const Container& elems) {
  if constexpr (kHasFixedSerializedSize<Protocol, Tag>) {
    return elems.size() *
        SerializedSize<ZeroCopy, Tag>{}(prot, type::native_type<Tag>{});
  } else {
    std::size_t xfer = 0;
    for (const auto& elem : elems) {
      xfer += SerializedSize<ZeroCopy, Tag>{}(prot, elem);
    }
    return xfer;
  }
}

// A container that op sizes element by element, with `size()` and a range-for
// loop. Not `std::ranges::range`: user containers whose iterators lack the
// standard iterator typedefs are sized this way too. Other types with a
// container tag, such as an opaque `cpp.type` list, are left to
// `SerializedSize<cpp_type>` to size through their `protocol_methods`
// specialization.
template <typename C>
concept SizeableContainer = requires(const C& c) {
  c.size();
  std::begin(c);
  std::end(c);
};

template <bool ZeroCopy, typename Tag>
struct SerializedSize<ZeroCopy, type::list<Tag>> {
  template <typename Protocol, SizeableContainer ListType>
  // noinline limits optimizer work for generated translation units with many
  // list fields.
  FOLLY_NOINLINE std::size_t operator()(
      Protocol& prot, const ListType& list) const {
    std::size_t xfer = 0;
    xfer += prot.serializedSizeListBegin(
        typeTagToTType<Tag>, checked_container_size(list.size()));
    xfer += serializedSizeElements<ZeroCopy, Tag>(prot, list);
    xfer += prot.serializedSizeListEnd();
    return xfer;
  }
};

template <bool ZeroCopy, typename Tag>
struct SerializedSize<ZeroCopy, type::set<Tag>> {
  template <typename Protocol, SizeableContainer SetType>
  std::size_t operator()(Protocol& prot, const SetType& set) const {
    std::size_t xfer = 0;
    xfer += prot.serializedSizeSetBegin(
        typeTagToTType<Tag>, checked_container_size(set.size()));
    xfer += serializedSizeElements<ZeroCopy, Tag>(prot, set);
    xfer += prot.serializedSizeSetEnd();
    return xfer;
  }
};

template <bool ZeroCopy, typename Key, typename Value>
struct SerializedSize<ZeroCopy, type::map<Key, Value>> {
  template <typename Protocol, SizeableContainer MapType>
  std::size_t operator()(Protocol& prot, const MapType& map) const {
    std::size_t xfer = 0;
    xfer += prot.serializedSizeMapBegin(
        typeTagToTType<Key>,
        typeTagToTType<Value>,
        checked_container_size(map.size()));
    if constexpr (
        kHasFixedSerializedSize<Protocol, Key> &&
        kHasFixedSerializedSize<Protocol, Value>) {
      xfer += map.size() *
          (SerializedSize<ZeroCopy, Key>{}(prot, type::native_type<Key>{}) +
           SerializedSize<ZeroCopy, Value>{}(prot, type::native_type<Value>{}));
    } else {
      for (const auto& kv : map) {
        xfer += SerializedSize<ZeroCopy, Key>{}(prot, kv.first);
        xfer += SerializedSize<ZeroCopy, Value>{}(prot, kv.second);
      }
    }
    xfer += prot.serializedSizeMapEnd();
    return xfer;
  }
};

template <typename TypeClass, typename Type, typename ExpectedTag>
struct ProtocolMethodsBridge;

template <bool ZeroCopy, typename T, typename Tag>
struct SerializedSize<ZeroCopy, type::cpp_type<T, Tag>>
    : SerializedSize<ZeroCopy, Tag> {
  template <class Protocol, class U>
  static constexpr bool kSizeableAsTag =
      kIsStrongType<U, Tag> || requires(Protocol& prot, const U& u) {
        SerializedSize<ZeroCopy, Tag>{}(prot, u);
      };

  template <typename Protocol, typename U>
    requires kSizeableAsTag<Protocol, U>
  std::size_t operator()(Protocol& prot, const U& m) const {
    if constexpr (kIsStrongType<U, Tag>) {
      return SerializedSize<ZeroCopy, Tag>{}(
          prot, static_cast<type::native_type<Tag>>(m));
    } else {
      return SerializedSize<ZeroCopy, Tag>{}(prot, m);
    }
  }

  using TC = type_class::from_type_tag_t<Tag>;
  using ExpectedTag = type::cpp_type<T, Tag>;
  template <typename Protocol, typename U>
    requires(
        !kSizeableAsTag<Protocol, U> &&
        requires(Protocol& prot, const U& m) {
          ProtocolMethodsBridge<TC, T, ExpectedTag>::template serializedSize<
              ZeroCopy>(prot, m);
        })
  std::size_t operator()(Protocol& prot, const U& m) const {
    return ProtocolMethodsBridge<TC, T, ExpectedTag>::template serializedSize<
        ZeroCopy>(prot, m);
  }
};

template <bool ZeroCopy, typename Adapter, typename Tag>
struct SerializedSize<ZeroCopy, type::adapted<Adapter, Tag>> {
  template <typename Protocol, typename U>
  std::size_t operator()(Protocol& prot, const U& m) const {
    if constexpr (adapt_detail::SerializedSizeAdapter<
                      Adapter,
                      ZeroCopy,
                      Tag,
                      U,
                      Protocol>) {
      return Adapter::template serializedSize<ZeroCopy, Tag>(prot, m);
    } else {
      return SerializedSize<ZeroCopy, Tag>{}(prot, Adapter::toThrift(m));
    }
  }
};

template <typename>
struct Encode;

template <>
struct Encode<type::bool_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, bool t) const {
    return prot.writeBool(t);
  }
};

template <>
struct Encode<type::byte_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int8_t i) const {
    return prot.writeByte(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint8_t i) const {
    return prot.writeByte(folly::to_signed(i));
  }
};

template <>
struct Encode<type::i16_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int16_t i) const {
    return prot.writeI16(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint16_t i) const {
    return prot.writeI16(folly::to_signed(i));
  }
};

template <>
struct Encode<type::i32_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, int32_t i) const {
    return prot.writeI32(i);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, uint32_t i) const {
    return prot.writeI32(folly::to_signed(i));
  }
};

// NOINLINE: CompactProtocol writeI64 expands to zigzag + varint encoding
// (~80 bytes of BMI2 pdep inline code for the 10-byte worst case). Without
// NOINLINE, every i64 field in a struct's write() method gets its own inlined
// copy, bloating the function and causing icache pressure. Benchmarked across
// all integer sizes in both struct-with-many-fields and list-of-structs
// contexts; i64 is the only type where NOINLINE helps structs without hurting
// containers (i16/i32 varint is smaller so inlining is net positive there).
template <>
struct Encode<type::i64_t> {
  template <typename Protocol>
  FOLLY_NOINLINE std::size_t operator()(Protocol& prot, int64_t i) const {
    return prot.writeI64(i);
  }
  template <typename Protocol>
  FOLLY_NOINLINE std::size_t operator()(Protocol& prot, uint64_t i) const {
    return prot.writeI64(folly::to_signed(i));
  }
};

template <>
struct Encode<type::float_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, float i) const {
    return prot.writeFloat(i);
  }
};

template <>
struct Encode<type::double_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, double i) const {
    return prot.writeDouble(i);
  }
};

template <>
struct Encode<type::string_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, folly::StringPiece s) const {
    return prot.writeString(s);
  }
};

template <>
struct Encode<type::binary_t> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const folly::IOBuf& s) const {
    return prot.writeBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const IOBufChain& s) const {
    return prot.writeBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, folly::StringPiece s) const {
    return prot.writeBinary(s);
  }
  template <typename Protocol>
  std::size_t operator()(
      Protocol& prot, const std::unique_ptr<folly::IOBuf>& s) const {
    return prot.writeBinary(s);
  }
};

template <class Tag>
struct ShouldWrite {
  template <typename T>
  bool operator()(field_ref<T>) const {
    return true;
  }
  template <typename T>
  bool operator()(required_field_ref<T>) const {
    return true;
  }
  template <typename T>
  bool operator()(intern_boxed_field_ref<T>) const {
    return true;
  }
  template <typename T>
  bool operator()(optional_field_ref<T> opt) const {
    return opt.has_value();
  }
  template <typename T>
  bool operator()(optional_boxed_field_ref<T> opt) const {
    return opt.has_value();
  }
  template <typename T, typename A>
  bool operator()(union_field_ref<T, A> opt) const {
    return opt.has_value();
  }
  template <typename T>
  bool operator()(terse_field_ref<T> val) const {
    return !isEmpty<Tag>(*val);
  }
  template <typename T>
  bool operator()(terse_intern_boxed_field_ref<T> val) const {
    return !isEmpty<Tag>(*val);
  }
  template <typename T>
  bool operator()(const std::unique_ptr<T>& ptr) const {
    return ptr != nullptr;
  }
  template <typename T>
  bool operator()(const std::shared_ptr<T>& ptr) const {
    return ptr != nullptr;
  }
};

template <typename T, typename Id>
struct ShouldWriteField {
  template <typename Field>
  bool operator()(const T& value, const Field& field) const {
    using Ident = op::get_ident<T, Id>;
    using Tag = op::get_field_tag<T, Id>;
    if constexpr (apache::thrift::detail::st::private_access::
                      is_deprecated_terse_field<T, Ident>) {
      if (!apache::thrift::detail::st::private_access::
              should_write_deprecated_terse_field<T, Ident>(value)) {
        return false;
      }
    }
    // Generated code writes a non-optional, non-terse `cpp.ref` field even
    // when it is null (see encodeNullCppRef), and skips an empty terse one. A
    // null terse one holds no value, so it is skipped too.
    if constexpr (apache::thrift::detail::is_shared_or_unique_ptr_v<Field>) {
      using FieldId = op::get_field_id<T, Id>;
      if constexpr (apache::thrift::detail::qualifier::
                        is_cpp_ref_field_terse<T, FieldId>::value) {
        return field != nullptr && !isEmpty<Tag>(*field);
      } else if constexpr (!apache::thrift::detail::qualifier::
                               is_cpp_ref_field_optional<T, FieldId>::value) {
        return true;
      }
    }
    return ShouldWrite<Tag>{}(field);
  }
};

template <typename Tag>
struct ShouldWriteField<Tag, void> : ShouldWrite<Tag> {};

template <typename T, typename Id = void>
inline constexpr ShouldWriteField<T, Id> should_write{};

// The tag of the thrift type under any `adapted` and `cpp_type` wrappers.
template <typename Tag>
struct UnadaptedTag {
  using type = Tag;
};
template <typename Adapter, typename Tag>
struct UnadaptedTag<type::adapted<Adapter, Tag>> : UnadaptedTag<Tag> {};
template <typename T, typename Tag>
struct UnadaptedTag<type::cpp_type<T, Tag>> : UnadaptedTag<Tag> {};

// Writes what generated code writes for a null non-optional `cpp.ref` field
// of type `Tag`: a struct, union or exception with no fields, an empty
// container, or the intrinsic default of the thrift type. Neither the field's
// adapter nor its IDL default applies, and a default-constructed struct is
// not written because it may hold fields with IDL defaults.
template <typename Tag, typename Protocol>
std::size_t encodeNullCppRef(Protocol& prot) {
  using UTag = typename UnadaptedTag<Tag>::type;
  if constexpr (type::is_a_v<UTag, type::structured_c>) {
    std::size_t s = prot.writeStructBegin(
        op::get_class_name<type::native_type<UTag>>().data());
    s += prot.writeFieldStop();
    s += prot.writeStructEnd();
    return s;
  } else {
    return Encode<UTag>{}(prot, type::native_type<UTag>{});
  }
}

template <typename T>
struct StructEncode {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& t) const {
    std::size_t s = 0;
    s += prot.writeStructBegin(op::get_class_name<T>().data());
    WriteField<Protocol> writeField{prot, t, s};
    if (getFieldOrder(prot) == FieldOrder::Serialization &&
        !apache::thrift::detail::st::private_access::
            has_serialize_in_field_id_order<T>) {
      op::for_each_field_id<T>(writeField);
    } else {
      op::for_each_field_id_ascending<T>(writeField);
    }
    s += prot.writeFieldStop();
    s += prot.writeStructEnd();
    return s;
  }

 private:
  // Functor with FOLLY_ALWAYS_INLINE operator() to ensure the per-field
  // write logic is inlined into the call site. for_each_field_id uses a
  // matching FOLLY_ALWAYS_INLINE adapter internally, so the entire chain
  // from pack expansion through to the field write is force-inlined,
  // matching the codegen quality of the old hand-generated write() methods.
  template <typename Protocol>
  struct WriteField {
    Protocol& prot;
    const T& t;
    std::size_t& s;

    template <typename Id>
    FOLLY_ALWAYS_INLINE void operator()(Id) const {
      using TypeTag = op::get_type_tag<T, Id>;
      // The generated deprecated-terse predicate reads storage directly, so
      // materialize lazy fields before consulting it.
      auto&& field = op::get<Id>(t);
      if (!should_write<T, Id>(t, field)) {
        return;
      }
      s += prot.writeFieldBegin(
          op::get_field_name<T, Id>().data(),
          typeTagToTType<TypeTag>,
          folly::to_underlying(Id::value));
      if constexpr (apache::thrift::detail::is_shared_or_unique_ptr_v<
                        std::remove_cvref_t<decltype(field)>>) {
        s += field != nullptr ? Encode<TypeTag>{}(prot, *field)
                              : encodeNullCppRef<TypeTag>(prot);
      } else {
        s += Encode<TypeTag>{}(prot, *field);
      }
      s += prot.writeFieldEnd();
    }
  };
};

// Whether generated `serializedSizeZC` sizes a value of `Tag` without
// `ZeroCopy`. As the compiler's `is_zero_copy_arg`, only binary and structured
// types, and containers of them, are sized with it; adapted and `cpp.type`
// values follow their underlying type, whatever their own size hooks do. Leaf
// sizes that do not depend on `ZeroCopy` then share one instantiation.
template <typename Tag>
inline constexpr bool kZeroCopyInsensitive =
    !std::is_same_v<Tag, type::binary_t> &&
    !type::is_a_v<Tag, type::structured_c>;
template <typename Adapter, typename Tag>
inline constexpr bool kZeroCopyInsensitive<type::adapted<Adapter, Tag>> =
    kZeroCopyInsensitive<Tag>;
template <typename T, typename Tag>
inline constexpr bool kZeroCopyInsensitive<type::cpp_type<T, Tag>> =
    kZeroCopyInsensitive<Tag>;
template <typename Tag>
inline constexpr bool kZeroCopyInsensitive<type::list<Tag>> =
    kZeroCopyInsensitive<Tag>;
template <typename Tag>
inline constexpr bool kZeroCopyInsensitive<type::set<Tag>> =
    kZeroCopyInsensitive<Tag>;
template <typename Key, typename Value>
inline constexpr bool kZeroCopyInsensitive<type::map<Key, Value>> =
    kZeroCopyInsensitive<Key> && kZeroCopyInsensitive<Value>;

// The tag to check a field's emptiness with. Only field adapters need the
// field's context, so other fields share one `isEmpty` per type.
template <typename Tag>
inline constexpr bool kIsAdaptedTag = false;
template <typename Adapter, typename Tag>
inline constexpr bool kIsAdaptedTag<type::adapted<Adapter, Tag>> = true;
template <typename T, typename Id>
using EmptinessTag = std::conditional_t<
    kIsAdaptedTag<op::get_type_tag<T, Id>>,
    op::get_field_tag<T, Id>,
    op::get_type_tag<T, Id>>;

// Leaf sizes that do not depend on `ZeroCopy` share one instantiation.
template <bool ZeroCopy, typename Tag, typename Protocol, typename U>
FOLLY_ALWAYS_INLINE std::size_t serializedSizeOf(
    Protocol& prot, const U& value) {
  return SerializedSize<ZeroCopy && !kZeroCopyInsensitive<Tag>, Tag>{}(
      prot, value);
}

// Protocols that do not size names are not passed any.
template <typename T, typename Protocol>
consteval const char* sizedClassName() {
  if constexpr (usesFieldNames<std::remove_cv_t<Protocol>>()) {
    return apache::thrift::detail::st::private_access::class_name_v<T>.data();
  } else {
    return "";
  }
}

template <typename T, FieldOrdinal Ord, typename Protocol>
consteval const char* sizedFieldName() {
  if constexpr (usesFieldNames<std::remove_cv_t<Protocol>>()) {
    return apache::thrift::detail::st::private_access::field_name_v<T, Ord>.data();
  } else {
    return "";
  }
}

// Size of what encodeNullCppRef writes.
template <typename Tag, typename Protocol>
std::size_t serializedSizeOfNullCppRef(Protocol& prot) {
  using UTag = typename UnadaptedTag<Tag>::type;
  if constexpr (type::is_a_v<UTag, type::structured_c>) {
    return prot.serializedStructSize(
               sizedClassName<type::native_type<UTag>, Protocol>()) +
        prot.serializedSizeStop();
  } else {
    return SerializedSize<false, UTag>{}(prot, type::native_type<UTag>{});
  }
}

// Reflective counterpart of the generated `serializedSize` and
// `serializedSizeZC` methods, sizing exactly what the generated `write`
// produces. All fields are sized in one function, the caller's, and nothing is
// instantiated per field unless it has to be: every template instantiated per
// field adds its full name to the debug info. `ZeroCopy` stays a template
// parameter so that the linker can still drop the `serializedSize` call graph
// of programs that only call `serializedSizeZC`, and fold the two where they
// are identical.
// Lazy fields that are still serialized in the target protocol are sized
// without deserializing them.
template <bool ZeroCopy, typename T>
struct StructSerializedSize {
  template <typename Protocol>
  FOLLY_ALWAYS_INLINE std::size_t operator()(Protocol& prot, const T& t) const {
    return prot.serializedStructSize(sizedClassName<T, Protocol>()) +
        sizeFields(prot, t, std::make_index_sequence<op::num_fields<T>>{}) +
        prot.serializedSizeStop();
  }

 private:
  template <typename Protocol, size_t... I>
  FOLLY_ALWAYS_INLINE static std::size_t sizeFields(
      Protocol& prot, const T& t, std::index_sequence<I...>) {
    // Accumulating in place keeps one stack slot rather than one per field.
    std::size_t s = 0;
    // See op::detail::for_each_ordinal_impl for why this is an unnamed array
    // temporary rather than a fold.
    using expand = int[];
    static_cast<void>(expand{0, (s += sizeField<I>(prot, t), 0)...});
    return s;
  }

  template <FieldOrdinal Ord, typename Protocol>
  FOLLY_ALWAYS_INLINE static std::size_t sizeFieldHeader(
      Protocol& prot, TType type, int16_t id) {
    return prot.serializedFieldSize(
        sizedFieldName<T, Ord, Protocol>(), type, id);
  }

  template <size_t I, typename Protocol>
  [[FOLLY_ATTR_GNU_NODEBUG]] FOLLY_ALWAYS_INLINE static std::size_t sizeField(
      Protocol& prot, const T& t) {
    using Ord = type::detail::pos_to_ordinal<I>;
    using TypeTag = op::get_type_tag<T, Ord>;
    using Ident = op::get_ident<T, Ord>;
    using FieldId = op::get_field_id<T, Ord>;
    using private_access = apache::thrift::detail::st::private_access;
    namespace qualifier = apache::thrift::detail::qualifier;
    namespace d = apache::thrift::detail;
    constexpr auto kOrd = static_cast<FieldOrdinal>(I + 1);
    constexpr TType kType = typeTagToTType<TypeTag>;
    constexpr int16_t kId = folly::to_underlying(op::get_field_id_v<T, Ord>);
    using Ref = std::remove_cvref_t<decltype(access_field<Ident>(t))>;

    if constexpr (private_access::is_lazy_field<T, Ident> && requires {
                    requires Protocol::kHasIndexSupport();
                  }) {
      if (auto size = private_access::try_size_lazy_field<ZeroCopy, T, Ident>(
              t, prot)) {
        return sizeFieldHeader<kOrd>(prot, kType, kId) + *size;
      }
    }

    if constexpr (
        d::is_optional_boxed_field_ref_v<Ref> ||
        d::is_intern_boxed_field_ref_v<Ref> ||
        d::is_terse_intern_boxed_field_ref_v<Ref>) {
      // A boxed field's storage does not say whether it holds a value.
      auto&& field = access_field<Ident>(t);
      if constexpr (private_access::is_deprecated_terse_field<T, Ident>) {
        if (!private_access::should_write_deprecated_terse_field<T, Ident>(t)) {
          return 0;
        }
      }
      if constexpr (d::is_optional_boxed_field_ref_v<Ref>) {
        if (!field.has_value()) {
          return 0;
        }
      } else if constexpr (d::is_terse_intern_boxed_field_ref_v<Ref>) {
        if (isEmpty<EmptinessTag<T, Ord>>(*field)) {
          return 0;
        }
      }
      return sizeFieldHeader<kOrd>(prot, kType, kId) +
          serializedSizeOf<ZeroCopy, TypeTag>(prot, *field);
    } else {
      // Generated `write` writes a terse lazy field that is not deserialized
      // yet without checking it for emptiness, so it is sized even if the
      // stored value turns out to be empty.
      bool skipsEmptinessCheck = false;
      if constexpr (private_access::is_lazy_field<T, Ident>) {
        skipsEmptinessCheck =
            !private_access::is_lazy_field_deserialized<T, Ident>(t);
      }
      // Reading the storage deserializes a lazy field, which the deprecated
      // terse check below relies on.
      const auto& field = private_access::field_storage<kId>(t);
      if constexpr (private_access::is_deprecated_terse_field<T, Ident>) {
        if (!skipsEmptinessCheck &&
            !private_access::should_write_deprecated_terse_field<T, Ident>(t)) {
          return 0;
        }
      }
      if constexpr (d::is_shared_or_unique_ptr_v<Ref>) {
        if (field == nullptr) {
          // Unlike op encode, a null terse ref is sized: generated `write`
          // writes it.
          if constexpr (!qualifier::is_cpp_ref_field_optional<T, FieldId>::
                            value) {
            return sizeFieldHeader<kOrd>(prot, kType, kId) +
                serializedSizeOfNullCppRef<TypeTag>(prot);
          }
          return 0;
        }
        if constexpr (qualifier::is_cpp_ref_field_terse<T, FieldId>::value) {
          if (!skipsEmptinessCheck && isEmpty<EmptinessTag<T, Ord>>(*field)) {
            return 0;
          }
        }
        return sizeFieldHeader<kOrd>(prot, kType, kId) +
            serializedSizeOf<ZeroCopy, TypeTag>(prot, *field);
      } else {
        if constexpr (d::is_optional_field_ref_v<Ref>) {
          if (!private_access::field_isset<kId>(t)) {
            return 0;
          }
        } else if constexpr (d::is_terse_field_ref_v<Ref>) {
          if (!skipsEmptinessCheck && isEmpty<EmptinessTag<T, Ord>>(field)) {
            return 0;
          }
        } else {
          static_assert(
              d::is_field_ref_v<Ref> || d::is_required_field_ref_v<Ref>);
        }
        return sizeFieldHeader<kOrd>(prot, kType, kId) +
            serializedSizeOf<ZeroCopy, TypeTag>(prot, field);
      }
    }
  }
};

template <bool ZeroCopy, typename T>
struct UnionSerializedSize {
  template <typename Protocol>
  FOLLY_ALWAYS_INLINE std::size_t operator()(Protocol& prot, const T& t) const {
    return prot.serializedStructSize(sizedClassName<T, Protocol>()) +
        sizeActiveMember(
               prot, t, std::make_index_sequence<op::num_fields<T>>{}) +
        prot.serializedSizeStop();
  }

 private:
  template <typename Protocol, size_t... I>
  FOLLY_ALWAYS_INLINE static std::size_t sizeActiveMember(
      Protocol& prot, const T& t, std::index_sequence<I...>) {
    std::size_t s = 0;
    const auto active = folly::to_underlying(t.getType());
    // See op::detail::for_each_ordinal_impl for why this is an unnamed array
    // temporary rather than a fold.
    using expand = int[];
    static_cast<void>(expand{0, (s += sizeMember<I>(active, prot, t), 0)...});
    return s;
  }

  template <size_t I, typename Protocol, typename Active>
  [[FOLLY_ATTR_GNU_NODEBUG]] FOLLY_ALWAYS_INLINE static std::size_t sizeMember(
      Active active, Protocol& prot, const T& t) {
    using Ord = type::detail::pos_to_ordinal<I>;
    using TypeTag = op::get_type_tag<T, Ord>;
    constexpr int16_t kId = folly::to_underlying(op::get_field_id_v<T, Ord>);
    if (active != kId) {
      return 0;
    }
    const std::size_t header = prot.serializedFieldSize(
        sizedFieldName<T, static_cast<FieldOrdinal>(I + 1), Protocol>(),
        typeTagToTType<TypeTag>,
        kId);
    const auto& member = apache::thrift::detail::union_field_storage(
        access_field<op::get_ident<T, Ord>>(t));
    if constexpr (apache::thrift::detail::is_shared_or_unique_ptr_v<
                      std::remove_cvref_t<decltype(member)>>) {
      // A cpp.ref member can be active and null. Generated `write` writes
      // what `encodeNullCppRef` writes for it.
      return header +
          (member != nullptr
               ? serializedSizeOf<ZeroCopy, TypeTag>(prot, *member)
               : serializedSizeOfNullCppRef<TypeTag>(prot));
    } else {
      return header +
          serializedSizeOf<ZeroCopy, TypeTag>(
                 prot, *access_field<op::get_ident<T, Ord>>(t));
    }
  }
};

template <typename T>
struct Encode<type::struct_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& t) const {
    // Is protocol is pre-compiled, use `write` method since it's faster
    // than `StructEncode`.
    constexpr bool useWrite =
        folly::IsOneOf<Protocol, CompactProtocolWriter, BinaryProtocolWriter>::
            value ||
        (std::is_same_v<Protocol, SimpleJSONProtocolWriter> &&
         decltype(apache::thrift::detail::st::struct_private_access::
                      __fbthrift_cpp2_gen_json<T>())::value);
    if constexpr (useWrite) {
      return t.write(&prot);
    } else {
      return StructEncode<T>{}(prot, t);
    }
  }
};

// TODO: Use `union_match` to optimize union serialization
template <typename T>
struct Encode<type::union_t<T>> : Encode<type::struct_t<T>> {};

template <typename T>
struct Encode<type::exception_t<T>> : Encode<type::struct_t<T>> {};

template <typename T>
struct Encode<type::enum_t<T>> {
  template <typename Protocol>
  std::size_t operator()(Protocol& prot, const T& s) const {
    return writeEnum(prot, s);
  }
};

template <TType ElemType, typename ElemCppType, bool kMayWriteInBulk = true>
struct ListEncodeImpl {
  template <typename Protocol, typename ListType, typename ElementWrite>
  std::size_t operator()(
      Protocol& prot, const ListType& list, ElementWrite elementWrite) const {
    std::size_t xfer = 0;
    xfer += prot.writeListBegin(ElemType, checked_container_size(list.size()));

    if constexpr (
        kMayWriteInBulk &&
        should_process_as_arithmetic_vector_v<
            Protocol,
            std::integral_constant<TType, ElemType>,
            ListType>) {
      xfer += prot.template writeArithmeticVector<ElemCppType>(
          list.data(), list.size());
    } else {
      for (const auto& elem : list) {
        xfer += elementWrite(elem);
      }
    }
    xfer += prot.writeListEnd();
    return xfer;
  }
};

template <typename Tag>
struct ListEncode {
  template <typename Protocol, typename T>
  // noinline limits optimizer work for generated translation units with many
  // list fields.
  FOLLY_NOINLINE std::size_t operator()(Protocol& prot, const T& list) const {
    // An adapter must convert each element, so adapted elements are never
    // written in bulk.
    return ListEncodeImpl<
        typeTagToTType<Tag>,
        type::native_type<Tag>,
        kIsUnadaptedNumber<Tag>>{}(prot, list, [&](const auto& elem) {
      return Encode<Tag>{}(prot, elem);
    });
  }
};

template <typename Tag>
struct Encode<type::list<Tag>> : ListEncode<Tag> {};

template <TType ElemType, typename Tag>
struct SetEncodeImpl {
  template <typename Protocol, typename T, typename ElementWrite>
  std::size_t operator()(
      Protocol& prot, const T& set, ElementWrite elementWrite) const {
    std::size_t xfer = 0;
    xfer += prot.writeSetBegin(ElemType, checked_container_size(set.size()));
    encodeSetElements<Tag>(
        prot, set, [&](const auto& elem) { xfer += elementWrite(elem); });
    xfer += prot.writeSetEnd();
    return xfer;
  }
};

template <typename Tag>
struct SetEncode {
  template <typename Protocol, typename T>
  std::size_t operator()(Protocol& prot, const T& set) const {
    return SetEncodeImpl<typeTagToTType<Tag>, Tag>{}(
        prot, set, [&](const auto& elem) { return Encode<Tag>{}(prot, elem); });
  }
};

template <typename Tag>
struct Encode<type::set<Tag>> : SetEncode<Tag> {};

template <TType KeyType, TType ValueType, typename KeyTag>
struct MapEncodeImpl {
  template <
      typename Protocol,
      typename T,
      typename KeyWrite,
      typename ValueWrite>
  std::size_t operator()(
      Protocol& prot,
      const T& map,
      KeyWrite keyWrite,
      ValueWrite valueWrite) const {
    std::size_t xfer = 0;
    // alternativeKeyForm disambiguates string/binary and i32/enum key types.
    constexpr bool alternativeKeyForm = type::is_a_v<KeyTag, type::enum_c> ||
        type::is_a_v<KeyTag, type::string_t>;
    xfer += prot.writeMapBegin(
        KeyType,
        ValueType,
        checked_container_size(map.size()),
        alternativeKeyForm);

    encodeMapElements<KeyTag>(
        prot, map, [&](const auto& key, const auto& value) {
          xfer += writeMapValueBegin(prot);
          xfer += keyWrite(key);
          xfer += valueWrite(value);
          xfer += writeMapValueEnd(prot);
        });

    xfer += prot.writeMapEnd();
    return xfer;
  }
};

template <typename Key, typename Value>
struct MapEncode {
  template <typename Protocol, typename T>
  std::size_t operator()(Protocol& prot, const T& map) const {
    return MapEncodeImpl<typeTagToTType<Key>, typeTagToTType<Value>, Key>{}(
        prot,
        map,
        [&](const auto& key) { return Encode<Key>{}(prot, key); },
        [&](const auto& value) { return Encode<Value>{}(prot, value); });
  }
};

template <typename Key, typename Value>
struct Encode<type::map<Key, Value>> : MapEncode<Key, Value> {};

template <typename TypeClass, typename Type, typename ExpectedTag>
struct ProtocolMethodsBridge;

template <typename T, typename Tag>
struct CppTypeEncode {
  template <class Protocol, class U>
  static constexpr bool directlyEncodable =
      requires(Protocol& prot, const U& u) { Encode<Tag>{}(prot, u); };
  template <class Protocol, class U>
    requires directlyEncodable<Protocol, U>
  std::size_t operator()(Protocol& prot, const U& m) const {
    return Encode<Tag>{}(prot, m);
  }

  template <class Protocol, class U>
    requires(
        std::convertible_to<U, type::standard_type<Tag>> &&
        !directlyEncodable<Protocol, U>)
  std::size_t operator()(Protocol& prot, const U& m) const {
    return Encode<Tag>{}(prot, static_cast<type::standard_type<Tag>>(m));
  }

  using TC = type_class::from_type_tag_t<Tag>;
  using ExpectedTag = type::cpp_type<T, Tag>;
  template <class Protocol, class U>
  std::size_t operator()(Protocol& prot, const U& m) const
    requires(
        requires {
          ProtocolMethodsBridge<TC, T, ExpectedTag>::write(prot, m);
        } && !std::convertible_to<U, type::standard_type<Tag>> &&
        !directlyEncodable<Protocol, U>)
  {
    return ProtocolMethodsBridge<TC, T, ExpectedTag>::write(prot, m);
  }
};

template <typename T, typename Tag>
struct Encode<type::cpp_type<T, Tag>> : CppTypeEncode<T, Tag> {};

template <typename Adapter, typename Tag>
struct AdaptedEncode {
  template <typename Protocol, typename U>
  std::size_t operator()(Protocol& prot, const U& m) const {
    if constexpr (adapt_detail::EncodeAdapter<Adapter, Tag, U, Protocol>) {
      return Adapter::template encode<Tag>(prot, m);
    } else {
      return Encode<Tag>{}(prot, Adapter::toThrift(m));
    }
  }
};

template <typename Adapter, typename Tag>
struct Encode<type::adapted<Adapter, Tag>> : AdaptedEncode<Adapter, Tag> {};

template <typename>
struct Decode;

template <>
struct Decode<type::bool_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, bool& b) const {
    prot.readBool(b);
  }

  template <typename Protocol>
  void operator()(Protocol& prot, std::vector<bool>::reference t) const {
    bool b;
    prot.readBool(b);
    t = b;
  }
};

template <>
struct Decode<type::byte_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, int8_t& i) const {
    prot.readByte(i);
  }
  template <typename Protocol>
  void operator()(Protocol& prot, uint8_t& i) const {
    int8_t tmp;
    prot.readByte(tmp);
    i = folly::to_unsigned(tmp);
  }
};

template <>
struct Decode<type::i16_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, int16_t& i) const {
    prot.readI16(i);
  }
  template <typename Protocol>
  void operator()(Protocol& prot, uint16_t& i) const {
    int16_t tmp;
    prot.readI16(tmp);
    i = folly::to_unsigned(tmp);
  }
};

template <>
struct Decode<type::i32_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, int32_t& i) const {
    prot.readI32(i);
  }
  template <typename Protocol>
  void operator()(Protocol& prot, uint32_t& i) const {
    int32_t tmp;
    prot.readI32(tmp);
    i = folly::to_unsigned(tmp);
  }
};

template <>
struct Decode<type::i64_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, int64_t& i) const {
    prot.readI64(i);
  }
  template <typename Protocol>
  void operator()(Protocol& prot, uint64_t& i) const {
    int64_t tmp;
    prot.readI64(tmp);
    i = folly::to_unsigned(tmp);
  }
};

template <>
struct Decode<type::float_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, float& f) const {
    prot.readFloat(f);
  }
};

template <>
struct Decode<type::double_t> {
  template <typename Protocol>
  void operator()(Protocol& prot, double& d) const {
    prot.readDouble(d);
  }
};

template <>
struct Decode<type::string_t> {
  template <typename Protocol, typename StrType>
  void operator()(Protocol& prot, StrType& s) const {
    prot.readString(s);
  }
};

template <>
struct Decode<type::binary_t> {
  template <typename Protocol, typename StrType>
  void operator()(Protocol& prot, StrType& s) const {
    prot.readBinary(s);
  }
};

template <typename>
inline constexpr bool kIsSharedPtrToConst = false;
template <typename U>
inline constexpr bool kIsSharedPtrToConst<std::shared_ptr<const U>> = true;

template <typename>
inline constexpr bool kIsConstUnionFieldRef = false;
template <typename T, typename A>
inline constexpr bool kIsConstUnionFieldRef<union_field_ref<T, A>> =
    std::is_const_v<typename union_field_ref<T, A>::value_type>;

// Makes the value that the `shared_ptr<const T>` field `Id` of `obj` is decoded
// into, with `obj`'s allocator if the field's pointee takes it.
template <typename FieldValue, typename Id, typename Obj>
std::shared_ptr<FieldValue> makeConstRefFieldValue(const Obj& obj) {
  constexpr bool kUsesAllocator = ::apache::thrift::detail::qualifier::
      is_field_using_allocator<Obj, op::get_field_id<Obj, Id>>::value;
  if constexpr (kUsesAllocator) {
    return std::allocate_shared<FieldValue>(obj.get_allocator());
  } else {
    return std::make_shared<FieldValue>();
  }
}

template <bool ClearBeforeDecode = false, typename T, typename Protocol>
bool decodeStructField(
    Protocol& prot, T& value, TType fieldType, int16_t fieldId) {
  return op::invoke_by_field_id<T>(
      static_cast<FieldId>(fieldId),
      [&](auto Id) {
        using IdT = decltype(Id);
        using ValueTag = op::get_type_tag<T, IdT>;
        if (fieldType != typeTagToTType<ValueTag>) {
          return false;
        }

        if constexpr (ClearBeforeDecode) {
          apache::thrift::clear(value);
        }

        using FieldTag = op::get_field_tag<T, IdT>;
        using FieldRef = std::remove_cvref_t<decltype(op::get<IdT>(value))>;
        if constexpr (kIsConstUnionFieldRef<FieldRef>) {
          // A union `shared_ptr<const T>` field can't be decoded in place.
          using FieldValue = type::native_type<ValueTag>;
          auto fieldValue = makeConstRefFieldValue<FieldValue, IdT>(value);
          Decode<FieldTag>{}(prot, *fieldValue, value);
          op::get<IdT>(value).emplace(
              std::shared_ptr<const FieldValue>(std::move(fieldValue)));
        } else if constexpr (kIsSharedPtrToConst<FieldRef>) {
          // `shared_ptr<const T>` field can't be decoded in place.
          auto fieldValue =
              makeConstRefFieldValue<type::native_type<ValueTag>, IdT>(value);
          Decode<FieldTag>{}(prot, *fieldValue, value);
          op::get<IdT>(value) = std::move(fieldValue);
        } else {
          Decode<FieldTag>{}(prot, op::ensure<IdT>(value), value);
        }
        return true;
      },
      [] { return false; });
}

template <typename T>
struct StructDecode {
  template <typename Protocol>
  void operator()(Protocol& prot, T& t) const {
    std::string name;
    TType fieldType;
    int16_t fieldId;

    prot.readStructBegin(name);
    while (true) {
      prot.readFieldBegin(name, fieldType, fieldId);
      if (fieldType == TType::T_STOP) {
        break;
      }

      if (prot.kUsesFieldNames()) {
        apache::thrift::detail::TccStructTraits<T>::translateFieldName(
            name, fieldId, fieldType);
      }

      if (!decodeStructField(prot, t, fieldType, fieldId)) {
        // Unknown Json5 fields retain T_VOID after name translation. Its
        // skip() implementation determines the value type from the input.
        prot.skip(fieldType);
      }
      prot.readFieldEnd();
    }
    prot.readStructEnd();
  }
};

template <typename T>
struct UnionDecode {
  template <typename Protocol>
  void operator()(Protocol& prot, T& value) const {
    std::string name;
    TType fieldType;
    int16_t fieldId;

    prot.readStructBegin(name);
    prot.readFieldBegin(name, fieldType, fieldId);
    if (fieldType == TType::T_STOP) {
      apache::thrift::clear(value);
    } else {
      if (prot.kUsesFieldNames()) {
        apache::thrift::detail::TccStructTraits<T>::translateFieldName(
            name, fieldId, fieldType);
      }
      if (!decodeStructField<true>(prot, value, fieldType, fieldId)) {
        prot.skip(fieldType);
      }
      prot.readFieldEnd();
      prot.readFieldBegin(name, fieldType, fieldId);
      if (fieldType != TType::T_STOP) {
        TProtocolException::throwUnionMissingStop();
      }
    }
    prot.readStructEnd();
  }
};

template <typename Protocol>
inline constexpr bool kUsePrecompiledPath =
    !std::is_same_v<Protocol, json5::detail::Json5ProtocolReader> &&
    !std::is_same_v<Protocol, BinaryProtocolChainReader>;

// The SimpleJSON reader is only instantiated for types generated with the
// `json` option; other types decode SimpleJSON generically, as Encode does.
template <typename T, typename Protocol>
constexpr bool usePrecompiledRead() {
  if constexpr (!kUsePrecompiledPath<Protocol>) {
    return false;
  } else if constexpr (std::is_same_v<Protocol, SimpleJSONProtocolReader>) {
    return decltype(apache::thrift::detail::st::struct_private_access::
                        __fbthrift_cpp2_gen_json<T>())::value;
  } else {
    return true;
  }
}

// MSVC workaround: keep the constrained precompiled overload in its own base,
// rather than declaring it in Decode alongside an inherited operator().
// Inheriting both overloads also avoids a forwarding instantiation for each
// nested struct or union in generic decoding.
template <typename T>
struct PrecompiledDecode {
  template <typename Protocol>
    requires(usePrecompiledRead<T, Protocol>())
  void operator()(Protocol& prot, T& value) const {
    value.read(&prot);
  }
};

template <typename T>
struct Decode<type::struct_t<T>> : StructDecode<T>, PrecompiledDecode<T> {
  using StructDecode<T>::operator();
  using PrecompiledDecode<T>::operator();
};

template <typename T>
struct Decode<type::union_t<T>> : UnionDecode<T>, PrecompiledDecode<T> {
  using UnionDecode<T>::operator();
  using PrecompiledDecode<T>::operator();
};

template <typename T>
struct Decode<type::exception_t<T>> : Decode<type::struct_t<T>> {};

template <typename T>
struct Decode<type::enum_t<T>> {
  template <typename Protocol>
  void operator()(Protocol& prot, T& t) const {
    readEnum(prot, t);
  }
};

template <TType ElemType, bool kMayReadInBulk = true>
struct ListDecodeImpl {
  template <typename Protocol, typename ListType, typename ElementRead>
  void operator()(
      Protocol& prot, ListType& list, ElementRead elementRead) const {
    auto consumeElem = [&] {
      if constexpr (std::is_const_v<std::remove_reference_t<
                        typename ListType::reference>>) {
        list.emplace_back(folly::invocable_to([&] {
          std::remove_cvref_t<typename ListType::value_type> elem;
          elementRead(elem);
          return elem;
        }));
      } else {
        auto&& elem = emplace_back_default(list);
        elementRead(elem);
      }
    };
    TType t = TType::T_STOP;
    uint32_t s = -1;
    prot.readListBegin(t, s);
    list.clear();
    if (prot.kOmitsContainerSizes()) {
      // list size unknown, SimpleJSON protocol won't know type, either
      // so let's just hope that it spits out something that makes sense
      while (prot.peekList()) {
        consumeElem();
      }
    } else if (ElemType == t) {
      if (!canReadNElements(prot, s, {t})) {
        TProtocolException::throwTruncatedData();
      }
      using value_type = typename ListType::value_type;
      constexpr bool isStdVector =
          folly::is_instantiation_of_v<std::vector, ListType>;
#ifndef _MSC_VER
      // For std::vector, only take over construction for std::allocator.
      constexpr auto should_resize_without_initialization =
          (!isStdVector || std::is_same_v<ListType, std::vector<value_type>>) &&
          std::is_trivial_v<value_type> &&
          folly::is_detected_v<
              detect_resize_without_initialization,
              ListType,
              decltype(s)>;
#else
      // For MSVC, vector layout is not fixed, so resizeWithoutInitialization
      // is not supported yet
      constexpr auto should_resize_without_initialization = false;
#endif
      constexpr auto should_resize =
          folly::is_detected_v<detect_resize, ListType, decltype(s)> &&
          std::is_trivial_v<value_type>;
      // Do special treatments for lists of primitive types, as we found
      // resize is more performant than reserve.
      if constexpr (should_resize_without_initialization) {
        folly::resizeWithoutInitialization(list, s);
        if constexpr (isStdVector) {
          std::uninitialized_default_construct_n(list.data(), list.size());
        }
        auto outIt = list.begin();
        const auto outEnd = list.end();
        try {
          if constexpr (
              kMayReadInBulk &&
              should_process_as_arithmetic_vector_v<
                  Protocol,
                  std::integral_constant<TType, ElemType>,
                  ListType>) {
            prot.template readArithmeticVector<value_type>(
                list.data(), list.size());
          } else {
            for (; outIt != outEnd; ++outIt) {
              elementRead(*outIt);
            }
          }
        } catch (...) {
          // For behaviour parity, initialize the leftover elements when
          // exceptions happen
          std::fill(outIt, outEnd, typename ListType::value_type());
          throw;
        }
      } else if constexpr (should_resize) {
        list.resize(s);
        std::for_each_n(list.begin(), s, elementRead);
      } else {
        folly::reserve_if_available(list, s);
        while (s--) {
          consumeElem();
        }
      }
    } else {
      apache::thrift::skip_n(prot, s, {t});
    }

    prot.readListEnd();
  }
};

// A list's C++ elements can differ from its element tag's native type only in
// signedness, so that decoding never converts a number to another width.
template <typename Elem, typename Native>
inline constexpr bool kIsListElementOf = !std::is_arithmetic_v<Elem> ||
    !std::is_arithmetic_v<Native> || std::is_same_v<Elem, Native> ||
    (std::is_integral_v<Elem> && std::is_integral_v<Native> &&
     sizeof(Elem) == sizeof(Native));

template <typename Tag>
struct Decode<type::list<Tag>> {
  template <typename Protocol, typename ListType>
    requires kIsListElementOf<
        typename ListType::value_type,
        type::native_type<Tag>>
  void operator()(Protocol& prot, ListType& list) const {
    // An adapter must convert each element, so adapted elements are never
    // read in bulk.
    ListDecodeImpl<typeTagToTType<Tag>, kIsUnadaptedNumber<Tag>>{}(
        prot, list, [&](auto&& elem) { Decode<Tag>{}(prot, elem); });
  }
};

template <TType ElemType>
struct SetDecodeImpl {
  template <typename Protocol, typename SetType, typename ElementRead>
  void operator()(Protocol& prot, SetType& set, ElementRead elementRead) const {
    using WireTypeInfo =
        apache::thrift::detail::ProtocolReaderWireTypeInfo<Protocol>;
    auto t = WireTypeInfo::defaultValue();
    uint32_t s = static_cast<uint32_t>(-1);
    prot.readSetBegin(t, s);
    set.clear();
    if (prot.kOmitsContainerSizes()) {
      while (prot.peekSet()) {
        auto value = apache::thrift::detail::default_set_element(set);
        elementRead(value);
        set.insert(std::move(value));
      }
    } else if (WireTypeInfo::fromTType(ElemType) == t) {
      if (!canReadNElements(prot, s, {t})) {
        TProtocolException::throwTruncatedData();
      }
      deserialize_known_length_set(set, s, elementRead);
    } else {
      apache::thrift::skip_n(prot, s, {t});
    }

    prot.readSetEnd();
  }
};

template <typename Tag>
struct Decode<type::set<Tag>> {
  template <typename Protocol, typename SetType>
  void operator()(Protocol& prot, SetType& set) const {
    SetDecodeImpl<typeTagToTType<Tag>>{}(
        prot, set, [&](auto& value) { Decode<Tag>{}(prot, value); });
  }
};

template <
    TType KeyType,
    TType ValueType,
    typename Protocol,
    typename MapType,
    typename KeyRead,
    typename ValueRead>
void decode_map(
    Protocol& prot, MapType& map, KeyRead keyRead, ValueRead valueRead) {
  using WireTypeInfo =
      apache::thrift::detail::ProtocolReaderWireTypeInfo<Protocol>;
  auto keyType = WireTypeInfo::defaultValue();
  auto valueType = WireTypeInfo::defaultValue();
  uint32_t s = static_cast<uint32_t>(-1);
  prot.readMapBegin(keyType, valueType, s);
  map.clear();
  if (prot.kOmitsContainerSizes()) {
    while (prot.peekMap()) {
      deserialize_key_val_into_map(map, keyRead, valueRead);
    }
  } else if (
      WireTypeInfo::fromTType(KeyType) == keyType &&
      WireTypeInfo::fromTType(ValueType) == valueType) {
    if (!canReadNElements(prot, s, {keyType, valueType})) {
      TProtocolException::throwTruncatedData();
    }
    deserialize_known_length_map(map, s, keyRead, valueRead);
  } else {
    apache::thrift::skip_n(prot, s, {keyType, valueType});
  }
  prot.readMapEnd();
}

template <typename Key, typename Value>
struct Decode<type::map<Key, Value>> {
  template <typename Protocol, typename MapType>
  void operator()(Protocol& prot, MapType& map) const {
    decode_map<typeTagToTType<Key>, typeTagToTType<Value>>(
        prot,
        map,
        [&](auto& key) { Decode<Key>{}(prot, key); },
        [&](auto& value) { Decode<Value>{}(prot, value); });
  }
};

template <typename T, typename Tag>
struct Decode<type::cpp_type<T, Tag>> : Decode<Tag> {
  template <class Protocol, class U>
  void operator()(Protocol& prot, U& m) const {
    if constexpr (kIsIntegral<U, Tag>) {
      type::native_type<Tag> i;
      Decode<Tag>::operator()(prot, i);
      m = static_cast<U>(i);
    } else {
      Decode<Tag>::operator()(prot, m);
    }
  }
};

template <typename Adapter, typename Tag, typename U>
void adapter_clear(U& m) {
  if (typeTagToTType<Tag> == TType::T_LIST ||
      typeTagToTType<Tag> == TType::T_SET ||
      typeTagToTType<Tag> == TType::T_MAP) {
    adapt_detail::clear<Adapter>(m);
  }
}

template <typename Adapter, typename Tag>
struct Decode<type::adapted<Adapter, Tag>> {
  template <typename Protocol, typename U>
  void operator()(Protocol& prot, U& m) const {
    if constexpr (adapt_detail::DecodeAdapter<Adapter, Tag, U, Protocol>) {
      adapter_clear<Adapter, Tag, U>(m);
      Adapter::template decode<Tag>(prot, m);
    } else if constexpr (adapt_detail::InplaceAdapter<Adapter, U>) {
      adapter_clear<Adapter, Tag, U>(m);
      Decode<Tag>{}(prot, Adapter::toThrift(m));
    } else {
      type::native_type<Tag> orig;
      Decode<Tag>{}(prot, orig);
      m = Adapter::fromThrift(std::move(orig));
    }
  }
};

template <typename Adapter, typename Tag, typename Struct, int16_t FieldId>
struct Decode<
    type::field<type::adapted<Adapter, Tag>, FieldContext<Struct, FieldId>>> {
  using field_adapted_tag =
      type::field<type::adapted<Adapter, Tag>, FieldContext<Struct, FieldId>>;
  static_assert(type::is_concrete_v<field_adapted_tag>);

  template <typename Protocol, typename U>
  constexpr void operator()(Protocol& prot, U& m, Struct& strct) const {
    if constexpr (adapt_detail::FieldAdapter<
                      Adapter,
                      FieldId,
                      type::native_type<Tag>,
                      Struct>) {
      // TODO(dokwon): in-place deserialization support for field adapter.
      if constexpr (adapt_detail::DecodeAdapter<Adapter, Tag, U, Protocol>) {
        adapter_clear<Adapter, Tag, U>(m);
        Adapter::template decode<Tag>(prot, m);
      } else {
        type::native_type<Tag> orig;
        Decode<Tag>{}(prot, orig);
        m = adapt_detail::fromThriftField<Adapter, FieldId>(
            std::move(orig), strct);
      }
    } else {
      Decode<type::adapted<Adapter, Tag>>{}(prot, m);
    }
  }
};

// Non-adapted field tag: delegate to Decode<Tag>, ignoring the struct arg.
// The adapted specialization above is more specific and wins for adapters.
template <typename Tag, typename Struct, int16_t FieldId>
struct Decode<type::field<Tag, FieldContext<Struct, FieldId>>> : Decode<Tag> {
  using Decode<Tag>::operator();

  template <typename Protocol, typename U>
  void operator()(Protocol& prot, U& m, Struct&) const {
    Decode<Tag>{}(prot, m);
  }
};

} // namespace op::detail

} // namespace apache::thrift

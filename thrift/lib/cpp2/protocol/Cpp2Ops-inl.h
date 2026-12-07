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

#include <type_traits>

#include <folly/CPortability.h>
#include <folly/Traits.h>
#include <folly/Utility.h>
#include <folly/io/IOBuf.h>
#include <thrift/lib/cpp2/IOBufChain.h>
#include <thrift/lib/cpp2/op/Encode.h>
#include <thrift/lib/cpp2/op/detail/AllocatorPropagation.h>
#include <thrift/lib/cpp2/protocol/Cpp2Ops.h>
#include <thrift/lib/cpp2/type/NativeType.h>
#include <thrift/lib/cpp2/type/Tag.h>

namespace apache {
namespace thrift {

namespace detail {

template <
    typename C,
    typename T = decltype(std::declval<C&>().push_back(
        std::declval<typename C::value_type>()))>
struct push_back_result {
  using type = T;
};

template <
    typename C,
    typename T = decltype(std::declval<C&>().insert(
        std::declval<typename C::key_type>()))>
struct insert_key_result {
  using type = T;
};

template <
    typename C,
    typename T =
        decltype(std::declval<C&>()[std::declval<typename C::key_type>()])>
struct subscript_key_result {
  using type = T;
};

template <
    typename C,
    typename T = decltype(std::declval<C&>().reserve(
        std::declval<typename C::size_type>()))>
struct reserve_result {
  using type = T;
};

// The Cpp2Ops container specializations below dispatch on these as
// std::enable_if_t<...> rather than on std::void_t<...> directly. std::void_t
// is a plain alias template, so every std::void_t<X> canonicalizes to void and
// all three specializations would collide as redefinitions of
// Cpp2Ops<T, void>. std::enable_if_t resolves through a class template, so each
// second argument stays a distinct dependent type.
template <typename C, typename = void>
inline constexpr bool has_push_back_v = false;
template <typename C>
inline constexpr bool
    has_push_back_v<C, std::void_t<typename push_back_result<C>::type>> = true;

template <typename C, typename = void>
inline constexpr bool has_insert_key_v = false;
template <typename C>
inline constexpr bool
    has_insert_key_v<C, std::void_t<typename insert_key_result<C>::type>> =
        true;

template <typename C, typename = void>
inline constexpr bool has_subscript_key_v = false;
template <typename C>
inline constexpr bool has_subscript_key_v<
    C,
    std::void_t<typename subscript_key_result<C>::type>> = true;

// Strings have push_back. This keeps them out of the list specialization, which
// would otherwise be ambiguous with the string one.
template <typename C>
inline constexpr bool is_char_string_v = false;
template <typename Alloc>
inline constexpr bool
    is_char_string_v<std::basic_string<char, std::char_traits<char>, Alloc>> =
        true;

template <typename C, typename = void>
struct Reserver {
  static void reserve(C&, typename C::size_type) {}
};

template <typename C>
struct Reserver<C, std::void_t<typename reserve_result<C>::type>> {
  static void reserve(C& container, typename C::size_type size) {
    container.reserve(size);
  }
};

#if defined(__clang__) && __clang_major__ >= 17
#define FBTHRIFT_ALWAYS_INLINE_CALLSITE(...)            \
  do {                                                  \
    FOLLY_PUSH_WARNING                                  \
    FOLLY_CLANG_DISABLE_WARNING("-Wignored-attributes") \
    [[clang::always_inline]] __VA_ARGS__;               \
    FOLLY_POP_WARNING                                   \
  } while (false)
#else
#define FBTHRIFT_ALWAYS_INLINE_CALLSITE(...) \
  do {                                       \
    __VA_ARGS__;                             \
  } while (false)
#endif

// Cpp2Ops for a type that op::encode/op::decode serialize as Tag.
template <class T, class Tag>
class Cpp2OpsViaOp {
 public:
  using Type = T;
  static constexpr protocol::TType thriftType() {
    return op::typeTagToTType<Tag>;
  }
  template <class Protocol>
  FOLLY_ALWAYS_INLINE static uint32_t write(Protocol* prot, const Type* value) {
    FBTHRIFT_ALWAYS_INLINE_CALLSITE(
        return static_cast<uint32_t>(op::encode<Tag>(*prot, *value)));
  }
  template <class Protocol>
  FOLLY_ALWAYS_INLINE static void read(Protocol* prot, Type* value) {
    FBTHRIFT_ALWAYS_INLINE_CALLSITE(op::decode<Tag>(*prot, *value));
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    return static_cast<uint32_t>(
        op::serialized_size<false, Tag>(*prot, *value));
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    return static_cast<uint32_t>(op::serialized_size<true, Tag>(*prot, *value));
  }
};

#undef FBTHRIFT_ALWAYS_INLINE_CALLSITE

} // namespace detail

template <>
class Cpp2Ops<folly::fbstring>
    : public detail::Cpp2OpsViaOp<folly::fbstring, type::string_t> {};
template <class Alloc>
class Cpp2Ops<std::basic_string<char, std::char_traits<char>, Alloc>>
    : public detail::Cpp2OpsViaOp<
          std::basic_string<char, std::char_traits<char>, Alloc>,
          type::string_t> {};
template <>
class Cpp2Ops<bool> : public detail::Cpp2OpsViaOp<bool, type::bool_t> {};
template <>
class Cpp2Ops<int8_t> : public detail::Cpp2OpsViaOp<int8_t, type::byte_t> {};
template <>
class Cpp2Ops<int16_t> : public detail::Cpp2OpsViaOp<int16_t, type::i16_t> {};
template <>
class Cpp2Ops<int32_t> : public detail::Cpp2OpsViaOp<int32_t, type::i32_t> {};
template <>
class Cpp2Ops<int64_t> : public detail::Cpp2OpsViaOp<int64_t, type::i64_t> {};
template <>
class Cpp2Ops<uint8_t> : public detail::Cpp2OpsViaOp<uint8_t, type::byte_t> {};
template <>
class Cpp2Ops<uint16_t> : public detail::Cpp2OpsViaOp<uint16_t, type::i16_t> {};
template <>
class Cpp2Ops<uint32_t> : public detail::Cpp2OpsViaOp<uint32_t, type::i32_t> {};
template <>
class Cpp2Ops<uint64_t> : public detail::Cpp2OpsViaOp<uint64_t, type::i64_t> {};
template <>
class Cpp2Ops<float> : public detail::Cpp2OpsViaOp<float, type::float_t> {};
template <>
class Cpp2Ops<double> : public detail::Cpp2OpsViaOp<double, type::double_t> {};
template <class E>
class Cpp2Ops<E, typename std::enable_if<std::is_enum<E>::value>::type>
    : public detail::Cpp2OpsViaOp<E, type::enum_t<E>> {};

namespace detail {

template <class T, class Tag>
Tag viaOpTag(const Cpp2OpsViaOp<T, Tag>*);

template <class T>
using via_op_tag_t =
    decltype(viaOpTag(static_cast<const Cpp2Ops<T>*>(nullptr)));

// Serializes, inside a container that op serializes, an element whose Cpp2Ops
// does not forward to op: a Thrift class, through its generated methods as in
// generated container fields; a `cpp.indirection` type; or a type with a user
// specialization of Cpp2Ops.
template <class T>
struct Cpp2OpsElementAdapter {
  // Declared only, so that T is the native type of the adapted tag.
  template <class U>
  static T fromThrift(U&&);
  static const T& toThrift(const T& value) { return value; }
  // Elements are decoded into a new value, as Cpp2Ops always decoded them.
  static void clear(T&) {}

  template <class Tag, class Protocol>
  static uint32_t encode(Protocol& prot, const T& value) {
    return Cpp2Ops<T>::write(&prot, &value);
  }
  template <class Tag, class Protocol>
  static void decode(Protocol& prot, T& value) {
    Cpp2Ops<T>::read(&prot, &value);
  }
  template <bool ZeroCopy, class Tag, class Protocol>
  static uint32_t serializedSize(Protocol& prot, const T& value) {
    if constexpr (ZeroCopy) {
      return Cpp2Ops<T>::serializedSizeZC(&prot, &value);
    } else {
      return Cpp2Ops<T>::serializedSize(&prot, &value);
    }
  }
};

// A tag with wire type `Type`, for an element of type T that is not a Thrift
// class. Cpp2OpsElementAdapter serializes the element, so only the wire type
// of this tag matters; container tags have void_t elements so that nothing can
// use their native type.
template <protocol::TType Type, class T>
struct WireTypeTag;
template <class T>
struct WireTypeTag<protocol::T_BOOL, T> : std::type_identity<type::bool_t> {};
template <class T>
struct WireTypeTag<protocol::T_BYTE, T> : std::type_identity<type::byte_t> {};
template <class T>
struct WireTypeTag<protocol::T_I16, T> : std::type_identity<type::i16_t> {};
template <class T>
struct WireTypeTag<protocol::T_I32, T> : std::type_identity<type::i32_t> {};
template <class T>
struct WireTypeTag<protocol::T_I64, T> : std::type_identity<type::i64_t> {};
template <class T>
struct WireTypeTag<protocol::T_FLOAT, T> : std::type_identity<type::float_t> {};
template <class T>
struct WireTypeTag<protocol::T_DOUBLE, T> : std::type_identity<type::double_t> {
};
// binary_t, not string_t, so that op writes a map key of this type as Cpp2Ops
// does, without the alternative key form of strings.
template <class T>
struct WireTypeTag<protocol::T_STRING, T> : std::type_identity<type::binary_t> {
};
template <class T>
struct WireTypeTag<protocol::T_STRUCT, T>
    : std::type_identity<type::struct_t<T>> {};
template <class T>
struct WireTypeTag<protocol::T_LIST, T>
    : std::type_identity<type::list<type::void_t>> {};
template <class T>
struct WireTypeTag<protocol::T_SET, T>
    : std::type_identity<type::set<type::void_t>> {};
template <class T>
struct WireTypeTag<protocol::T_MAP, T>
    : std::type_identity<type::map<type::void_t, type::void_t>> {};

template <class T>
struct Cpp2OpsElementTag
    : std::type_identity<type::adapted<
          Cpp2OpsElementAdapter<T>,
          typename WireTypeTag<Cpp2Ops<T>::thriftType(), T>::type>> {};
// An unsigned integer gets the cpp_type tag of a `@cpp.Type{name = "uint32_t"}`
// field, so that op reads and writes its elements as the unsigned type, in bulk
// too.
template <class T>
  requires requires { typename via_op_tag_t<T>; }
struct Cpp2OpsElementTag<T>
    : std::conditional<
          std::is_integral_v<T> &&
              !std::is_same_v<T, type::native_type<via_op_tag_t<T>>>,
          type::cpp_type<T, via_op_tag_t<T>>,
          via_op_tag_t<T>> {};
template <class T>
  requires(
      is_thrift_class_v<T> &&
      !folly::is_detected_v<detect_indirection_fn_t, T> &&
      !requires { typename via_op_tag_t<T>; })
struct Cpp2OpsElementTag<T>
    : std::type_identity<
          type::adapted<Cpp2OpsElementAdapter<T>, type::infer_tag<T>>> {};

// The tag with which op serializes a container element of type T as Cpp2Ops<T>
// does.
template <class T>
using cpp2_ops_element_tag_t =
    typename Cpp2OpsElementTag<std::remove_cvref_t<T>>::type;

// Cpp2Ops reads a container whose wire element type differs from the C++ one
// as the C++ type, so a container element is read through its Cpp2Ops, which
// does the same, rather than through op, which skips it.
template <class Tag, class Protocol, class T>
void readCpp2OpsElement(Protocol& prot, T&& elem) {
  if constexpr (type::is_a_v<Tag, type::container_c>) {
    Cpp2Ops<std::remove_cvref_t<T>>::read(&prot, &elem);
  } else {
    op::detail::Decode<Tag>{}(prot, elem);
  }
}

} // namespace detail

template <class L>
class Cpp2Ops<
    L,
    std::enable_if_t<
        apache::thrift::detail::has_push_back_v<L> &&
        !apache::thrift::detail::is_char_string_v<L>>>
    : public detail::Cpp2OpsViaOp<
          L,
          type::list<detail::cpp2_ops_element_tag_t<typename L::value_type>>> {
  using ElemTag = detail::cpp2_ops_element_tag_t<typename L::value_type>;

 public:
  template <class Protocol>
  static void read(Protocol* prot, L* value) {
    op::detail::ListDecodeImpl<
        op::typeTagToTType<ElemTag>,
        op::detail::kIsUnadaptedNumber<ElemTag>,
        /*kReadsMismatchedElements=*/true>{}(*prot, *value, [&](auto&& elem) {
      detail::readCpp2OpsElement<ElemTag>(*prot, elem);
    });
  }
};

template <class S>
class Cpp2Ops<
    S,
    std::enable_if_t<apache::thrift::detail::has_insert_key_v<S>>> {
 private:
  template <typename C = S>
  std::enable_if_t<
      detail::alloc_should_propagate<C, typename C::key_type>,
      typename C::key_type> static defaultElement(C& c) {
    return typename C::key_type(c.get_allocator());
  }
  template <typename C = S>
  std::enable_if_t<
      !detail::alloc_should_propagate<C, typename C::key_type>,
      typename C::key_type> static defaultElement(C&) {
    return typename C::key_type{};
  }

 public:
  using Type = S;
  static constexpr protocol::TType thriftType() { return protocol::T_SET; }
  template <class Protocol>
  static uint32_t write(Protocol* prot, const Type* value) {
    using ElemType = typename Type::key_type;
    uint32_t xfer = 0;
    xfer += prot->writeSetBegin(Cpp2Ops<ElemType>::thriftType(), value->size());
    for (const auto& e : *value) {
      xfer += Cpp2Ops<ElemType>::write(prot, &e);
    }
    xfer += prot->writeSetEnd();
    return xfer;
  }
  template <class Protocol>
  static void read(Protocol* prot, Type* value) {
    using ElemType = typename Type::key_type;
    value->clear();
    uint32_t size;
    protocol::TType etype;
    prot->readSetBegin(etype, size);
    apache::thrift::detail::Reserver<Type>::reserve(*value, size);
    for (uint32_t i = 0; i < size; i++) {
      ElemType elem = defaultElement(*value);
      Cpp2Ops<ElemType>::read(prot, &elem);
      value->insert(std::move(elem));
    }
    prot->readSetEnd();
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    using ElemType = typename Type::key_type;
    uint32_t xfer = 0;
    xfer += prot->serializedSizeSetBegin(
        Cpp2Ops<ElemType>::thriftType(), value->size());
    for (const auto& e : *value) {
      xfer += Cpp2Ops<ElemType>::serializedSize(prot, &e);
    }
    xfer += prot->serializedSizeSetEnd();
    return xfer;
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    using ElemType = typename Type::key_type;
    uint32_t xfer = 0;
    xfer += prot->serializedSizeSetBegin(
        Cpp2Ops<ElemType>::thriftType(), value->size());
    for (const auto& e : *value) {
      xfer += Cpp2Ops<ElemType>::serializedSizeZC(prot, &e);
    }
    xfer += prot->serializedSizeSetEnd();
    return xfer;
  }
};

template <class M>
class Cpp2Ops<
    M,
    std::enable_if_t<apache::thrift::detail::has_subscript_key_v<M>>> {
 private:
  template <typename Map, typename ValueType>
  std::enable_if_t<
      detail::alloc_should_propagate_map<Map>,
      ValueType&> static emplaceKey(Map& m, typename Map::key_type&& key) {
    return m.emplace(std::move(key), detail::default_map_value(m))
        .first->second;
  }
  template <typename Map, typename ValueType>
  std::enable_if_t<
      !detail::alloc_should_propagate_map<Map>,
      ValueType&> static emplaceKey(Map& m, typename Map::key_type&& key) {
    return m[std::move(key)];
  }

 public:
  using Type = M;
  static constexpr protocol::TType thriftType() { return protocol::T_MAP; }
  template <class Protocol>
  static uint32_t write(Protocol* prot, const Type* value) {
    using KeyType = typename Type::key_type;
    using PairType = typename std::remove_cv<
        typename std::remove_reference<decltype(*value->begin())>::type>::type;
    using ValueType = std::remove_cvref_t<typename PairType::second_type>;
    uint32_t xfer = 0;
    xfer += prot->writeMapBegin(
        Cpp2Ops<KeyType>::thriftType(),
        Cpp2Ops<ValueType>::thriftType(),
        value->size());
    for (const auto& e : *value) {
      xfer += Cpp2Ops<KeyType>::write(prot, &e.first);
      xfer += Cpp2Ops<ValueType>::write(prot, &e.second);
    }
    xfer += prot->writeMapEnd();
    return xfer;
  }
  template <class Protocol>
  static void read(Protocol* prot, Type* value) {
    using KeyType = typename Type::key_type;
    // We do this dance with decltype rather than just using Type::mapped_type
    // because different map implementations (such as Google's dense_hash_map)
    // call it data_type.
    using PairType = typename std::remove_cv<
        typename std::remove_reference<decltype(*value->begin())>::type>::type;
    using ValueType = std::remove_cvref_t<typename PairType::second_type>;
    value->clear();
    uint32_t size;
    protocol::TType keytype, valuetype;
    prot->readMapBegin(keytype, valuetype, size);
    apache::thrift::detail::Reserver<Type>::reserve(*value, size);
    for (uint32_t i = 0; i < size; i++) {
      KeyType key = detail::default_map_key(*value);
      Cpp2Ops<KeyType>::read(prot, &key);
      ValueType& val = emplaceKey<Type, ValueType>(*value, std::move(key));
      Cpp2Ops<ValueType>::read(prot, &val);
    }
    prot->readMapEnd();
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    using KeyType = typename Type::key_type;
    using PairType = typename std::remove_cv<
        typename std::remove_reference<decltype(*value->begin())>::type>::type;
    using ValueType = std::remove_cvref_t<typename PairType::second_type>;
    uint32_t xfer = 0;
    xfer += prot->serializedSizeMapBegin(
        Cpp2Ops<KeyType>::thriftType(),
        Cpp2Ops<ValueType>::thriftType(),
        value->size());
    for (const auto& e : *value) {
      xfer += Cpp2Ops<KeyType>::serializedSize(prot, &e.first);
      xfer += Cpp2Ops<ValueType>::serializedSize(prot, &e.second);
    }
    xfer += prot->serializedSizeMapEnd();
    return xfer;
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    using KeyType = typename Type::key_type;
    using PairType = typename std::remove_cv<
        typename std::remove_reference<decltype(*value->begin())>::type>::type;
    using ValueType = std::remove_cvref_t<typename PairType::second_type>;
    uint32_t xfer = 0;
    xfer += prot->serializedSizeMapBegin(
        Cpp2Ops<KeyType>::thriftType(),
        Cpp2Ops<ValueType>::thriftType(),
        value->size());
    for (const auto& e : *value) {
      xfer += Cpp2Ops<KeyType>::serializedSizeZC(prot, &e.first);
      xfer += Cpp2Ops<ValueType>::serializedSizeZC(prot, &e.second);
    }
    xfer += prot->serializedSizeMapEnd();
    return xfer;
  }
};

template <>
class Cpp2Ops<folly::IOBuf>
    : public detail::Cpp2OpsViaOp<folly::IOBuf, type::binary_t> {};
template <>
class Cpp2Ops<IOBufChain>
    : public detail::Cpp2OpsViaOp<IOBufChain, type::binary_t> {};
template <>
class Cpp2Ops<std::unique_ptr<folly::IOBuf>>
    : public detail::
          Cpp2OpsViaOp<std::unique_ptr<folly::IOBuf>, type::binary_t> {};

template <class T>
class Cpp2Ops<
    T,
    std::enable_if_t<
        is_thrift_class_v<T> &&
        !folly::is_detected_v<detect_indirection_fn_t, T>>> {
 public:
  using Type = T;
  static constexpr protocol::TType thriftType() { return protocol::T_STRUCT; }
  template <class Protocol>
  static uint32_t write(Protocol* prot, const Type* value) {
    return value->write(prot);
  }
  template <class Protocol>
  static void read(Protocol* prot, Type* value) {
    detail::st::private_access::read_no_xfer_fn{}(*value, prot);
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    return value->serializedSize(prot);
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    return value->serializedSizeZC(prot);
  }
};

template <class T>
class Cpp2Ops<
    T,
    std::enable_if_t<folly::is_detected_v<detect_indirection_fn_t, T>>> {
 private:
  using S = std::remove_cvref_t<
      std::invoke_result_t<detail::apply_indirection_fn, T>>;

 public:
  using Type = T;
  static constexpr protocol::TType thriftType() {
    return Cpp2Ops<S>::thriftType();
  }
  template <class Protocol>
  static uint32_t write(Protocol* prot, const Type* value) {
    return Cpp2Ops<S>::write(prot, &apply_indirection(*value));
  }
  template <class Protocol>
  static void read(Protocol* prot, Type* value) {
    return Cpp2Ops<S>::read(prot, &apply_indirection(*value));
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    return Cpp2Ops<S>::serializedSize(prot, &apply_indirection(*value));
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    return Cpp2Ops<S>::serializedSizeZC(prot, &apply_indirection(*value));
  }
};

} // namespace thrift
} // namespace apache

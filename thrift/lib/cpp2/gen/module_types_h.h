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

#include <any>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <shared_mutex>
#include <type_traits>
#include <vector>

#include <folly/CPortability.h>
#include <folly/Indestructible.h>
#include <folly/SharedMutex.h>
#include <folly/Traits.h>
#include <folly/Utility.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/lang/cstring_view.h>
#include <thrift/lib/cpp2/Adapt.h>
#include <thrift/lib/cpp2/Adapter.h>
#include <thrift/lib/cpp2/FieldRef.h>
#include <thrift/lib/cpp2/Thrift.h>
#include <thrift/lib/cpp2/TypeClass.h>
#include <thrift/lib/cpp2/op/Clear.h>
#include <thrift/lib/cpp2/op/Encode.h>
#include <thrift/lib/cpp2/op/Get.h>
#include <thrift/lib/cpp2/protocol/Cpp2Ops.h>
#include <thrift/lib/cpp2/protocol/DebugProtocol.h>
#include <thrift/lib/cpp2/protocol/Protocol.h>
#include <thrift/lib/cpp2/protocol/TableBasedForwardTypes.h>
#include <thrift/lib/cpp2/type/Id.h>
#include <thrift/lib/cpp2/type/Tag.h>

#ifdef SWIG
#error SWIG
#endif

//  all members are logically private to fbthrift; external use is deprecated
#define APACHE_THRIFT_DEFINE_ACCESSOR(name)                  \
  template <>                                                \
  struct invoke_reffer<::apache::thrift::ident::name> {      \
    template <typename T>                                    \
    FOLLY_ERASE constexpr auto operator()(T&& t) const       \
        noexcept(noexcept(static_cast<T&&>(t).name##_ref())) \
            -> decltype(static_cast<T&&>(t).name##_ref()) {  \
      return static_cast<T&&>(t).name##_ref();               \
    }                                                        \
  }

namespace apache::thrift {
namespace detail {

template <typename T>
constexpr ptrdiff_t fieldOffset(std::int16_t fieldIndex);
template <typename T>
constexpr ptrdiff_t issetOffset(std::int16_t fieldIndex);
template <typename T>
constexpr ptrdiff_t unionTypeOffset();

// Specialized in generated code. Holds per-struct offset arrays as static
// members so each array is constant-evaluated exactly once; a function-local
// constexpr array would be re-materialized on every fieldOffset/issetOffset
// call during constant evaluation of the StructInfo table, making its
// initialization O(fields^2) and overflowing clang's constexpr step limit
// for structs with thousands of fields.
template <typename T>
struct OffsetTables;

template <typename Ident, typename Adapter, FieldId Id, typename Ref>
struct wrapped_struct_argument {
  static_assert(std::is_reference_v<Ref>, "not a reference");
  Ref ref;
  FOLLY_ERASE explicit wrapped_struct_argument(Ref ref_)
      : ref(static_cast<Ref>(ref_)) {}
};

template <typename Ident, typename Adapter, FieldId Id, typename T>
struct wrapped_struct_argument<Ident, Adapter, Id, std::initializer_list<T>> {
  std::initializer_list<T> ref;
  FOLLY_ERASE explicit wrapped_struct_argument(std::initializer_list<T> list)
      : ref(list) {}
};

template <
    typename Ident,
    typename Adapter = void,
    FieldId Id = static_cast<FieldId>(0),
    typename T>
FOLLY_ERASE
    wrapped_struct_argument<Ident, Adapter, Id, std::initializer_list<T>>
    wrap_struct_argument(std::initializer_list<T> value) {
  return wrapped_struct_argument<Ident, Adapter, Id, std::initializer_list<T>>(
      value);
}

template <
    typename Ident,
    typename Adapter = void,
    FieldId Id = static_cast<FieldId>(0),
    typename T>
FOLLY_ERASE wrapped_struct_argument<Ident, Adapter, Id, T&&>
wrap_struct_argument(T&& value) {
  return wrapped_struct_argument<Ident, Adapter, Id, T&&>(
      static_cast<T&&>(value));
}

template <typename Adapter, FieldId Id, typename F, typename T, typename S>
FOLLY_ERASE std::enable_if_t<std::is_void_v<Adapter>> assign_struct_field(
    F f, T&& t, S&) {
  f = static_cast<T&&>(t);
}
template <typename Adapter, FieldId Id, typename F, typename T, typename S>
FOLLY_ERASE void assign_struct_field(std::unique_ptr<F>& f, T&& t, S&) {
  f = std::make_unique<std::remove_cvref_t<T>>(static_cast<T&&>(t));
}
template <typename Adapter, FieldId Id, typename F, typename T, typename S>
FOLLY_ERASE void assign_struct_field(std::shared_ptr<F>& f, T&& t, S&) {
  f = std::make_shared<std::remove_cvref_t<T>>(static_cast<T&&>(t));
}
template <typename Adapter, FieldId Id, typename F, typename T, typename S>
FOLLY_ERASE std::enable_if_t<!std::is_void_v<Adapter>> assign_struct_field(
    F f, T&& t, S& s) {
  f = ::apache::thrift::adapt_detail::
      fromThriftField<Adapter, folly::to_underlying(Id)>(
          static_cast<T&&>(t), s);
}

template <
    typename Struct,
    typename... Ident,
    typename... Adapter,
    FieldId... Id,
    typename... T>
FOLLY_ERASE constexpr Struct make_structured_constant(
    wrapped_struct_argument<Ident, Adapter, Id, T>... arg) {
  using _ = int[];
  Struct s;
  void(
      _{0,
        (void(assign_struct_field<Adapter, Id>(
             access_field<Ident>(s), static_cast<T>(arg.ref), s)),
         0)...});
  return s;
}

// Compatibility for checked-in generated and fake headers that still import
// these legacy helper names. New generated C++20 ordering should not depend on
// them.
template <typename T, std::enable_if_t<st::IsThriftClass<T>{}, int> = 0>
constexpr bool operator!=(const T & lhs, const T & rhs) {
  return !(lhs == rhs);
}
template <typename T, std::enable_if_t<st::IsThriftClass<T>{}, int> = 0>
constexpr bool operator>(const T & lhs, const T & rhs) {
  return rhs < lhs;
}
template <typename T, std::enable_if_t<st::IsThriftClass<T>{}, int> = 0>
constexpr bool operator<=(const T & lhs, const T & rhs) {
  return !(rhs < lhs);
}
template <typename T, std::enable_if_t<st::IsThriftClass<T>{}, int> = 0>
constexpr bool operator>=(const T & lhs, const T & rhs) {
  return !(lhs < rhs);
}

namespace st {

#if !FOLLY_MOBILE
using DeserializationMutex = folly::SharedMutex;
#else
using DeserializationMutex = std::shared_timed_mutex; // C++14
#endif

} // namespace st

} // namespace detail

namespace adapt_detail {

template <typename Tag>
struct TagAdapter {
  using type = void;
};
template <typename Adapter, typename Tag>
struct TagAdapter<type::adapted<Adapter, Tag>> {
  using type = Adapter;
  // The type tag of the value the adapter adapts.
  using thrift_tag = Tag;
};
template <typename T, typename Tag>
struct TagAdapter<type::cpp_type<T, Tag>> : TagAdapter<Tag> {};

// The adapter that the type tag of field `FieldId` of `Struct` names, or void.
template <typename Struct, int16_t FieldId>
using field_adapter_t =
    typename TagAdapter<op::get_type_tag<Struct, field_id<FieldId>>>::type;

// Like the overloads that name the adapter, with the field's adapter taken from
// its type tag.

template <int16_t FieldId, typename T, typename Struct>
constexpr void construct(T& field, Struct& object) {
  using Adapter = field_adapter_t<Struct, FieldId>;
  if constexpr (!std::is_void_v<Adapter>) {
    construct<Adapter, FieldId>(field, object);
  }
}

// Like `construct`, for a `@cpp.Ref`, `@thrift.Box` or `@thrift.InternBox`
// field, whose adapted value is the pointee. An optional field's pointer may
// be null.
template <int16_t FieldId, typename Ptr, typename Struct>
constexpr void construct_pointee(Ptr& field, Struct& object) {
  using Adapter = field_adapter_t<Struct, FieldId>;
  if constexpr (!std::is_void_v<Adapter>) {
    if constexpr (detail::qualifier::is_cpp_ref_field_optional<
                      Struct,
                      field_id<FieldId>>::value) {
      if (!field) {
        return;
      }
    }
    construct<Adapter, FieldId>(*field, object);
  }
}

// Clears the field with its adapter, if it has one, else with `op::clear`.
template <int16_t FieldId, typename T, typename Struct>
constexpr void clear(T& field, Struct& object) {
  using Adapter = field_adapter_t<Struct, FieldId>;
  if constexpr (!std::is_void_v<Adapter>) {
    clear<Adapter, FieldId>(field, object);
  } else {
    op::clear<op::get_type_tag<Struct, field_id<FieldId>>>(field);
  }
}

// Clears the field with its adapter, if it has one. Otherwise assigns
// `makeDefault()`, the value generated code clears the field to.
template <int16_t FieldId, typename T, typename Struct, typename MakeDefault>
constexpr void clear(T& field, Struct& object, MakeDefault makeDefault) {
  using Adapter = field_adapter_t<Struct, FieldId>;
  if constexpr (!std::is_void_v<Adapter>) {
    clear<Adapter, FieldId>(field, object);
  } else {
    field = makeDefault();
  }
}

// Checks the adapter of each field whose type tag names one.
template <typename Struct>
void validateFieldAdapters() {
  op::for_each_ordinal<Struct>([](auto ord) {
    using Ord = decltype(ord);
    using Tag = TagAdapter<op::get_type_tag<Struct, Ord>>;
    if constexpr (!std::is_void_v<typename Tag::type>) {
      validateFieldAdapter<
          typename Tag::type,
          folly::to_underlying(op::get_field_id_v<Struct, Ord>),
          type::native_type<typename Tag::thrift_tag>,
          Struct>();
    }
  });
}

} // namespace adapt_detail

namespace ident {
template <class T>
void __fbthrift_check_whether_type_is_ident_via_adl(T&&);
}

} // namespace apache::thrift

namespace apache::thrift::detail::annotation {

inline const std::vector<std::any>& empty_annotations() {
  static const folly::Indestructible<std::vector<std::any>> ret;
  return *ret;
}

template <class Struct>
const std::vector<std::any>& field_annotation_values(FieldId) {
  // @lint-ignore CLANGTIDY bugprone-sizeof-expression
  static_assert(sizeof(Struct) >= 0, "Struct must be a complete type");
  return empty_annotations();
}

template <class Struct>
const std::vector<std::any>& struct_annotation_values() {
  // @lint-ignore CLANGTIDY bugprone-sizeof-expression
  static_assert(sizeof(Struct) >= 0, "Struct must be a complete type");
  return empty_annotations();
}

template <class T>
inline constexpr bool is_runtime_annotation =
    decltype(detail::st::struct_private_access::
                 __fbthrift_cpp2_is_runtime_annotation<T>())::value;
} // namespace apache::thrift::detail::annotation

namespace apache::thrift {

/// Get the field annotation. If Struct.Ident doesn't have the corresponding
/// Annotation, returns nullptr.
///
/// For example, for the following thrift file
///
///     @thrift.RuntimeAnnotation
///     @scope.Field
///     struct Oncall {
///       1: string name;
///     }
///
///     @thrift.RuntimeAnnotation
///     @scope.Struct
///     @scope.Field
///     struct Doc {
///       1: string text;
///     }
///
///     @thrift.RuntimeAnnotation
///     @scope.Field
///     struct Sensitive {}
///
///     @scope.Field
///     struct Other {}
///
///     @Doc{text="I am a struct"}
///     struct MyStruct {
///       @Oncall{name = "thrift"}
///       @Sensitive
///       @Other
///       1: string field;
///     }
///
/// We can write the following code.
///
///     // `Oncall` annotation exists on MyStruct.field
///     assert(get_field_annotation<Oncall, MyStruct, ident::field>());
///
///     // Check the value of `Oncall` annotation on MyStruct.field
///     assert(*get_field_annotation<Oncall, MyStruct, ident::field>() ==
///            Oncall{"thrift"});
///
///     // Build failure since `Other` is not marked with
///     @thrift.RuntimeAnnotation.
///     get_field_annotation<Other, MyStruct, ident::field>;
///
template <class Annotation, class Struct, class Id>
const Annotation* get_field_annotation() {
  using detail::annotation::field_annotation_values;
  using detail::annotation::is_runtime_annotation;
  static_assert(
      is_runtime_annotation<Annotation>,
      "Annotation is not annotated with @thrift.RuntimeAnnotation.");
  static_assert(
      op::get_ordinal<Struct, Id>::value != static_cast<FieldOrdinal>(0),
      "Id not found in Struct.");
  static_assert(
      is_thrift_class_v<Struct>,
      "Struct is not a Thrift struct, union, or exception.");

  static const Annotation* ret = []() -> const Annotation* {
    for (const std::any& v :
         field_annotation_values<Struct>(op::get_field_id<Struct, Id>::value)) {
      if (auto* p = std::any_cast<Annotation>(&v)) {
        return p;
      }
    }
    return nullptr;
  }();

  return ret;
}

/// Get the struct/union/exception annotation. If Struct doesn't have the
/// corresponding Annotation, returns nullptr.
///
/// For example, for the following thrift file
///
///     @thrift.RuntimeAnnotation
///     @scope.Struct
///     struct Doc {
///       1: string text;
///     }
///
///     @thrift.RuntimeAnnotation
///     @scope.Struct
///     struct Version {
///       1: i32 major;
///       2: i32 minor;
///     }
///
///     @scope.Struct
///     struct Other {}
///
///     @Doc{text="I am a struct"}
///     @Version{major=1, minor=0}
///     struct MyStruct {
///       1: string field;
///     }
///
///     @Doc{text="I am a union"}
///     union MyUnion {
///       1: string str_field;
///       2: i32 int_field;
///     }
///
///     @Version{major=2, minor=1}
///     exception MyException {
///       1: string message;
///     }
///
/// We can write the following code.
///
///     // `Doc` annotation exists on MyStruct
///     assert(get_struct_annotation<Doc, MyStruct>());
///
///     // Check the value of `Doc` annotation on MyStruct
///     assert(*get_struct_annotation<Doc, MyStruct>() ==
///            Doc{"I am a struct"});
///
///     // Works for unions too
///     assert(*get_struct_annotation<Doc, MyUnion>() ==
///            Doc{"I am a union"});
///
///     // Works for exceptions too
///     assert(*get_struct_annotation<Version, MyException>() ==
///            Version{2, 1});
///
///     // Build failure since `Other` is not marked with
///     @thrift.RuntimeAnnotation.
///     get_struct_annotation<Other, MyStruct>;
///
template <class Annotation, class Struct>
const Annotation* get_struct_annotation() {
  using detail::annotation::is_runtime_annotation;
  using detail::annotation::struct_annotation_values;
  static_assert(
      is_runtime_annotation<Annotation>,
      "Annotation is not annotated with @thrift.RuntimeAnnotation.");
  static_assert(
      is_thrift_class_v<Struct>,
      "Struct is not a Thrift struct, union, or exception.");

  static const Annotation* ret = []() -> const Annotation* {
    for (const std::any& v : struct_annotation_values<Struct>()) {
      if (auto* p = std::any_cast<Annotation>(&v)) {
        return p;
      }
    }
    return nullptr;
  }();

  return ret;
}

/// Get the enum annotation. If Enum doesn't have the corresponding Annotation,
/// returns nullptr.
///
/// For example, for the following thrift file
///
///     @thrift.RuntimeAnnotation
///     @scope.Enum
///     struct Doc {
///       1: string text;
///     }
///
///     @scope.Enum
///     struct Other {}
///
///     @Doc{text="I am an enum"}
///     enum MyEnum {
///       VALUE = 1,
///     }
///
/// We can write the following code.
///
///     // `Doc` annotation exists on MyEnum
///     assert(get_enum_annotation<Doc, MyEnum>());
///
///     // Check the value of `Doc` annotation on MyEnum
///     assert(*get_enum_annotation<Doc, MyEnum>() ==
///            Doc{"I am an enum"});
///
///     // Build failure since `Other` is not marked with
///     @thrift.RuntimeAnnotation.
///     get_enum_annotation<Other, MyEnum>;
///
template <class Annotation, class Enum>
const Annotation* get_enum_annotation() {
  using detail::annotation::is_runtime_annotation;
  static_assert(
      is_runtime_annotation<Annotation>,
      "Annotation is not annotated with @thrift.RuntimeAnnotation.");
  static_assert(util::is_thrift_enum_v<Enum>, "Enum is not a Thrift enum.");

  static const Annotation* ret = []() -> const Annotation* {
    for (const std::any& v : TEnumTraits<Enum>::annotations()) {
      if (auto* p = std::any_cast<Annotation>(&v)) {
        return p;
      }
    }
    return nullptr;
  }();

  return ret;
}

/// Get the enum value annotation. If Enum value doesn't have the corresponding
/// Annotation, returns nullptr.
///
/// For example, for the following thrift file
///
///     @thrift.RuntimeAnnotation
///     @scope.EnumValue
///     struct Doc {
///       1: string text;
///     }
///
///     @scope.EnumValue
///     struct Other {}
///
///     enum MyEnum {
///       @Doc{text="I am an enum value"}
///       VALUE = 1,
///     }
///
/// We can write the following code.
///
///     // `Doc` annotation exists on MyEnum::VALUE
///     assert(get_enum_value_annotation<Doc, MyEnum>(MyEnum::VALUE));
///
///     // Check the value of `Doc` annotation on MyEnum::VALUE
///     assert(*get_enum_value_annotation<Doc, MyEnum>(MyEnum::VALUE) ==
///            Doc{"I am an enum"});
///
///     // Build failure since `Other` is not marked with
///     @thrift.RuntimeAnnotation.
///     get_enum_value_annotation<Other, MyEnum>;
///
template <class Annotation, class Enum>
const Annotation* get_enum_value_annotation(Enum value) {
  using detail::annotation::is_runtime_annotation;
  static_assert(
      is_runtime_annotation<Annotation>,
      "Annotation is not annotated with @thrift.RuntimeAnnotation.");
  static_assert(util::is_thrift_enum_v<Enum>, "Enum is not a Thrift enum.");

  // TODO(dokwon): Consider creating static local variable to cache lookup.
  for (const std::any& v : TEnumTraits<Enum>::enumValueAnnotations(value)) {
    if (auto* p = std::any_cast<Annotation>(&v)) {
      return p;
    }
  }
  return nullptr;
}

/// Check if a struct/union/exception has a specific annotation at compile time,
/// for example:
///
/// * has_struct_annotation<EventDef, MyStruct>() == true
///   // Returns true if MyStruct has an EventDef annotation
///
template <typename Annotation, typename Struct>
constexpr bool has_struct_annotation() {
  static_assert(
      decltype(detail::st::struct_private_access::
                   __fbthrift_cpp2_is_runtime_annotation<Annotation>())::value,
      "Annotation is not annotated with @thrift.RuntimeAnnotation.");
  static_assert(
      is_thrift_class_v<Struct>,
      "Struct is not a Thrift struct, union, or exception.");
  return detail::st::struct_private_access::
      __fbthrift_has_struct_annotation<Struct, Annotation>();
}

/// Check if a field has a specific annotation at compile time, for example:
///
/// * has_field_annotation<EventDef, MyStruct, ident::field>() == true
///   // Returns true if field in MyStruct has an EventDef annotation
///
template <
    typename Annotation,
    typename Struct,
    typename Id,
    typename FieldId = op::get_field_id<Struct, Id>>
constexpr bool has_field_annotation() {
  static_assert(
      decltype(detail::st::struct_private_access::
                   __fbthrift_cpp2_is_runtime_annotation<Annotation>())::value,
      "Annotation is not annotated with @thrift.RuntimeAnnotation.");
  static_assert(
      op::get_ordinal<Struct, Id>::value != static_cast<FieldOrdinal>(0),
      "Id not found in Struct.");

  return detail::st::struct_private_access::
      __fbthrift_has_field_annotation<Struct, FieldId, Annotation>();
}
} // namespace apache::thrift

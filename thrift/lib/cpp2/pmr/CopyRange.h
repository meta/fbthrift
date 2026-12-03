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

#include <concepts>
#include <cstddef>
#include <ranges>
#include <type_traits>
#include <utility>

#include <folly/Traits.h>

namespace apache::thrift::pmr {

namespace detail {

// Maps hold std::pair<const K, V>. Inserting a std::pair<K, V> lets the map
// move the converted key into its node instead of copying it.
template <class T>
struct CopyRangeElement {
  using type = T;
};
template <class K, class V>
struct CopyRangeElement<std::pair<const K, V>> {
  using type = std::pair<K, V>;
};

template <class T>
using copy_range_element_t = typename CopyRangeElement<T>::type;

// Allocator-aware strings and containers that can be filled element by
// element. std::initializer_list, std::string_view and std::span are not
// among them, so assigning a copyRange to a string or container is not
// ambiguous.
template <class C>
concept CopyRangeTarget = std::is_class_v<C> &&
    requires {
      typename C::allocator_type;
      typename C::value_type;
    } && std::default_initializable<C> &&
    requires(C& c, copy_range_element_t<typename C::value_type>&& e) {
      c.insert(c.end(), std::move(e));
    };

template <class C>
concept Reservable = requires(C& c) { c.reserve(std::size_t{}); };

template <class To, class From>
constexpr bool copyConvertible() {
  if constexpr (CopyRangeTarget<To> && std::ranges::input_range<const From>) {
    return copyConvertible<
        copy_range_element_t<typename To::value_type>,
        std::ranges::range_value_t<const From>>();
  } else if constexpr (
      folly::is_instantiation_of_v<std::pair, To> &&
      folly::is_instantiation_of_v<std::pair, From>) {
    return copyConvertible<
               std::remove_const_t<typename To::first_type>,
               std::remove_const_t<typename From::first_type>>() &&
        copyConvertible<typename To::second_type, typename From::second_type>();
  } else {
    return std::is_same_v<To, From>;
  }
}

template <class To, class From>
To copyConvert(const From& from) {
  if constexpr (CopyRangeTarget<To> && std::ranges::input_range<const From>) {
    using FromElement = std::ranges::range_value_t<const From>;
    using FromIterator = std::ranges::iterator_t<const From>;
    if constexpr (
        std::is_same_v<typename To::value_type, FromElement> &&
        std::ranges::common_range<const From> &&
        std::is_constructible_v<To, FromIterator, FromIterator>) {
      return To(std::ranges::begin(from), std::ranges::end(from));
    } else {
      To to;
      if constexpr (std::ranges::sized_range<const From> && Reservable<To>) {
        to.reserve(std::ranges::size(from));
      }
      for (auto&& element : from) {
        to.insert(
            to.end(),
            copyConvert<
                copy_range_element_t<typename To::value_type>,
                FromElement>(element));
      }
      return to;
    }
  } else if constexpr (folly::is_instantiation_of_v<std::pair, To>) {
    return To(
        copyConvert<
            std::remove_const_t<typename To::first_type>,
            std::remove_const_t<typename From::first_type>>(from.first),
        copyConvert<typename To::second_type, typename From::second_type>(
            from.second));
  } else {
    return from;
  }
}

template <class R>
class CopyRange {
 public:
  explicit CopyRange(const R& range) noexcept : range_(range) {}
  CopyRange(const CopyRange&) = delete;
  CopyRange(CopyRange&&) = delete;
  CopyRange& operator=(const CopyRange&) = delete;
  CopyRange& operator=(CopyRange&&) = delete;
  ~CopyRange() = default;

  template <class C>
    requires CopyRangeTarget<C> && (copyConvertible<C, R>())
  /* implicit */ operator C() && {
    return copyConvert<C, R>(range_);
  }

 private:
  const R& range_;
};

} // namespace detail

/**
 * Copies a string or container into another string or container type. For
 * example, it turns a field that @cpp.Arena made a std::pmr::vector<int64_t>
 * into the std::vector<int64_t> that existing code expects, or the reverse:
 *
 *   std::vector<int64_t> tags = copyRange(*widget.tags());
 *   sum(copyRange(*widget.tags()));  // void sum(const std::vector<int64_t>&)
 *   widget.tags() = copyRange(tags);
 *
 * The result converts to any string or container type C that has
 * C::allocator_type, such as the std, std::pmr and folly strings and
 * containers. Nested strings and containers, and map keys and values, are
 * converted the same way. Other elements must have the same type in both, so
 * copyRange never narrows a number. C is built with a default-constructed
 * allocator: a std::pmr type uses std::pmr::get_default_resource().
 *
 * Spell out the target type. The result refers to `range` and converts only as
 * an rvalue, as in the examples above. `auto copy = copyRange(range)` is not
 * supported: `copy` doesn't convert, and `std::move(copy)` would read through a
 * reference that dangles if `range` was a temporary.
 *
 * C arrays are rejected, so `copyRange("abc")` doesn't copy the trailing '\0'.
 *
 * Assigning the result to a container that uses another memory resource, such
 * as a @cpp.Arena field of a struct on an arena, copies twice: into a
 * container on the default resource, and from there into the target.
 */
template <class R>
  requires std::ranges::input_range<const R> && (!std::is_array_v<R>)
[[nodiscard]] detail::CopyRange<R> copyRange(const R& range) noexcept {
  return detail::CopyRange<R>(range);
}

} // namespace apache::thrift::pmr

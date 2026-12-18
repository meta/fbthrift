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
#include <compare>
#include <cstddef>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <memory_resource>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include <folly/lang/Exception.h>

namespace apache::thrift::pmr {

/**
 * A string that keeps short strings inline and takes longer ones from its
 * std::pmr::memory_resource. Its implementation is closer to folly::fbstring
 * than libstdc++'s std::pmr::string, and follows libc++'s std::string. How many
 * chars fit inline is an implementation detail and may change.
 *
 * Its allocator behaves like std::pmr::string's: a copy uses
 * std::pmr::get_default_resource() unless given an allocator, a move keeps the
 * source's resource, and assignment and swap never change the resource, so
 * they copy the chars when the two resources differ.
 *
 * The chars are always followed by '\0'. It has the std::string members that
 * serializers and most callers need; for the others, use its conversion to
 * std::string_view.
 */
class CompactString {
 public:
  using allocator_type = std::pmr::polymorphic_allocator<char>;
  using traits_type = std::char_traits<char>;
  using value_type = char;
  using size_type = std::size_t;
  using difference_type = std::ptrdiff_t;
  using reference = char&;
  using const_reference = const char&;
  using pointer = char*;
  using const_pointer = const char*;
  using iterator = char*;
  using const_iterator = const char*;

  CompactString() noexcept : CompactString(allocator_type()) {}

  explicit CompactString(const allocator_type& alloc) noexcept : alloc_(alloc) {
    setEmpty();
  }

  /* implicit */ CompactString(
      const char* s, const allocator_type& alloc = allocator_type())
      : CompactString(s, traits_type::length(s), alloc) {}

  CompactString(
      const char* s,
      size_type n,
      const allocator_type& alloc = allocator_type())
      : alloc_(alloc) {
    if (n <= kMaxShort) {
      traits_type::copy(rep_.s.data, s, n);
      setShortSize(n);
    } else {
      char* const p = allocate(n);
      traits_type::copy(p, s, n);
      p[n] = '\0';
      setLong(p, n, n);
    }
  }

  explicit CompactString(
      std::string_view s, const allocator_type& alloc = allocator_type())
      : CompactString(s.data(), s.size(), alloc) {}

  CompactString(
      size_type n, char c, const allocator_type& alloc = allocator_type())
      : CompactString(alloc) {
    reserve(n);
    append(n, c);
  }

  template <std::input_iterator It, std::sentinel_for<It> End>
  CompactString(
      It first, End last, const allocator_type& alloc = allocator_type())
      : CompactString(alloc) {
    if constexpr (
        std::contiguous_iterator<It> && std::sized_sentinel_for<End, It> &&
        std::is_same_v<std::iter_value_t<It>, char>) {
      append(std::to_address(first), static_cast<size_type>(last - first));
    } else {
      if constexpr (std::sized_sentinel_for<End, It>) {
        reserve(static_cast<size_type>(last - first));
      }
      for (; first != last; ++first) {
        push_back(*first);
      }
    }
  }

  CompactString(const CompactString& other)
      : CompactString(other, allocator_type()) {}

  CompactString(const CompactString& other, const allocator_type& alloc)
      : CompactString(other.data(), other.size(), alloc) {}

  CompactString(CompactString&& other) noexcept : alloc_(other.alloc_) {
    takeChars(other);
  }

  CompactString(CompactString&& other, const allocator_type& alloc)
      : CompactString(alloc) {
    *this = std::move(other);
  }

  ~CompactString() { freeBuffer(); }

  // `assign` handles `other` being this string.
  CompactString& operator=(const CompactString& other) {
    return assign(other.data(), other.size());
  }

  // Not noexcept, like std::pmr::string's: it copies when the resources
  // differ.
  // NOLINTNEXTLINE(performance-noexcept-move-constructor)
  CompactString& operator=(CompactString&& other) {
    if (this == &other) {
      return *this;
    }
    if (alloc_ != other.alloc_) {
      return assign(other.data(), other.size());
    }
    freeBuffer();
    takeChars(other);
    return *this;
  }

  CompactString& operator=(std::string_view s) { return assign(s); }
  CompactString& operator=(const char* s) { return assign(s); }
  CompactString& operator=(std::initializer_list<char> s) {
    return assign(s.begin(), s.size());
  }

  allocator_type get_allocator() const noexcept { return alloc_; }

  const char* data() const noexcept {
    return isLong() ? rep_.l.data : rep_.s.data;
  }
  char* data() noexcept { return isLong() ? rep_.l.data : rep_.s.data; }
  const char* c_str() const noexcept { return data(); }

  size_type size() const noexcept {
    return isLong() ? rep_.l.size : rep_.s.size;
  }
  size_type length() const noexcept { return size(); }
  bool empty() const noexcept { return size() == 0; }

  size_type capacity() const noexcept {
    return isLong() ? rep_.l.capacity : kMaxShort;
  }
  static constexpr size_type max_size() noexcept { return kMaxCapacity; }

  iterator begin() noexcept { return data(); }
  const_iterator begin() const noexcept { return data(); }
  const_iterator cbegin() const noexcept { return data(); }
  iterator end() noexcept { return data() + size(); }
  const_iterator end() const noexcept { return data() + size(); }
  const_iterator cend() const noexcept { return end(); }

  char& operator[](size_type i) noexcept { return data()[i]; }
  const char& operator[](size_type i) const noexcept { return data()[i]; }
  char& front() noexcept { return data()[0]; }
  const char& front() const noexcept { return data()[0]; }
  char& back() noexcept { return data()[size() - 1]; }
  const char& back() const noexcept { return data()[size() - 1]; }

  /* implicit */ operator std::string_view() const noexcept {
    return {data(), size()};
  }

  void clear() noexcept { setSize(0); }

  void reserve(size_type n) {
    if (n > capacity()) {
      reallocate(n);
    }
  }

  // Leaves new chars uninitialized, for folly::resizeWithoutInitialization.
  void resize_without_initialization(size_type n) {
    if (!isLong() && n <= kMaxShort) {
      setShortSize(n);
      return;
    }
    reserve(n);
    setSize(n);
  }

  void resize(size_type n, char c = '\0') {
    const size_type oldSize = size();
    if (n <= oldSize) {
      setSize(n);
    } else {
      append(n - oldSize, c);
    }
  }

  CompactString& assign(const char* s, size_type n) {
    if (!isLong() && n <= kMaxShort) {
      // `s` may point into this string.
      traits_type::move(rep_.s.data, s, n);
      setShortSize(n);
      return *this;
    }
    return assignSlow(s, n);
  }
  CompactString& assign(std::string_view s) {
    return assign(s.data(), s.size());
  }

  CompactString& append(const char* s, size_type n) {
    if (!isLong()) {
      const size_type oldSize = rep_.s.size;
      if (n <= kMaxShort - oldSize) {
        // Chars of this string at `s` end before `oldSize`, so they don't
        // overlap the destination.
        traits_type::copy(rep_.s.data + oldSize, s, n);
        setShortSize(oldSize + n);
        return *this;
      }
    }
    return appendSlow(s, n);
  }
  CompactString& append(std::string_view s) {
    return append(s.data(), s.size());
  }
  CompactString& append(size_type n, char c) {
    if (!isLong()) {
      const size_type oldSize = rep_.s.size;
      if (n <= kMaxShort - oldSize) {
        traits_type::assign(rep_.s.data + oldSize, n, c);
        setShortSize(oldSize + n);
        return *this;
      }
    }
    return appendSlow(n, c);
  }

  CompactString& operator+=(std::string_view s) { return append(s); }
  CompactString& operator+=(char c) {
    push_back(c);
    return *this;
  }
  CompactString& operator+=(std::initializer_list<char> s) {
    return append(s.begin(), s.size());
  }

  void push_back(char c) { append(1, c); }

  void pop_back() noexcept { setSize(size() - 1); }

  iterator insert(const_iterator pos, char c) {
    const auto offset = static_cast<size_type>(pos - data());
    const size_type oldSize = size();
    if (oldSize == capacity()) {
      reallocate(grownCapacity(oldSize, 1));
    }
    char* const p = data();
    traits_type::move(p + offset + 1, p + offset, oldSize - offset);
    p[offset] = c;
    setSize(oldSize + 1);
    return p + offset;
  }

  // NOLINTNEXTLINE(facebook-hte-MissingSwapNoExceptDeclaration)
  void swap(CompactString& other) {
    if (alloc_ == other.alloc_) {
      std::swap(rep_, other.rep_);
      return;
    }
    // Only the first two steps can throw, and neither changes `*this`.
    CompactString forThis(other, alloc_);
    other = std::move(*this);
    *this = std::move(forThis);
  }
  // NOLINTNEXTLINE(facebook-hte-MissingSwapNoExceptDeclaration)
  friend void swap(CompactString& a, CompactString& b) { a.swap(b); }

  // Compare with CompactString, C strings, and through std::string_view with
  // std::string and folly::fbstring, on either side. Each has its own overload
  // so that no comparison is ambiguous.
  friend bool operator==(
      const CompactString& a, const CompactString& b) noexcept {
    return std::string_view(a) == std::string_view(b);
  }
  friend bool operator==(const CompactString& a, std::string_view b) noexcept {
    return std::string_view(a) == b;
  }
  friend bool operator==(const CompactString& a, const char* b) noexcept {
    return std::string_view(a) == b;
  }
  friend std::strong_ordering operator<=>(
      const CompactString& a, const CompactString& b) noexcept {
    return std::string_view(a) <=> std::string_view(b);
  }
  friend std::strong_ordering operator<=>(
      const CompactString& a, std::string_view b) noexcept {
    return std::string_view(a) <=> b;
  }
  friend std::strong_ordering operator<=>(
      const CompactString& a, const char* b) noexcept {
    return std::string_view(a) <=> b;
  }

  friend std::string_view format_as(const CompactString& s) noexcept {
    return s;
  }
  friend std::ostream& operator<<(std::ostream& os, const CompactString& s) {
    return os << std::string_view(s);
  }

 private:
  // As in libc++, the first bit of the first byte tells the two layouts apart:
  // compilers allocate bit-fields from the lowest bit on little-endian
  // platforms and from the highest on big-endian ones.
  struct Long {
    size_type isLong : 1;
    size_type capacity : 8 * sizeof(size_type) - 1;
    size_type size;
    char* data;
  };
  static constexpr size_type kMaxShort = sizeof(Long) - 2;
  struct Short {
    unsigned char isLong : 1;
    unsigned char size : 7;
    char data[kMaxShort + 1];
  };
  union Rep {
    Short s;
    Long l;
  };
  static_assert(sizeof(Rep) == sizeof(Long));
  static constexpr size_type kMaxCapacity =
      (size_type{1} << (8 * sizeof(size_type) - 1)) - 1;

  // Fast paths check this byte before loading a word of `l`: the byte stores
  // of setShortSize() can't be forwarded to a word load, which would stall.
  bool isLong() const noexcept { return rep_.s.isLong; }

  void setEmpty() noexcept { rep_.s = Short{}; }

  void setShortSize(size_type n) noexcept {
    rep_.s.isLong = 0;
    rep_.s.size = static_cast<unsigned char>(n);
    rep_.s.data[n] = '\0';
  }
  void setLong(char* p, size_type n, size_type capacity) noexcept {
    rep_.l.isLong = 1;
    rep_.l.capacity = capacity;
    rep_.l.size = n;
    rep_.l.data = p;
  }
  void setSize(size_type n) noexcept {
    if (isLong()) {
      rep_.l.size = n;
      rep_.l.data[n] = '\0';
    } else {
      setShortSize(n);
    }
  }

  char* allocate(size_type capacity) {
    if (capacity > kMaxCapacity) {
      folly::throw_exception<std::length_error>("CompactString too long");
    }
    return alloc_.allocate(capacity + 1);
  }
  void freeBuffer() noexcept {
    if (isLong()) {
      alloc_.deallocate(rep_.l.data, rep_.l.capacity + 1);
    }
  }

  // Leaves `other` empty. Requires equal allocators, and that this string
  // holds no buffer.
  void takeChars(CompactString& other) noexcept {
    rep_ = other.rep_;
    other.setEmpty();
  }

  // Frees the current buffer, if any, and takes `p`, a buffer of `capacity`
  // holding `n` chars.
  void adopt(char* p, size_type n, size_type capacity) noexcept {
    p[n] = '\0';
    freeBuffer();
    setLong(p, n, capacity);
  }

  // Replaces the chars with `n` chars at `s`, which may point into this
  // string, in a new buffer of `capacity`.
  void replaceChars(const char* s, size_type n, size_type capacity) {
    char* const p = allocate(capacity);
    traits_type::copy(p, s, n);
    adopt(p, n, capacity);
  }

  void reallocate(size_type capacity) {
    replaceChars(data(), size(), capacity);
  }

  // Doubles the capacity, so appending chars one by one takes amortized
  // constant time.
  size_type grownCapacity(size_type oldSize, size_type extra) const {
    if (extra > kMaxCapacity - oldSize) {
      folly::throw_exception<std::length_error>("CompactString too long");
    }
    return std::max(oldSize + extra, std::min(2 * capacity(), kMaxCapacity));
  }

  CompactString& assignSlow(const char* s, size_type n) {
    if (n <= capacity()) {
      traits_type::move(data(), s, n);
      setSize(n);
    } else {
      replaceChars(s, n, n);
    }
    return *this;
  }

  CompactString& appendSlow(const char* s, size_type n) {
    const size_type oldSize = size();
    if (n <= capacity() - oldSize) {
      traits_type::copy(data() + oldSize, s, n);
      setSize(oldSize + n);
      return *this;
    }
    const size_type capacity = grownCapacity(oldSize, n);
    char* const p = allocate(capacity);
    traits_type::copy(p, data(), oldSize);
    // `s` may point into the old buffer, which is freed below.
    traits_type::copy(p + oldSize, s, n);
    adopt(p, oldSize + n, capacity);
    return *this;
  }

  CompactString& appendSlow(size_type n, char c) {
    const size_type oldSize = size();
    if (n > capacity() - oldSize) {
      reallocate(grownCapacity(oldSize, n));
    }
    traits_type::assign(data() + oldSize, n, c);
    setSize(oldSize + n);
    return *this;
  }

  Rep rep_;
  allocator_type alloc_;
};

static_assert(sizeof(CompactString) == 4 * sizeof(void*));

} // namespace apache::thrift::pmr

template <>
struct std::hash<apache::thrift::pmr::CompactString> {
  std::size_t operator()(
      const apache::thrift::pmr::CompactString& s) const noexcept {
    return std::hash<std::string_view>{}(s);
  }
};

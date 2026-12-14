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

#include <cstddef>
#include <utility>

#include <folly/lang/SafeAssert.h>

namespace apache::thrift::fast_thrift::detail {

template <typename T>
class IntrusivePtr;

// Base class that gives Derived an intrusive reference count for IntrusivePtr.
//
// The count is a plain integer, not an atomic, so every operation that touches
// it must run on one thread, which the owning type documents; for fast_thrift
// types it is the connection's EventBase thread. The count-touching operations
// are construction from a raw pointer, copy construction and assignment,
// `reset`, and destruction of a non-null IntrusivePtr. Moving into an empty
// IntrusivePtr leaves the count alone and can hand ownership to another thread,
// but move-assigning into a non-null IntrusivePtr releases its old object, so
// that assignment must run on the owning thread too.
//
// The last release deletes the object as a `const Derived*`, so Derived needs
// no virtual destructor.
template <typename Derived>
class NonAtomicRefCounted {
 public:
  NonAtomicRefCounted() noexcept = default;

  // A copied or moved-to object is a distinct object that nothing owns yet,
  // and assignment leaves the owners of the target untouched. Moves behave as
  // copies, as they do for `boost::intrusive_ref_counter`.
  NonAtomicRefCounted(const NonAtomicRefCounted&) noexcept {}
  NonAtomicRefCounted(NonAtomicRefCounted&&) noexcept {}
  NonAtomicRefCounted& operator=(const NonAtomicRefCounted&) noexcept {
    return *this;
  }
  NonAtomicRefCounted& operator=(NonAtomicRefCounted&&) noexcept {
    return *this;
  }

  unsigned int use_count() const noexcept { return refCount_; }

 protected:
  ~NonAtomicRefCounted() = default;

 private:
  template <typename>
  friend class IntrusivePtr;

  void addRef() const noexcept { ++refCount_; }

  void release() const noexcept {
    if (--refCount_ == 0) {
      delete static_cast<const Derived*>(this);
    }
  }

  mutable unsigned int refCount_ = 0;
};

// Owning pointer to a NonAtomicRefCounted object.
//
// Copying adds an owner and destroying or resetting removes one; moving
// transfers ownership without touching the count. Assignment and reset
// acquire the new object before they release the old one, so assigning a
// pointer to itself, or to an object the old one owns, is safe.
template <typename T>
class IntrusivePtr {
 public:
  using element_type = T;

  constexpr IntrusivePtr() noexcept = default;

  /* implicit */ constexpr IntrusivePtr(std::nullptr_t) noexcept {}

  // Adds an owner to `p`, which may already have others. Pass a fresh `new`
  // to take sole ownership of it.
  explicit IntrusivePtr(T* p) noexcept : ptr_(p) {
    if (ptr_ != nullptr) {
      ptr_->addRef();
    }
  }

  IntrusivePtr(const IntrusivePtr& other) noexcept : IntrusivePtr(other.ptr_) {}

  IntrusivePtr(IntrusivePtr&& other) noexcept
      : ptr_(std::exchange(other.ptr_, nullptr)) {}

  ~IntrusivePtr() {
    if (ptr_ != nullptr) {
      ptr_->release();
    }
  }

  IntrusivePtr& operator=(const IntrusivePtr& other) noexcept {
    IntrusivePtr(other).swap(*this);
    return *this;
  }

  IntrusivePtr& operator=(IntrusivePtr&& other) noexcept {
    IntrusivePtr(std::move(other)).swap(*this);
    return *this;
  }

  void reset() noexcept { IntrusivePtr().swap(*this); }

  void reset(T* p) noexcept { IntrusivePtr(p).swap(*this); }

  T* get() const noexcept { return ptr_; }

  T& operator*() const noexcept {
    FOLLY_SAFE_DCHECK(ptr_ != nullptr);
    return *ptr_;
  }

  T* operator->() const noexcept {
    FOLLY_SAFE_DCHECK(ptr_ != nullptr);
    return ptr_;
  }

  explicit operator bool() const noexcept { return ptr_ != nullptr; }

  void swap(IntrusivePtr& other) noexcept { std::swap(ptr_, other.ptr_); }

  friend bool operator==(
      const IntrusivePtr& lhs, const IntrusivePtr& rhs) noexcept {
    return lhs.ptr_ == rhs.ptr_;
  }

  friend bool operator==(const IntrusivePtr& lhs, std::nullptr_t) noexcept {
    return lhs.ptr_ == nullptr;
  }

 private:
  T* ptr_ = nullptr;
};

} // namespace apache::thrift::fast_thrift::detail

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

#include <glog/logging.h>

#include <concepts>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline {

template <typename T>
class Ptr;

namespace detail {

// The reference count of a RefCounted object. A copy or a move is another
// object, so it starts with no references, and an assignment keeps the
// target's own count.
class RefCountTag {
 protected:
  RefCountTag() noexcept = default;
  RefCountTag(const RefCountTag&) noexcept {}
  RefCountTag(RefCountTag&&) noexcept {}
  RefCountTag& operator=(const RefCountTag&) noexcept { return *this; }
  RefCountTag& operator=(RefCountTag&&) noexcept { return *this; }
  ~RefCountTag() = default;

 private:
  template <typename T>
  friend class channel_pipeline::Ptr;

  // The count that reset() writes before it deletes the object.
  static constexpr std::uint32_t kDying = 1u << 31;

  mutable std::uint32_t references_{0};
};

} // namespace detail

// A type with exactly one count base, so that each Ptr to it reaches one count.
// A type with two count bases has an ambiguous count, so it is not one. The
// count base must be public.
template <typename T>
concept RefCountedObject = std::derived_from<T, detail::RefCountTag>;

namespace detail {

// A type U derived from T that Ptr<T> refuses: its last reference would
// delete U as T, or U has a second count base or a private one.
//
//   struct A : RefCounted<A> {};                  struct B : A {};
//   struct V : RefCounted<V> { virtual ~V(); };   struct W : V {};
//   struct H : private A {};
//   Ptr<A>(new B);   // does not compile: ~A() is not virtual
//   Ptr<V>(new W);   // allowed
//   Ptr<A>(h);       // does not compile: private base, also inside H
template <typename U, typename T>
concept RefusedDerived = std::is_base_of_v<T, U> &&
    !std::same_as<std::remove_cv_t<U>, std::remove_cv_t<T>> &&
    (!std::has_virtual_destructor_v<T> || !RefCountedObject<U>);

} // namespace detail

// A base that puts a non-atomic reference count inside Derived, on the root
// of its hierarchy. Every reference to one object stays on one thread.
//
//   struct A : RefCounted<A> { virtual ~A(); };
//   struct B : RefCounted<B> { virtual ~B(); };
//   struct AB : A, B {};             // compiles, but wrong: two counts
//   struct X : I, RefCounted<X> {};  // compiles, but wrong: I has no count
//   Ptr<A>(ab);                      // does not compile
//   Ptr<A>(static_cast<A*>(ab));     // compiles, but wrong: ignores B's count
//   A* a = ab;  Ptr<A>(a);           // compiles, but wrong: ignores B's count
template <typename Derived>
class RefCounted : public detail::RefCountTag {
 protected:
  ~RefCounted() = default;

 private:
  friend Derived;

  // Only Derived constructs this base, and only with one public count base.
  // Access to this private constructor refuses another class's count base.
  // The static_assert refuses a second or a private count base where Derived
  // is complete, so std::is_default_constructible_v<T2> is still true:
  //   struct F : RefCounted<A> {};
  //   struct T2 : A, RefCounted<T2> {};
  //   struct G : RefCounted<G> { int v; };
  //   F f;    // does not compile: F is not A
  //   T2 t;   // does not compile: A is counted too
  //   G{};    // does not compile: G needs its own constructor
  RefCounted() noexcept {
    // A constraint would refuse `X() = default;` in the body of X under GCC,
    // which checks a constraint while X is still incomplete.
    static_assert(
        RefCountedObject<Derived>,
        "Derived must have exactly one public RefCounted base");
  }

  RefCounted(const RefCounted&) noexcept = default;
  RefCounted(RefCounted&&) noexcept = default;
  RefCounted& operator=(const RefCounted&) noexcept = default;
  RefCounted& operator=(RefCounted&&) noexcept = default;
};

// A copyable owner of a RefCountedObject object, as boost::intrusive_ptr with a
// count that is not atomic. Each Ptr that is not null holds one reference.
template <typename T>
class Ptr {
 public:
  Ptr() noexcept = default;

  // Adds a reference to `object`, which may be null. The last reference runs
  // `delete` on a T*:
  //
  //   struct A : RefCounted<A> {};  struct B : A {};
  //   Ptr<A>(new A);             // allowed
  //   A local;  Ptr<A>(&local);  // compiles, but wrong: deletes a stack object
  //   Ptr<A>(new B);             // does not compile: ~A() is not virtual
  //   A* a = new B;  Ptr<A>(a);  // compiles, but wrong: deletes B as A
  explicit Ptr(T* object) noexcept : object_(object) {
    static_assert(RefCountedObject<T>);
    if (object_ != nullptr) {
      addReference(*object_);
    }
  }

  // Adds a reference to `object`. The rule of Ptr(T*) on `delete` applies.
  explicit Ptr(T& object) noexcept : object_(&object) {
    static_assert(RefCountedObject<T>);
    addReference(object);
  }

  template <detail::RefusedDerived<T> U>
  explicit Ptr(U* object) = delete;
  template <detail::RefusedDerived<T> U>
  explicit Ptr(U& object) = delete;

  // Refuses an rvalue, such as a temporary, which Ptr(T&) would take when T is
  // const.
  explicit Ptr(const T&&) = delete;

  // Returns a Ptr that takes over a reference to `object` that the caller owns
  // and no Ptr holds, such as the one that detach() returned. It adds no
  // reference. `object` may be null. The rule of Ptr(T*) on `delete` applies.
  static Ptr adopt(T* object) noexcept {
    Ptr adopted;
    adopted.object_ = object;
    return adopted;
  }

  template <detail::RefusedDerived<T> U>
  static Ptr adopt(U* object) = delete;

  Ptr(const Ptr& other) noexcept : Ptr(other.object_) {}
  Ptr(Ptr&& other) noexcept : object_(std::exchange(other.object_, nullptr)) {}

  // Takes a reference from a Ptr<U> whose U* converts to a T*. For a type
  // derived from T, it exists only when T has a virtual destructor, because
  // the last reference deletes as T.
  template <typename U>
    requires std::convertible_to<U*, T*> && (!detail::RefusedDerived<U, T>)
  /* implicit */ Ptr(const Ptr<U>& other) noexcept
      : Ptr(static_cast<T*>(other.get())) {}
  template <typename U>
    requires std::convertible_to<U*, T*> && (!detail::RefusedDerived<U, T>)
  /* implicit */ Ptr(Ptr<U>&& other) noexcept : object_(other.detach()) {}

  Ptr& operator=(const Ptr& other) noexcept {
    Ptr copy(other);
    std::swap(object_, copy.object_);
    return *this;
  }

  Ptr& operator=(Ptr&& other) noexcept {
    Ptr moved(std::move(other));
    std::swap(object_, moved.object_);
    return *this;
  }

  ~Ptr() { reset(); }

  // Ends this Ptr's reference, and deletes the object at the last one. Do not
  // take a reference to an object during its delete. The count then holds a
  // dying mark, and a debug build fails a DCHECK on the new reference:
  //
  //   struct A : RefCounted<A> { ~A() { Ptr<A> self(*this); } };
  //   makePtr<A>();  // compiles, but wrong: ~A() takes a reference
  void reset() noexcept {
    T* const object = std::exchange(object_, nullptr);
    if (object != nullptr && --count(*object) == 0) {
      count(*object) = detail::RefCountTag::kDying;
      delete object;
    }
  }

  // Empties this Ptr and returns the object without ending its reference. The
  // caller ends that reference later, for example through adopt().
  [[nodiscard]] T* detach() noexcept { return std::exchange(object_, nullptr); }

  T* get() const noexcept { return object_; }
  T& operator*() const noexcept { return *object_; }
  T* operator->() const noexcept { return object_; }
  explicit operator bool() const noexcept { return object_ != nullptr; }

 private:
  static std::uint32_t& count(const T& object) noexcept {
    return static_cast<const detail::RefCountTag&>(object).references_;
  }

  static void addReference(const T& object) noexcept {
    // Only reset() writes kDying, right before its delete. A live object would
    // need 2^31 references to reach it.
    DCHECK_LT(count(object), detail::RefCountTag::kDying);
    ++count(object);
  }

  T* object_{nullptr};
};

// Creates a T from `args` and returns a Ptr that holds the first reference to
// it.
template <RefCountedObject T, typename... Args>
Ptr<T> makePtr(Args&&... args) {
  return Ptr<T>(new T(std::forward<Args>(args)...));
}

} // namespace apache::thrift::fast_thrift::channel_pipeline

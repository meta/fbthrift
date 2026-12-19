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

#include <folly/CPortability.h>
#include <folly/lang/SafeAssert.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift {

template <typename T>
class IntrusivePtr;

namespace detail {

// The reference count of an IntrusiveRefCounter object. A copy or a move is
// another object, so it starts with no references, and an assignment keeps
// the target's own count.
class RefCountTag {
 public:
  // Returns the number of references to this object, or 0 during its delete.
  std::uint32_t use_count() const noexcept { return references_ & ~kDying; }

 protected:
  RefCountTag() noexcept = default;
  RefCountTag(const RefCountTag&) noexcept {}
  RefCountTag(RefCountTag&&) noexcept {}
  RefCountTag& operator=(const RefCountTag&) noexcept { return *this; }
  RefCountTag& operator=(RefCountTag&&) noexcept { return *this; }
  ~RefCountTag() = default;

 private:
  template <typename T>
  friend class fast_thrift::IntrusivePtr;

  // The count that IntrusivePtr::destroy() writes before it deletes the object.
  static constexpr std::uint32_t kDying = 1u << 31;

  mutable std::uint32_t references_{0};
};

} // namespace detail

// A type with exactly one count base, so that each IntrusivePtr to it reaches
// one count. A type with two count bases has an ambiguous count, so it is not
// one. The count base must be public.
template <typename T>
concept RefCountedObject = std::derived_from<T, detail::RefCountTag>;

namespace detail {

// A type U derived from T that IntrusivePtr<T> refuses: its last reference
// would delete U as T, or U has a second count base or a private one.
//
//   struct A : IntrusiveRefCounter<A> {};                 struct B : A {};
//   struct V : IntrusiveRefCounter<V> { virtual ~V(); };  struct W : V {};
//   struct H : private A {};
//   IntrusivePtr<A>(new B);  // does not compile: ~A() is not virtual
//   IntrusivePtr<V>(new W);  // allowed
//   IntrusivePtr<A>(h);      // does not compile: private base, also inside H
template <typename U, typename T>
concept RefusedDerived = std::is_base_of_v<T, U> &&
    !std::same_as<std::remove_cv_t<U>, std::remove_cv_t<T>> &&
    (!std::has_virtual_destructor_v<T> || !RefCountedObject<U>);

} // namespace detail

// A base that puts a non-atomic count inside Derived, on the root of its
// hierarchy. Every change to the count of one object runs on one thread.
// use_count() reads the count, so it runs on that thread too.
//
//   struct A : IntrusiveRefCounter<A> { virtual ~A(); };
//   struct B : IntrusiveRefCounter<B> { virtual ~B(); };
//   struct AB : A, B {};  // compiles, but wrong: two counts
//   struct X : I, IntrusiveRefCounter<X> {};
//       // compiles, but wrong: I has no count
//   IntrusivePtr<A>(ab);  // does not compile
//   IntrusivePtr<A>(static_cast<A*>(ab));
//       // compiles, but wrong: ignores B's count
//   A* a = ab;  IntrusivePtr<A>(a);  // compiles, but wrong: ignores B's count
template <typename Derived>
class IntrusiveRefCounter : public detail::RefCountTag {
 protected:
  ~IntrusiveRefCounter() = default;

 private:
  friend Derived;

  // Only Derived constructs this base, and only with one public count base.
  // Access to this private constructor refuses another class's count base.
  // The static_assert refuses a second or a private count base where Derived
  // is complete, so std::is_default_constructible_v<T2> is still true:
  //   struct F : IntrusiveRefCounter<A> {};
  //   struct T2 : A, IntrusiveRefCounter<T2> {};
  //   struct G : IntrusiveRefCounter<G> { int v; };
  //   F f;    // does not compile: F is not A
  //   T2 t;   // does not compile: A is counted too
  //   G{};    // does not compile: G needs its own constructor
  IntrusiveRefCounter() noexcept {
    // A constraint would refuse `X() = default;` in the body of X under GCC,
    // which checks a constraint while X is still incomplete.
    static_assert(
        RefCountedObject<Derived>,
        "Derived must have exactly one public IntrusiveRefCounter base");
  }

  IntrusiveRefCounter(const IntrusiveRefCounter&) noexcept = default;
  IntrusiveRefCounter(IntrusiveRefCounter&&) noexcept = default;
  IntrusiveRefCounter& operator=(const IntrusiveRefCounter&) noexcept = default;
  IntrusiveRefCounter& operator=(IntrusiveRefCounter&&) noexcept = default;
};

// A copyable owner of a RefCountedObject object, as boost::intrusive_ptr with a
// count that is not atomic. Each IntrusivePtr that is not null holds one
// reference.
//
// The count changes in:
// - construction from an object, copy construction, copy assignment, both
//   reset() overloads and makeIntrusive();
// - the destructor and the move assignment of a pointer that holds an object.
//
// Move construction, adopt(), detach(), swap(), get(), `*`, `->`, `bool` and
// `==` change no count, so a moved pointer can cross threads.
template <typename T>
class IntrusivePtr {
 public:
  IntrusivePtr() noexcept = default;

  // Creates an empty IntrusivePtr. It is implicit, so that `ptr = nullptr`
  // ends the reference of `ptr`.
  /* implicit */ constexpr IntrusivePtr(std::nullptr_t) noexcept {}

  // Adds a reference to `object`, which may be null. The last reference runs
  // `delete` on a T*:
  //
  //   struct A : IntrusiveRefCounter<A> {};  struct B : A {};
  //   IntrusivePtr<A>(new A);   // allowed
  //   A local;
  //   IntrusivePtr<A>(&local);  // compiles, but wrong: deletes a stack object
  //   IntrusivePtr<A>(new B);   // does not compile: ~A() is not virtual
  //   A* a = new B;
  //   IntrusivePtr<A>(a);       // compiles, but wrong: deletes B as A
  explicit IntrusivePtr(T* object) noexcept : object_(object) {
    static_assert(RefCountedObject<T>);
    if (object_ != nullptr) {
      addReference(*object_);
    }
  }

  // Adds a reference to `object`. The rule of IntrusivePtr(T*) on `delete`
  // applies.
  explicit IntrusivePtr(T& object) noexcept : object_(&object) {
    static_assert(RefCountedObject<T>);
    addReference(object);
  }

  template <detail::RefusedDerived<T> U>
  explicit IntrusivePtr(U* object) = delete;
  template <detail::RefusedDerived<T> U>
  explicit IntrusivePtr(U& object) = delete;

  // Refuses an rvalue, such as a temporary, which IntrusivePtr(T&) would take
  // when T is const.
  explicit IntrusivePtr(const T&&) = delete;

  // Returns an IntrusivePtr that takes over a reference to `object` that the
  // caller owns and no IntrusivePtr holds, such as the one that detach()
  // returned. It adds no reference. `object` may be null. The rule of
  // IntrusivePtr(T*) on `delete` applies.
  static IntrusivePtr adopt(T* object) noexcept {
    IntrusivePtr adopted;
    adopted.object_ = object;
    return adopted;
  }

  template <detail::RefusedDerived<T> U>
  static IntrusivePtr adopt(U* object) = delete;

  IntrusivePtr(const IntrusivePtr& other) noexcept
      : IntrusivePtr(other.object_) {}
  IntrusivePtr(IntrusivePtr&& other) noexcept
      : object_(std::exchange(other.object_, nullptr)) {}

  // Takes a reference from an IntrusivePtr<U> whose U* converts to a T*. For a
  // type derived from T, it exists only when T has a virtual destructor,
  // because the last reference deletes as T.
  template <typename U>
    requires std::convertible_to<U*, T*> && (!detail::RefusedDerived<U, T>)
  /* implicit */ IntrusivePtr(const IntrusivePtr<U>& other) noexcept
      : IntrusivePtr(static_cast<T*>(other.get())) {}
  template <typename U>
    requires std::convertible_to<U*, T*> && (!detail::RefusedDerived<U, T>)
  /* implicit */ IntrusivePtr(IntrusivePtr<U>&& other) noexcept
      : object_(other.detach()) {}

  // Both assignments take the new reference, or take it over from `other`,
  // before they end the old one. So `other` may hold an object that only the
  // old object keeps alive.
  IntrusivePtr& operator=(const IntrusivePtr& other) noexcept {
    IntrusivePtr copy(other);
    std::swap(object_, copy.object_);
    return *this;
  }

  IntrusivePtr& operator=(IntrusivePtr&& other) noexcept {
    IntrusivePtr moved(std::move(other));
    std::swap(object_, moved.object_);
    return *this;
  }

  ~IntrusivePtr() { reset(); }

  // Ends this IntrusivePtr's reference, and deletes the object at the last
  // one. Do not take a reference to an object during its delete. The count
  // then holds a dying mark, and a debug build fails a DCHECK on the new
  // reference:
  //
  //   struct A : IntrusiveRefCounter<A> {
  //     ~A() { IntrusivePtr<A> self(*this); }
  //   };
  //   makeIntrusive<A>();  // compiles, but wrong: ~A() takes a reference
  void reset() noexcept {
    T* const object = std::exchange(object_, nullptr);
    if (object != nullptr && --count(*object) == 0) [[unlikely]] {
      destroy(object);
    }
  }

  // Adds a reference to `object`, which may be null, and only then ends the
  // old reference. So `object` may be one that only the old object keeps
  // alive. The rule of IntrusivePtr(T*) on `delete` applies.
  void reset(T* object) noexcept { IntrusivePtr(object).swap(*this); }

  template <detail::RefusedDerived<T> U>
  void reset(U* object) = delete;

  // Empties this IntrusivePtr and returns the object without ending its
  // reference. The caller ends that reference later, for example through
  // adopt().
  [[nodiscard]] T* detach() noexcept { return std::exchange(object_, nullptr); }

  void swap(IntrusivePtr& other) noexcept { std::swap(object_, other.object_); }

  T* get() const noexcept { return object_; }

  // `*` returns a reference to the object and `->` a pointer to it. The
  // IntrusivePtr must hold an object: debug and sanitizer builds stop the
  // process on a null one, and in other builds a null one is undefined
  // behavior.
  T& operator*() const noexcept {
    FOLLY_SAFE_DCHECK(object_ != nullptr);
    return *object_;
  }

  T* operator->() const noexcept {
    FOLLY_SAFE_DCHECK(object_ != nullptr);
    return object_;
  }

  explicit operator bool() const noexcept { return object_ != nullptr; }

  // Two IntrusivePtrs are equal when they hold the same object, also when
  // their pointer types differ, such as IntrusivePtr<const T> and
  // IntrusivePtr<T>.
  template <typename U>
    requires std::equality_comparable_with<T*, U*>
  friend bool operator==(
      const IntrusivePtr& lhs, const IntrusivePtr<U>& rhs) noexcept {
    return lhs.object_ == rhs.get();
  }

  friend bool operator==(const IntrusivePtr& lhs, std::nullptr_t) noexcept {
    return lhs.object_ == nullptr;
  }

 private:
  static std::uint32_t& count(const T& object) noexcept {
    return static_cast<const detail::RefCountTag&>(object).references_;
  }

  // Marks `object` as dying and deletes it, after its last reference ended. It
  // stays out of line, so that a caller that inlines reset() gets only the
  // decrement and the test of the count.
  FOLLY_NOINLINE static void destroy(T* object) noexcept {
    count(*object) = detail::RefCountTag::kDying;
    delete object;
  }

  static void addReference(const T& object) noexcept {
    // Only destroy() writes kDying, right before its delete. A live object
    // would need 2^31 references to reach it.
    DCHECK_LT(count(object), detail::RefCountTag::kDying);
    ++count(object);
  }

  T* object_{nullptr};
};

// Creates a T from `args` and returns an IntrusivePtr that holds the first
// reference to it.
template <RefCountedObject T, typename... Args>
IntrusivePtr<T> makeIntrusive(Args&&... args) {
  return IntrusivePtr<T>(new T(std::forward<Args>(args)...));
}

} // namespace apache::thrift::fast_thrift

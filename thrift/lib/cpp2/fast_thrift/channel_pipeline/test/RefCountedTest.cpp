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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/RefCounted.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <cstddef>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

// Logs "<name> part" in *log when it is destroyed.
struct LoggedPart {
  LoggedPart(std::vector<std::string>* log, std::string name) noexcept
      : log(log), name(std::move(name)) {}
  LoggedPart(const LoggedPart&) = default;
  LoggedPart(LoggedPart&&) = default;
  LoggedPart& operator=(const LoggedPart&) = default;
  LoggedPart& operator=(LoggedPart&&) = default;
  ~LoggedPart() { log->push_back(name + " part"); }

  std::vector<std::string>* log;
  std::string name;
};

// A counted object that logs "<name>" when it is destroyed, before its part
// logs.
struct Object : RefCounted<Object> {
  Object(std::vector<std::string>* log, std::string name) noexcept
      : part{log, std::move(name)} {}
  Object(const Object&) = default;
  Object(Object&&) = default;
  Object& operator=(const Object&) = default;
  Object& operator=(Object&&) = default;
  ~Object() { part.log->push_back(part.name); }

  LoggedPart part;
};

struct Uncounted {};

struct DefaultCounted : RefCounted<DefaultCounted> {};

// Has a count from each of its two bases.
struct TwoCounts : DefaultCounted, RefCounted<TwoCounts> {};

// Has the count base of another type, which only that type can construct.
struct ForeignCount : RefCounted<DefaultCounted> {};

template <typename T>
concept CanMakePtr = requires { makePtr<T>(); };

static_assert(RefCountedObject<Object>);
static_assert(!RefCountedObject<Uncounted>);
static_assert(!RefCountedObject<TwoCounts>);
static_assert(CanMakePtr<DefaultCounted>);
static_assert(!CanMakePtr<Uncounted>);
static_assert(!std::is_default_constructible_v<ForeignCount>);
static_assert(!std::is_default_constructible_v<TwoCounts>);

// A counted aggregate takes no braces outside its own class.
template <typename T>
concept BraceInitializable = requires { T{}; };
static_assert(!BraceInitializable<DefaultCounted>);

// Logs "<name> derived" when it is destroyed, before Object logs.
struct DerivedObject : Object {
  using Object::Object;
  ~DerivedObject() { part.log->push_back(part.name + " derived"); }
};

// A counted object with a virtual destructor, which logs as Object does.
struct VirtualObject : RefCounted<VirtualObject> {
  VirtualObject(std::vector<std::string>* log, std::string name) noexcept
      : part{log, std::move(name)} {}
  virtual ~VirtualObject() { part.log->push_back(part.name); }

  LoggedPart part;
};

struct DerivedVirtualObject : VirtualObject {
  using VirtualObject::VirtualObject;
  ~DerivedVirtualObject() override {
    part.log->push_back(part.name + " derived");
  }
};

// A Ptr<T> refuses an object or a Ptr of a type derived from T, which its last
// reference would delete as T, unless T has a virtual destructor.
static_assert(!std::is_constructible_v<Ptr<Object>, DerivedObject*>);
static_assert(!std::is_constructible_v<Ptr<Object>, DerivedObject&>);
static_assert(!std::is_constructible_v<Ptr<Object>, const Ptr<DerivedObject>&>);
static_assert(!std::is_constructible_v<Ptr<Object>, Ptr<DerivedObject>&&>);
static_assert(std::is_constructible_v<Ptr<Object>, std::nullptr_t>);
static_assert(
    std::is_constructible_v<Ptr<VirtualObject>, DerivedVirtualObject*>);
static_assert(
    std::is_constructible_v<Ptr<VirtualObject>, DerivedVirtualObject&>);

template <typename P, typename U>
concept Adopts = requires(U* object) { P::adopt(object); };

static_assert(!Adopts<Ptr<Object>, DerivedObject>);
static_assert(Adopts<Ptr<VirtualObject>, DerivedVirtualObject>);

// A Ptr<const T> takes a T but no rvalue, and a Ptr<T> refuses a Ptr<const T>.
static_assert(std::is_constructible_v<Ptr<const Object>, Object*>);
static_assert(std::is_constructible_v<Ptr<const Object>, Object&>);
static_assert(std::is_constructible_v<Ptr<const Object>, const Ptr<Object>&>);
static_assert(std::is_constructible_v<Ptr<const Object>, Ptr<Object>&&>);
static_assert(Adopts<Ptr<const Object>, Object>);
static_assert(!std::is_constructible_v<Ptr<Object>, const Ptr<const Object>&>);
static_assert(!std::is_constructible_v<Ptr<const Object>, Object&&>);
static_assert(!std::is_constructible_v<Ptr<const Object>, DerivedObject&&>);

// Two counted roots with virtual destructors, and a class that derives from
// both and so has two counts. A Ptr to either root refuses it.
struct ReadRoot : RefCounted<ReadRoot> {
  virtual ~ReadRoot() = default;
};
struct WriteRoot : RefCounted<WriteRoot> {
  virtual ~WriteRoot() = default;
};
struct Both : ReadRoot, WriteRoot {};

static_assert(!std::is_constructible_v<Ptr<ReadRoot>, Both*>);
static_assert(!std::is_constructible_v<Ptr<ReadRoot>, Both&>);
static_assert(!std::is_constructible_v<Ptr<WriteRoot>, Both*>);
static_assert(!std::is_constructible_v<Ptr<WriteRoot>, Both&>);
static_assert(!std::is_constructible_v<Ptr<ReadRoot>, const Ptr<Both>&>);
static_assert(!std::is_constructible_v<Ptr<ReadRoot>, Ptr<Both>&&>);
static_assert(!std::is_constructible_v<Ptr<const ReadRoot>, Both&&>);
static_assert(!Adopts<Ptr<ReadRoot>, Both>);
static_assert(!CanMakePtr<Both>);

// A Ptr<Object> refuses a class with a private counted base also inside that
// class, where the base is accessible.
struct HiddenObject : private Object {
  template <typename P>
  static constexpr bool kTakesItself =
      requires(HiddenObject* self) { P(self); };
};
static_assert(!HiddenObject::kTakesItself<Ptr<Object>>);

// Takes a reference to itself through Ptr(T&) in its destructor, which Ptr
// forbids.
struct TakesItselfWhenDeleted : RefCounted<TakesItselfWhenDeleted> {
  ~TakesItselfWhenDeleted() { const Ptr<TakesItselfWhenDeleted> self(*this); }
};

// Takes a reference to itself through Ptr(T*) in its destructor.
struct TakesItsPointerWhenDeleted : RefCounted<TakesItsPointerWhenDeleted> {
  ~TakesItsPointerWhenDeleted() {
    const Ptr<TakesItsPointerWhenDeleted> self(this);
  }
};

std::vector<std::string> deleted(const std::string& name) {
  return {name, name + " part"};
}

class RefCountedTest : public Test {
 protected:
  std::vector<std::string> log_;
};

TEST_F(RefCountedTest, LastReferenceDeletesTheObject) {
  Ptr<Object> first = makePtr<Object>(&log_, "object");
  Ptr<Object> second = first;

  first.reset();
  const std::vector<std::string> beforeLast = log_;
  second.reset();

  EXPECT_THAT(
      std::tuple(beforeLast, log_),
      Eq(std::tuple(std::vector<std::string>{}, deleted("object"))));
}

TEST_F(RefCountedTest, CopyOfAnObjectHasItsOwnReferences) {
  const Ptr<Object> original = makePtr<Object>(&log_, "original");
  const Ptr<Object> secondReference = original;
  Ptr<Object> copy = makePtr<Object>(*original);
  Ptr<Object> assigned = makePtr<Object>(&log_, "assigned");
  *assigned = *original;
  copy->part.name = "copy";
  assigned->part.name = "assigned";

  copy.reset();
  assigned.reset();

  EXPECT_THAT(
      log_,
      Eq(std::vector<std::string>{
          "copy", "copy part", "assigned", "assigned part"}));
}

TEST_F(RefCountedTest, MoveOfAnObjectHasItsOwnReferences) {
  Ptr<Object> source = makePtr<Object>(&log_, "source");
  const Ptr<Object> secondReference = source;
  Ptr<Object> moved = makePtr<Object>(std::move(*source));
  Ptr<Object> assigned = makePtr<Object>(&log_, "assigned");
  *assigned = std::move(*source);
  source->part.name = "source";
  moved->part.name = "moved";
  assigned->part.name = "assigned";

  moved.reset();
  assigned.reset();
  source.reset();

  EXPECT_THAT(
      log_,
      Eq(std::vector<std::string>{
          "moved", "moved part", "assigned", "assigned part"}));
}

TEST_F(RefCountedTest, MoveKeepsTheReferenceAndCopyAssignmentAddsOne) {
  Ptr<Object> first = makePtr<Object>(&log_, "first");
  Ptr<Object> second = makePtr<Object>(&log_, "second");

  Ptr<Object> moved(std::move(first));
  second = moved;
  const std::vector<std::string> afterAssignment = log_;
  moved.reset();
  const std::vector<std::string> beforeLast = log_;
  second.reset();

  EXPECT_THAT(
      std::tuple(afterAssignment, beforeLast, log_),
      Eq(std::tuple(
          deleted("second"),
          deleted("second"),
          std::vector<std::string>{
              "second", "second part", "first", "first part"})));
}

TEST_F(RefCountedTest, EmptyPtrsStayNullAndMoveAssignmentReplacesTheReference) {
  const Ptr<Object> empty;
  const Ptr<Object> copyOfEmpty = empty;
  const Ptr<Object> adoptedNull = Ptr<Object>::adopt(nullptr);
  Ptr<Object> target = makePtr<Object>(&log_, "target");
  Ptr<Object> source = makePtr<Object>(&log_, "source");

  target = std::move(source);
  const std::vector<std::string> afterAssignment = log_;
  target.reset();

  EXPECT_THAT(
      std::tuple(copyOfEmpty.get(), adoptedNull.get(), afterAssignment, log_),
      Eq(std::tuple(
          nullptr,
          nullptr,
          deleted("target"),
          std::vector<std::string>{
              "target", "target part", "source", "source part"})));
}

TEST_F(RefCountedTest, DetachAndAdoptKeepTheReference) {
  Ptr<Object> ptr = makePtr<Object>(&log_, "object");

  Object* const object = ptr.detach();
  const std::vector<std::string> afterDetach = log_;
  Ptr<Object> adopted = Ptr<Object>::adopt(object);
  adopted.reset();

  EXPECT_THAT(
      std::tuple(ptr.get(), afterDetach, log_),
      Eq(std::tuple(nullptr, std::vector<std::string>{}, deleted("object"))));
}

TEST_F(RefCountedTest, PtrFromAReferenceAddsAReference) {
  Ptr<Object> owner = makePtr<Object>(&log_, "object");
  Ptr<Object> held(*owner);

  owner.reset();
  const std::vector<std::string> beforeLast = log_;
  held.reset();

  EXPECT_THAT(
      std::tuple(beforeLast, log_),
      Eq(std::tuple(std::vector<std::string>{}, deleted("object"))));
}

TEST_F(RefCountedTest, SelfAssignmentKeepsTheLastReference) {
  Ptr<Object> ptr = makePtr<Object>(&log_, "object");
  Ptr<Object>& alias = ptr;

  ptr = alias;
  ptr = std::move(alias);
  const std::vector<std::string> beforeReset = log_;
  ptr.reset();

  EXPECT_THAT(
      std::tuple(beforeReset, log_),
      Eq(std::tuple(std::vector<std::string>{}, deleted("object"))));
}

TEST_F(RefCountedTest, PtrToADerivedTypeDeletesItAsThatType) {
  Ptr<DerivedObject> first = makePtr<DerivedObject>(&log_, "object");
  Ptr<DerivedObject> second = first;

  first.reset();
  const std::vector<std::string> beforeLast = log_;
  second.reset();

  EXPECT_THAT(
      std::tuple(beforeLast, log_),
      Eq(std::tuple(
          std::vector<std::string>{},
          std::vector<std::string>{
              "object derived", "object", "object part"})));
}

TEST_F(
    RefCountedTest, PtrToAVirtualObjectTakesAReferenceFromAPtrToADerivedType) {
  Ptr<DerivedVirtualObject> derived =
      makePtr<DerivedVirtualObject>(&log_, "object");
  Ptr<VirtualObject> copied = derived;
  Ptr<VirtualObject> moved = std::move(derived);

  copied.reset();
  const std::vector<std::string> beforeLast = log_;
  moved.reset();

  EXPECT_THAT(
      std::tuple(beforeLast, log_),
      Eq(std::tuple(
          std::vector<std::string>{},
          std::vector<std::string>{
              "object derived", "object", "object part"})));
}

TEST_F(RefCountedTest, EachConstructorTakesTheFirstReferenceToANewObject) {
  Ptr<Object> made = makePtr<Object>(&log_, "made");
  Ptr<Object> fromPointer(new Object(&log_, "pointer"));
  Ptr<Object> fromReference(*new Object(&log_, "reference"));

  made.reset();
  fromPointer.reset();
  fromReference.reset();

  EXPECT_THAT(
      log_,
      Eq(std::vector<std::string>{
          "made",
          "made part",
          "pointer",
          "pointer part",
          "reference",
          "reference part"}));
}

TEST(RefCountedDeathTest, ReferenceDuringTheDeleteFailsADebugCheck) {
  EXPECT_DEBUG_DEATH(makePtr<TakesItselfWhenDeleted>(), "kDying");
  EXPECT_DEBUG_DEATH(makePtr<TakesItsPointerWhenDeleted>(), "kDying");
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

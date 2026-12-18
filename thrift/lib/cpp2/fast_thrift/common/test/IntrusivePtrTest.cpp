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

#include <thrift/lib/cpp2/fast_thrift/common/IntrusivePtr.h>

#include <folly/Portability.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::test {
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
// logs. It can own another object.
struct Object : IntrusiveRefCounter<Object> {
  Object(std::vector<std::string>* log, std::string name) noexcept
      : part{log, std::move(name)} {}
  Object(const Object&) = default;
  Object(Object&&) = default;
  Object& operator=(const Object&) = default;
  Object& operator=(Object&&) = default;
  ~Object() { part.log->push_back(part.name); }

  LoggedPart part;
  IntrusivePtr<Object> next;
};

struct Uncounted {};

struct DefaultCounted : IntrusiveRefCounter<DefaultCounted> {};

// Has a count from each of its two bases.
struct TwoCounts : DefaultCounted, IntrusiveRefCounter<TwoCounts> {};

// Has the count base of another type, which only that type can construct.
struct ForeignCount : IntrusiveRefCounter<DefaultCounted> {};

template <typename T>
concept CanMakeIntrusive = requires { makeIntrusive<T>(); };

static_assert(RefCountedObject<Object>);
static_assert(!RefCountedObject<Uncounted>);
static_assert(!RefCountedObject<TwoCounts>);
static_assert(CanMakeIntrusive<DefaultCounted>);
static_assert(!CanMakeIntrusive<Uncounted>);
static_assert(!std::is_default_constructible_v<ForeignCount>);

// A counted aggregate takes no braces outside its own class.
template <typename T>
concept BraceInitializable = requires { T{}; };
static_assert(!BraceInitializable<DefaultCounted>);

// nullptr converts to an empty IntrusivePtr, and a raw pointer converts only
// explicitly. An IntrusivePtr is as small as a raw pointer and moves without
// throwing, and the count base has no virtual destructor.
static_assert(std::is_convertible_v<std::nullptr_t, IntrusivePtr<Object>>);
static_assert(!std::is_convertible_v<Object*, IntrusivePtr<Object>>);
static_assert(sizeof(IntrusivePtr<Object>) == sizeof(Object*));
static_assert(std::is_nothrow_move_constructible_v<IntrusivePtr<Object>>);
static_assert(!std::has_virtual_destructor_v<IntrusiveRefCounter<Object>>);

// Logs "<name> derived" when it is destroyed, before Object logs.
struct DerivedObject : Object {
  using Object::Object;
  ~DerivedObject() { part.log->push_back(part.name + " derived"); }
};

// A counted object with a virtual destructor, which logs as Object does.
struct VirtualObject : IntrusiveRefCounter<VirtualObject> {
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

// An IntrusivePtr<T> refuses an object or an IntrusivePtr of a type derived
// from T, which its last reference would delete as T, unless T has a virtual
// destructor.
static_assert(!std::is_constructible_v<IntrusivePtr<Object>, DerivedObject*>);
static_assert(!std::is_constructible_v<IntrusivePtr<Object>, DerivedObject&>);
static_assert(!std::is_constructible_v<
              IntrusivePtr<Object>,
              const IntrusivePtr<DerivedObject>&>);
static_assert(!std::is_constructible_v<
              IntrusivePtr<Object>,
              IntrusivePtr<DerivedObject>&&>);
static_assert(std::is_constructible_v<IntrusivePtr<Object>, std::nullptr_t>);
static_assert(std::is_constructible_v<
              IntrusivePtr<VirtualObject>,
              DerivedVirtualObject*>);
static_assert(std::is_constructible_v<
              IntrusivePtr<VirtualObject>,
              DerivedVirtualObject&>);

template <typename P, typename U>
concept Adopts = requires(U* object) { P::adopt(object); };

static_assert(!Adopts<IntrusivePtr<Object>, DerivedObject>);
static_assert(Adopts<IntrusivePtr<VirtualObject>, DerivedVirtualObject>);

template <typename P, typename U>
concept Resets = requires(P& pointer, U* object) { pointer.reset(object); };

static_assert(!Resets<IntrusivePtr<Object>, DerivedObject>);
static_assert(Resets<IntrusivePtr<VirtualObject>, DerivedVirtualObject>);

// An IntrusivePtr<const T> takes a T but no rvalue, and an IntrusivePtr<T>
// refuses an IntrusivePtr<const T>.
static_assert(std::is_constructible_v<IntrusivePtr<const Object>, Object*>);
static_assert(std::is_constructible_v<IntrusivePtr<const Object>, Object&>);
static_assert(std::is_constructible_v<
              IntrusivePtr<const Object>,
              const IntrusivePtr<Object>&>);
static_assert(std::is_constructible_v<
              IntrusivePtr<const Object>,
              IntrusivePtr<Object>&&>);
static_assert(Adopts<IntrusivePtr<const Object>, Object>);
static_assert(!std::is_constructible_v<
              IntrusivePtr<Object>,
              const IntrusivePtr<const Object>&>);
static_assert(!std::is_constructible_v<IntrusivePtr<const Object>, Object&&>);
static_assert(
    !std::is_constructible_v<IntrusivePtr<const Object>, DerivedObject&&>);

// Two counted roots with virtual destructors, and a class that derives from
// both and so has two counts. An IntrusivePtr to either root refuses it.
struct ReadRoot : IntrusiveRefCounter<ReadRoot> {
  virtual ~ReadRoot() = default;
};
struct WriteRoot : IntrusiveRefCounter<WriteRoot> {
  virtual ~WriteRoot() = default;
};
struct Both : ReadRoot, WriteRoot {};

static_assert(!std::is_constructible_v<IntrusivePtr<ReadRoot>, Both*>);
static_assert(!std::is_constructible_v<IntrusivePtr<ReadRoot>, Both&>);
static_assert(!std::is_constructible_v<IntrusivePtr<WriteRoot>, Both*>);
static_assert(!std::is_constructible_v<IntrusivePtr<WriteRoot>, Both&>);
static_assert(!std::is_constructible_v<
              IntrusivePtr<ReadRoot>,
              const IntrusivePtr<Both>&>);
static_assert(
    !std::is_constructible_v<IntrusivePtr<ReadRoot>, IntrusivePtr<Both>&&>);
static_assert(!std::is_constructible_v<IntrusivePtr<const ReadRoot>, Both&&>);
static_assert(!Adopts<IntrusivePtr<ReadRoot>, Both>);
static_assert(!Resets<IntrusivePtr<ReadRoot>, Both>);
static_assert(!CanMakeIntrusive<Both>);

// An IntrusivePtr<Object> refuses a class with a private counted base also
// inside that class, where the base is accessible.
struct HiddenObject : private Object {
  template <typename P>
  static constexpr bool kTakesItself =
      requires(HiddenObject* self) { P(self); };
};
static_assert(!HiddenObject::kTakesItself<IntrusivePtr<Object>>);

// Takes a reference to itself through IntrusivePtr(T&) in its destructor,
// which IntrusivePtr forbids.
struct TakesItselfWhenDeleted : IntrusiveRefCounter<TakesItselfWhenDeleted> {
  ~TakesItselfWhenDeleted() {
    const IntrusivePtr<TakesItselfWhenDeleted> self(*this);
  }
};

// Takes a reference to itself through IntrusivePtr(T*) in its destructor.
struct TakesItsPointerWhenDeleted
    : IntrusiveRefCounter<TakesItsPointerWhenDeleted> {
  ~TakesItsPointerWhenDeleted() {
    const IntrusivePtr<TakesItsPointerWhenDeleted> self(this);
  }
};

// Writes its use_count() to *count when it is destroyed.
struct RecordsItsCountWhenDeleted
    : IntrusiveRefCounter<RecordsItsCountWhenDeleted> {
  explicit RecordsItsCountWhenDeleted(std::uint32_t* count) noexcept
      : count(count) {}
  ~RecordsItsCountWhenDeleted() { *count = use_count(); }

  std::uint32_t* count;
};

std::vector<std::string> deleted(const std::string& name) {
  return {name, name + " part"};
}

class IntrusivePtrTest : public Test {
 protected:
  std::vector<std::string> log_;
};

TEST_F(IntrusivePtrTest, LastReferenceDeletesTheObject) {
  IntrusivePtr<Object> first = makeIntrusive<Object>(&log_, "object");
  IntrusivePtr<Object> second = first;

  first.reset();
  const std::vector<std::string> beforeLast = log_;
  second.reset();

  EXPECT_THAT(
      std::tuple(beforeLast, log_),
      Eq(std::tuple(std::vector<std::string>{}, deleted("object"))));
}

TEST_F(IntrusivePtrTest, CopyOfAnObjectHasItsOwnReferences) {
  const IntrusivePtr<Object> original =
      makeIntrusive<Object>(&log_, "original");
  const IntrusivePtr<Object> secondReference = original;
  IntrusivePtr<Object> copy = makeIntrusive<Object>(*original);
  IntrusivePtr<Object> assigned = makeIntrusive<Object>(&log_, "assigned");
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

TEST_F(IntrusivePtrTest, MoveOfAnObjectHasItsOwnReferences) {
  IntrusivePtr<Object> source = makeIntrusive<Object>(&log_, "source");
  const IntrusivePtr<Object> secondReference = source;
  IntrusivePtr<Object> moved = makeIntrusive<Object>(std::move(*source));
  IntrusivePtr<Object> assigned = makeIntrusive<Object>(&log_, "assigned");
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

TEST_F(IntrusivePtrTest, MoveKeepsTheReferenceAndCopyAssignmentAddsOne) {
  IntrusivePtr<Object> first = makeIntrusive<Object>(&log_, "first");
  IntrusivePtr<Object> second = makeIntrusive<Object>(&log_, "second");

  IntrusivePtr<Object> moved(std::move(first));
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

TEST_F(
    IntrusivePtrTest, EmptyPtrsStayNullAndMoveAssignmentReplacesTheReference) {
  const IntrusivePtr<Object> empty;
  const IntrusivePtr<Object> copyOfEmpty = empty;
  const IntrusivePtr<Object> adoptedNull = IntrusivePtr<Object>::adopt(nullptr);
  IntrusivePtr<Object> target = makeIntrusive<Object>(&log_, "target");
  IntrusivePtr<Object> source = makeIntrusive<Object>(&log_, "source");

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

TEST_F(IntrusivePtrTest, DetachAndAdoptKeepTheReference) {
  IntrusivePtr<Object> ptr = makeIntrusive<Object>(&log_, "object");

  Object* const object = ptr.detach();
  const std::vector<std::string> afterDetach = log_;
  IntrusivePtr<Object> adopted = IntrusivePtr<Object>::adopt(object);
  adopted.reset();

  EXPECT_THAT(
      std::tuple(ptr.get(), afterDetach, log_),
      Eq(std::tuple(nullptr, std::vector<std::string>{}, deleted("object"))));
}

TEST_F(IntrusivePtrTest, PtrFromAReferenceAddsAReference) {
  IntrusivePtr<Object> owner = makeIntrusive<Object>(&log_, "object");
  IntrusivePtr<Object> held(*owner);

  owner.reset();
  const std::vector<std::string> beforeLast = log_;
  held.reset();

  EXPECT_THAT(
      std::tuple(beforeLast, log_),
      Eq(std::tuple(std::vector<std::string>{}, deleted("object"))));
}

TEST_F(IntrusivePtrTest, SelfAssignmentKeepsTheLastReference) {
  IntrusivePtr<Object> ptr = makeIntrusive<Object>(&log_, "object");
  IntrusivePtr<Object>& alias = ptr;

  ptr = alias;
  ptr = std::move(alias);
  const std::vector<std::string> beforeReset = log_;
  ptr.reset();

  EXPECT_THAT(
      std::tuple(beforeReset, log_),
      Eq(std::tuple(std::vector<std::string>{}, deleted("object"))));
}

TEST_F(IntrusivePtrTest, PtrToADerivedTypeDeletesItAsThatType) {
  IntrusivePtr<DerivedObject> first =
      makeIntrusive<DerivedObject>(&log_, "object");
  IntrusivePtr<DerivedObject> second = first;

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
    IntrusivePtrTest,
    PtrToAVirtualObjectTakesAReferenceFromAPtrToADerivedType) {
  IntrusivePtr<DerivedVirtualObject> derived =
      makeIntrusive<DerivedVirtualObject>(&log_, "object");
  IntrusivePtr<VirtualObject> copied = derived;
  IntrusivePtr<VirtualObject> moved = std::move(derived);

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

TEST_F(IntrusivePtrTest, EachConstructorTakesTheFirstReferenceToANewObject) {
  IntrusivePtr<Object> made = makeIntrusive<Object>(&log_, "made");
  IntrusivePtr<Object> fromPointer(new Object(&log_, "pointer"));
  IntrusivePtr<Object> fromReference(*new Object(&log_, "reference"));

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

TEST_F(IntrusivePtrTest, NullptrMakesAnEmptyIntrusivePtrAndEndsAReference) {
  const IntrusivePtr<Object> fromNullptr = nullptr;
  IntrusivePtr<Object> ptr = makeIntrusive<Object>(&log_, "object");

  ptr = nullptr;

  EXPECT_THAT(
      std::tuple(fromNullptr.get(), ptr.get(), log_),
      Eq(std::tuple(nullptr, nullptr, deleted("object"))));
}

TEST_F(IntrusivePtrTest, EqualIntrusivePtrsHoldTheSameObject) {
  const IntrusivePtr<Object> first = makeIntrusive<Object>(&log_, "first");
  const IntrusivePtr<Object> sameObject = first;
  const IntrusivePtr<Object> second = makeIntrusive<Object>(&log_, "second");
  const IntrusivePtr<Object> empty;

  EXPECT_THAT(
      std::vector<bool>(
          {first == sameObject,
           first != second,
           empty == IntrusivePtr<Object>(),
           empty == nullptr,
           nullptr == empty,
           first != nullptr}),
      Each(IsTrue()));
}

TEST_F(IntrusivePtrTest, ComparisonOfTwoPointerTypesTakesNoReference) {
  // adopt() takes no reference, so these pointers hold objects whose count is
  // zero. A comparison that took and ended a reference would delete them.
  Object* const object = new Object(&log_, "object");
  auto* const derived = new DerivedVirtualObject(&log_, "derived");
  IntrusivePtr<Object> mutableObject = IntrusivePtr<Object>::adopt(object);
  IntrusivePtr<const Object> constObject =
      IntrusivePtr<const Object>::adopt(object);
  IntrusivePtr<DerivedVirtualObject> derivedPtr =
      IntrusivePtr<DerivedVirtualObject>::adopt(derived);
  IntrusivePtr<VirtualObject> basePtr =
      IntrusivePtr<VirtualObject>::adopt(derived);

  const std::vector<bool> results({
      mutableObject == constObject,
      constObject == mutableObject,
      basePtr == derivedPtr,
      derivedPtr == basePtr,
  });
  const std::vector<std::string> logAfterComparisons = log_;

  static_cast<void>(mutableObject.detach());
  static_cast<void>(constObject.detach());
  static_cast<void>(derivedPtr.detach());
  static_cast<void>(basePtr.detach());
  delete object;
  delete derived;

  EXPECT_THAT(
      std::tuple(results, logAfterComparisons),
      Eq(std::tuple(std::vector<bool>(4, true), std::vector<std::string>{})));
}

TEST_F(IntrusivePtrTest, ConvertsToTrueOnlyWhenItHoldsAnObject) {
  const IntrusivePtr<Object> empty;
  const IntrusivePtr<Object> holding = makeIntrusive<Object>(&log_, "object");

  EXPECT_THAT(
      std::vector<bool>({static_cast<bool>(empty), static_cast<bool>(holding)}),
      Eq(std::vector<bool>{false, true}));
}

TEST_F(IntrusivePtrTest, UseCountCountsTheReferences) {
  Object* const object = new Object(&log_, "object");
  IntrusivePtr<Object> first(object);
  const std::uint32_t afterFirst = object->use_count();

  const IntrusivePtr<Object> second(object);
  IntrusivePtr<Object> copy = second;
  const std::uint32_t afterCopy = object->use_count();

  const IntrusivePtr<Object> moved = std::move(first);
  const std::uint32_t afterMove = object->use_count();

  copy.reset();

  EXPECT_THAT(
      std::vector<std::uint32_t>(
          {afterFirst, afterCopy, afterMove, object->use_count()}),
      Eq(std::vector<std::uint32_t>{1, 3, 3, 2}));
}

TEST_F(IntrusivePtrTest, UseCountIsZeroDuringTheDelete) {
  std::uint32_t countWhenDeleted = 1;

  makeIntrusive<RecordsItsCountWhenDeleted>(&countWhenDeleted);

  EXPECT_THAT(countWhenDeleted, Eq(std::uint32_t{0}));
}

TEST_F(IntrusivePtrTest, ResetToAnObjectThatOnlyTheOldObjectOwnsKeepsIt) {
  IntrusivePtr<Object> ptr = makeIntrusive<Object>(&log_, "old");
  ptr->next = makeIntrusive<Object>(&log_, "new");

  ptr.reset(ptr->next.get());
  const std::vector<std::string> afterReset = log_;
  const std::uint32_t references = ptr->use_count();
  ptr.reset();

  EXPECT_THAT(
      std::tuple(afterReset, references, log_),
      Eq(std::tuple(
          deleted("old"),
          std::uint32_t{1},
          std::vector<std::string>{"old", "old part", "new", "new part"})));
}

TEST_F(IntrusivePtrTest, AssignmentKeepsAnObjectThatOnlyTheOldObjectOwns) {
  IntrusivePtr<Object> ptr = makeIntrusive<Object>(&log_, "old");
  ptr->next = makeIntrusive<Object>(&log_, "new");

  ptr = ptr->next;
  const std::vector<std::string> afterAssignment = log_;
  const std::uint32_t references = ptr->use_count();
  ptr.reset();

  EXPECT_THAT(
      std::tuple(afterAssignment, references, log_),
      Eq(std::tuple(
          deleted("old"),
          std::uint32_t{1},
          std::vector<std::string>{"old", "old part", "new", "new part"})));
}

TEST_F(IntrusivePtrTest, SwapExchangesTheObjects) {
  IntrusivePtr<Object> first = makeIntrusive<Object>(&log_, "object");
  IntrusivePtr<Object> second;
  Object* const object = first.get();

  first.swap(second);

  EXPECT_THAT(
      std::tuple(first.get(), second.get(), object->use_count(), log_),
      Eq(std::tuple(
          nullptr, object, std::uint32_t{1}, std::vector<std::string>{})));
}

TEST(IntrusivePtrDeathTest, ReferenceDuringTheDeleteFailsADebugCheck) {
  EXPECT_DEBUG_DEATH(makeIntrusive<TakesItselfWhenDeleted>(), "kDying");
  EXPECT_DEBUG_DEATH(makeIntrusive<TakesItsPointerWhenDeleted>(), "kDying");
}

TEST(
    IntrusivePtrDeathTest,
    NullDereferenceFailsACheckInDebugAndSanitizerBuilds) {
  const IntrusivePtr<Object> empty;

  // Other builds have no check, and there a null dereference is undefined
  // behavior.
  if (folly::kIsDebug || folly::kIsSanitize) {
    EXPECT_DEATH((void)*empty, "object_ != nullptr");
    EXPECT_DEATH((void)empty->part, "object_ != nullptr");
  }
}

} // namespace
} // namespace apache::thrift::fast_thrift::test

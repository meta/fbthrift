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

#include <thrift/lib/cpp2/fast_thrift/common/detail/IntrusivePtr.h>

#include <type_traits>
#include <utility>

#include <gtest/gtest.h>

namespace apache::thrift::fast_thrift::detail {
namespace {

struct Counted : NonAtomicRefCounted<Counted> {
  explicit Counted(int& destroyedCount) noexcept : destroyed(&destroyedCount) {}
  ~Counted() { ++*destroyed; }

  int* destroyed;
  IntrusivePtr<Counted> next;
};

static_assert(!std::is_convertible_v<Counted*, IntrusivePtr<Counted>>);
static_assert(std::is_nothrow_move_constructible_v<IntrusivePtr<Counted>>);
static_assert(sizeof(IntrusivePtr<Counted>) == sizeof(Counted*));
static_assert(!std::has_virtual_destructor_v<NonAtomicRefCounted<Counted>>);

TEST(IntrusivePtrTest, DefaultAndNullptrAreNull) {
  const IntrusivePtr<Counted> defaulted;
  const IntrusivePtr<Counted> fromNullptr = nullptr;

  EXPECT_EQ(defaulted.get(), nullptr);
  EXPECT_FALSE(defaulted);
  EXPECT_EQ(defaulted, nullptr);
  EXPECT_EQ(fromNullptr, nullptr);
  EXPECT_EQ(fromNullptr, defaulted);
}

TEST(IntrusivePtrTest, AssigningNullptrReleasesTheObject) {
  int destroyed = 0;
  IntrusivePtr<Counted> ptr(new Counted(destroyed));

  ptr = nullptr;

  EXPECT_EQ(destroyed, 1);
  EXPECT_EQ(ptr, nullptr);
}

TEST(IntrusivePtrTest, ConstructingFromRawPointerAddsAnOwner) {
  int destroyed = 0;
  auto* raw = new Counted(destroyed);

  const IntrusivePtr<Counted> first(raw);
  const IntrusivePtr<Counted> second(raw);

  EXPECT_EQ(first.get(), raw);
  EXPECT_TRUE(first);
  EXPECT_EQ(first, second);
  EXPECT_EQ(raw->use_count(), 2);
}

TEST(IntrusivePtrTest, CopySharesOwnership) {
  int destroyed = 0;
  const IntrusivePtr<Counted> original(new Counted(destroyed));
  {
    const IntrusivePtr<Counted> copy(original);
    EXPECT_EQ(copy, original);
    EXPECT_EQ(original->use_count(), 2);
  }
  EXPECT_EQ(original->use_count(), 1);
  EXPECT_EQ(destroyed, 0);
}

TEST(IntrusivePtrTest, MoveTransfersOwnershipWithoutCounting) {
  int destroyed = 0;
  IntrusivePtr<Counted> source(new Counted(destroyed));
  auto* raw = source.get();

  IntrusivePtr<Counted> constructed(std::move(source));
  EXPECT_EQ(source, nullptr); // NOLINT(bugprone-use-after-move)
  EXPECT_EQ(constructed.get(), raw);
  EXPECT_EQ(raw->use_count(), 1);

  IntrusivePtr<Counted> assigned;
  assigned = std::move(constructed);
  EXPECT_EQ(constructed, nullptr); // NOLINT(bugprone-use-after-move)
  EXPECT_EQ(assigned.get(), raw);
  EXPECT_EQ(raw->use_count(), 1);
}

TEST(IntrusivePtrTest, LastOwnerDeletesTheObject) {
  int destroyed = 0;
  {
    const IntrusivePtr<Counted> first(new Counted(destroyed));
    const IntrusivePtr<Counted> second(first);
    EXPECT_EQ(destroyed, 0);
  }
  EXPECT_EQ(destroyed, 1);
}

TEST(IntrusivePtrTest, AssignmentReleasesThePreviousObject) {
  int destroyedOld = 0;
  int destroyedNew = 0;
  IntrusivePtr<Counted> target(new Counted(destroyedOld));
  const IntrusivePtr<Counted> source(new Counted(destroyedNew));

  target = source;

  EXPECT_EQ(destroyedOld, 1);
  EXPECT_EQ(target, source);
  EXPECT_EQ(source->use_count(), 2);
}

TEST(IntrusivePtrTest, SelfAssignmentKeepsTheObject) {
  int destroyed = 0;
  IntrusivePtr<Counted> ptr(new Counted(destroyed));
  auto* raw = ptr.get();

  ptr = *&ptr;
  EXPECT_EQ(ptr.get(), raw);
  EXPECT_EQ(raw->use_count(), 1);

  ptr = std::move(*&ptr);
  EXPECT_EQ(ptr.get(), raw);
  EXPECT_EQ(raw->use_count(), 1);
  EXPECT_EQ(destroyed, 0);
}

TEST(IntrusivePtrTest, AssigningAnObjectOwnedOnlyByTheOldOneKeepsIt) {
  int destroyedHead = 0;
  int destroyedTail = 0;
  IntrusivePtr<Counted> head(new Counted(destroyedHead));
  head->next.reset(new Counted(destroyedTail));

  head = head->next;

  EXPECT_EQ(destroyedHead, 1);
  EXPECT_EQ(destroyedTail, 0);
  EXPECT_EQ(head->use_count(), 1);
}

TEST(IntrusivePtrTest, ResetReleasesAndReplaces) {
  int destroyedFirst = 0;
  int destroyedSecond = 0;
  IntrusivePtr<Counted> ptr(new Counted(destroyedFirst));

  auto* second = new Counted(destroyedSecond);
  ptr.reset(second);
  EXPECT_EQ(destroyedFirst, 1);
  EXPECT_EQ(ptr.get(), second);
  EXPECT_EQ(second->use_count(), 1);

  ptr.reset();
  EXPECT_EQ(destroyedSecond, 1);
  EXPECT_EQ(ptr, nullptr);
}

TEST(IntrusivePtrTest, SwapExchangesPointees) {
  int destroyed = 0;
  IntrusivePtr<Counted> a(new Counted(destroyed));
  IntrusivePtr<Counted> b;
  auto* raw = a.get();

  a.swap(b);

  EXPECT_EQ(a, nullptr);
  EXPECT_EQ(b.get(), raw);
  EXPECT_EQ(raw->use_count(), 1);
}

struct Copyable : NonAtomicRefCounted<Copyable> {};

TEST(IntrusivePtrTest, CopiedObjectStartsWithNoOwners) {
  const IntrusivePtr<Copyable> original(new Copyable());
  const IntrusivePtr<Copyable> alias(original);

  Copyable copy(*original);
  EXPECT_EQ(copy.use_count(), 0);

  copy = *original;
  EXPECT_EQ(copy.use_count(), 0);
  EXPECT_EQ(original->use_count(), 2);
}

TEST(IntrusivePtrTest, MovedObjectStartsWithNoOwners) {
  const IntrusivePtr<Copyable> original(new Copyable());

  Copyable moved(std::move(*original));
  EXPECT_EQ(moved.use_count(), 0);

  const IntrusivePtr<Copyable> target(new Copyable());
  *target = std::move(moved);
  EXPECT_EQ(target->use_count(), 1);
  EXPECT_EQ(original->use_count(), 1);
}

} // namespace
} // namespace apache::thrift::fast_thrift::detail

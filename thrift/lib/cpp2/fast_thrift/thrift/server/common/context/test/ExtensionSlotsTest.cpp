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

#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ExtensionSlots.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include <gtest/gtest.h>

using namespace apache::thrift::fast_thrift::thrift;

namespace {

struct AlphaExtension {
  EXTENSION_ID(alpha);
  struct ConnState {
    int value{7};
  };
  struct RequestState {
    int value{11};
  };
};

struct BetaExtension {
  EXTENSION_ID(beta);
  struct ConnState {
    std::string value{"beta"};
  };
};

struct OwnedExtension {
  EXTENSION_ID(owned);
  struct RequestState {
    explicit RequestState(int value) : value(value) {}
    explicit RequestState(int* destructions) : destructions(destructions) {}
    ~RequestState() {
      ++destructionCount;
      if (destructions != nullptr) {
        ++*destructions;
      }
    }

    int value{0};
    int* destructions{nullptr};
    static inline int destructionCount{0};
  };
};

ExtensionLayout layoutOf(std::initializer_list<ExtensionId> ids) {
  ExtensionLayoutBuilder builder;
  for (auto id : ids) {
    builder.add(id);
  }
  return std::move(builder).build();
}

} // namespace

TEST(ExtensionSlotsTest, IdsAreDistinctAndCompileTimeConstants) {
  EXPECT_NE(AlphaExtension::kId, BetaExtension::kId);
  static_assert(AlphaExtension::kId != BetaExtension::kId);
}

TEST(ExtensionSlotsTest, UninstalledSlotsFindNothing) {
  ExtensionSlots slots;
  EXPECT_EQ(
      slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), nullptr);
  EXPECT_FALSE(slots.installed(AlphaExtension::kId));
}

TEST(ExtensionSlotsTest, EmptyLayoutInstallsNothing) {
  const ExtensionLayout layout = layoutOf({});
  EXPECT_TRUE(layout.empty());
  EXPECT_EQ(layout.slotCount(), 0);

  ExtensionSlots slots;
  slots.install(layout);
  EXPECT_EQ(
      slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), nullptr);
}

// An installed slot starts empty: the framework reserves it, the extension
// decides when there is anything to publish.
TEST(ExtensionSlotsTest, InstalledSlotStartsNull) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  EXPECT_TRUE(slots.installed(AlphaExtension::kId));
  EXPECT_EQ(
      slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), nullptr);
}

TEST(ExtensionSlotsTest, PublishedStateIsFoundAndNotCopied) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  AlphaExtension::ConnState owned;
  slots.set(AlphaExtension::kId, &owned);

  auto* found = slots.find<AlphaExtension::ConnState>(AlphaExtension::kId);
  ASSERT_EQ(found, &owned);
  owned.value = 42;
  EXPECT_EQ(found->value, 42);
}

TEST(ExtensionSlotsTest, OwnedStateLivesWithSlots) {
  ExtensionLayoutBuilder builder;
  builder.addOwned<OwnedExtension::RequestState>(OwnedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  OwnedExtension::RequestState::destructionCount = 0;

  {
    ExtensionSlots slots;
    slots.install(layout);
    auto& state =
        slots.emplace<OwnedExtension::RequestState>(OwnedExtension::kId, 42);
    EXPECT_EQ(state.value, 42);
    EXPECT_EQ(
        slots.find<OwnedExtension::RequestState>(OwnedExtension::kId), &state);
  }

  EXPECT_EQ(OwnedExtension::RequestState::destructionCount, 1);
}

TEST(ExtensionSlotsTest, ClearingASlotLeavesNothingToRead) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  AlphaExtension::ConnState owned;
  slots.set(AlphaExtension::kId, &owned);
  ASSERT_NE(
      slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), nullptr);

  slots.set(AlphaExtension::kId, nullptr);
  EXPECT_EQ(
      slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), nullptr);
}

TEST(ExtensionSlotsTest, OwningSlotDestroysStateWithSlots) {
  int destructions = 0;
  ExtensionLayoutBuilder builder;
  builder.add(OwnedExtension::kId, [](void* state) noexcept {
    delete static_cast<OwnedExtension::RequestState*>(state);
  });
  const ExtensionLayout layout = std::move(builder).build();

  {
    ExtensionSlots slots;
    slots.install(layout);
    auto* state = new OwnedExtension::RequestState(&destructions);
    slots.adopt(OwnedExtension::kId, state);
    EXPECT_EQ(
        slots.find<OwnedExtension::RequestState>(OwnedExtension::kId), state);
  }

  EXPECT_EQ(destructions, 1);
}

TEST(ExtensionSlotsTest, ClearingOwningSlotDestroysStateExactlyOnce) {
  int destructions = 0;
  ExtensionLayoutBuilder builder;
  builder.add(OwnedExtension::kId, [](void* state) noexcept {
    delete static_cast<OwnedExtension::RequestState*>(state);
  });
  const ExtensionLayout layout = std::move(builder).build();

  ExtensionSlots slots;
  slots.install(layout);
  slots.adopt(
      OwnedExtension::kId, new OwnedExtension::RequestState(&destructions));
  slots.clearOwned(OwnedExtension::kId);
  EXPECT_EQ(destructions, 1);
  EXPECT_EQ(
      slots.find<OwnedExtension::RequestState>(OwnedExtension::kId), nullptr);
}

TEST(ExtensionSlotsTest, EachExtensionGetsItsOwnSlot) {
  const ExtensionLayout layout =
      layoutOf({AlphaExtension::kId, BetaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  AlphaExtension::ConnState alpha;
  BetaExtension::ConnState beta;
  slots.set(AlphaExtension::kId, &alpha);
  slots.set(BetaExtension::kId, &beta);

  EXPECT_EQ(slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), &alpha);
  EXPECT_EQ(slots.find<BetaExtension::ConnState>(BetaExtension::kId), &beta);
}

TEST(ExtensionSlotsTest, InstallOrderDoesNotChangeWhatALookupFinds) {
  const ExtensionLayout forward =
      layoutOf({AlphaExtension::kId, BetaExtension::kId});
  const ExtensionLayout reverse =
      layoutOf({BetaExtension::kId, AlphaExtension::kId});

  AlphaExtension::ConnState alpha;
  ExtensionSlots forwardSlots;
  forwardSlots.install(forward);
  forwardSlots.set(AlphaExtension::kId, &alpha);

  ExtensionSlots reverseSlots;
  reverseSlots.install(reverse);
  reverseSlots.set(AlphaExtension::kId, &alpha);

  EXPECT_EQ(
      forwardSlots.find<AlphaExtension::ConnState>(AlphaExtension::kId),
      reverseSlots.find<AlphaExtension::ConnState>(AlphaExtension::kId));
}

TEST(ExtensionSlotsTest, AnExtensionAbsentFromTheLayoutFindsNothing) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);
  EXPECT_FALSE(slots.installed(BetaExtension::kId));
  EXPECT_EQ(slots.find<BetaExtension::ConnState>(BetaExtension::kId), nullptr);
}

// Storage the creator allocated with the context serves exactly like an array
// the slots allocate themselves, and is left for the creator to free.
TEST(ExtensionSlotsTest, CreatorStorageHoldsTheSlots) {
  ExtensionLayoutBuilder builder;
  builder.add(AlphaExtension::kId);
  builder.addOwned<OwnedExtension::RequestState>(OwnedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  void* storage[2];
  int destructions = 0;

  {
    ExtensionSlots slots;
    slots.install(layout, storage);
    AlphaExtension::ConnState alpha;
    slots.set(AlphaExtension::kId, &alpha);
    slots.emplace<OwnedExtension::RequestState>(
        OwnedExtension::kId, &destructions);
    EXPECT_EQ(slots.borrowedStorageBytes(), layout.storageBytes());
    EXPECT_EQ(
        slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), &alpha);
  }
  EXPECT_EQ(destructions, 1);

  ExtensionSlots owning;
  owning.install(layout);
  EXPECT_EQ(owning.borrowedStorageBytes(), 0);
}

namespace {

struct LoggedState {
  LoggedState(std::vector<std::string>* log, std::string name)
      : log(log), name(std::move(name)) {}
  ~LoggedState() { log->push_back(name); }

  std::vector<std::string>* log;
  std::string name;
};

struct FirstLoggedExtension {
  EXTENSION_ID(first_logged);
  using RequestState = LoggedState;
};

struct SecondLoggedExtension {
  EXTENSION_ID(second_logged);
  using RequestState = LoggedState;
};

struct ClearingExtension {
  EXTENSION_ID(clearing);
  struct RequestState {
    explicit RequestState(ExtensionSlots* slots) : slots(slots) {}
    ~RequestState() { slots->clearOwned(OwnedExtension::kId); }

    ExtensionSlots* slots;
  };
};

} // namespace

// Teardown follows registration order, not the order state was created in.
TEST(ExtensionSlotsTest, OwnedStateIsDestroyedInRegistrationOrder) {
  ExtensionLayoutBuilder builder;
  builder.addOwned<LoggedState>(FirstLoggedExtension::kId);
  builder.addOwned<LoggedState>(SecondLoggedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  std::vector<std::string> log;

  {
    ExtensionSlots slots;
    slots.install(layout);
    slots.emplace<LoggedState>(SecondLoggedExtension::kId, &log, "second");
    slots.emplace<LoggedState>(FirstLoggedExtension::kId, &log, "first");
    EXPECT_TRUE(slots.hasOwnedState());
  }

  const std::vector<std::string> expected{"first", "second"};
  EXPECT_EQ(log, expected);
}

// A destructor that clears a later slot leaves teardown nothing to destroy
// there.
TEST(ExtensionSlotsTest, StateClearedByAnEarlierDestructorIsDestroyedOnce) {
  ExtensionLayoutBuilder builder;
  builder.addOwned<ClearingExtension::RequestState>(ClearingExtension::kId);
  builder.addOwned<OwnedExtension::RequestState>(OwnedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  int destructions = 0;

  {
    ExtensionSlots slots;
    slots.install(layout);
    slots.emplace<ClearingExtension::RequestState>(
        ClearingExtension::kId, &slots);
    slots.emplace<OwnedExtension::RequestState>(
        OwnedExtension::kId, &destructions);
  }

  EXPECT_EQ(destructions, 1);
}

// Different layouts in the same process do not share a 62-extension cap.
TEST(ExtensionSlotsTest, MoreThanSixtyTwoDistinctIdsSucceedAcrossLayouts) {
  constexpr ExtensionId kBaseId = 0x50000000ULL;
  std::vector<ExtensionLayout> layouts;
  std::vector<int> values(100, 0);
  for (std::size_t group = 0; group < 2; ++group) {
    ExtensionLayoutBuilder builder;
    for (std::size_t i = 0; i < 50; ++i) {
      builder.add(kBaseId + group * 50 + i);
    }
    layouts.push_back(std::move(builder).build());
  }

  for (std::size_t group = 0; group < 2; ++group) {
    ExtensionSlots slots;
    slots.install(layouts[group]);
    for (std::size_t i = 0; i < 50; ++i) {
      const auto id = kBaseId + group * 50 + i;
      const auto handle = layouts[group].resolve<int, false>(id);
      ASSERT_TRUE(static_cast<bool>(handle));
      values[group * 50 + i] = static_cast<int>(group * 50 + i + 1);
      slots.set(handle, &values[group * 50 + i]);
    }
    for (std::size_t i = 0; i < 50; ++i) {
      const auto id = kBaseId + group * 50 + i;
      const auto handle = layouts[group].resolve<int, false>(id);
      EXPECT_EQ(slots.find(handle), &values[group * 50 + i]);
      EXPECT_EQ(slots.find<int>(id), &values[group * 50 + i]);
    }
    const auto otherId = kBaseId + (1 - group) * 50;
    EXPECT_FALSE(
        static_cast<bool>(layouts[group].resolve<int, false>(otherId)));
    EXPECT_EQ(slots.find<int>(otherId), nullptr);
  }
}

// A context reads the interned plan, not the handle that installed it.
TEST(ExtensionSlotsTest, SlotsOutliveTheLayoutHandleThatInstalledThem) {
  OwnedExtension::RequestState::destructionCount = 0;
  {
    ExtensionSlots slots;
    {
      ExtensionLayoutBuilder builder;
      builder.addOwned<OwnedExtension::RequestState>(OwnedExtension::kId);
      slots.install(std::move(builder).build());
    }
    slots.emplace<OwnedExtension::RequestState>(OwnedExtension::kId, 42);
    EXPECT_NE(
        slots.find<OwnedExtension::RequestState>(OwnedExtension::kId), nullptr);
  }
  EXPECT_EQ(OwnedExtension::RequestState::destructionCount, 1);
}

TEST(ExtensionSlotsTest, IdenticalLayoutsShareOnePlan) {
  EXPECT_EQ(&ExtensionLayout{}.data(), &layoutOf({}).data());
  EXPECT_EQ(
      &layoutOf({AlphaExtension::kId, BetaExtension::kId}).data(),
      &layoutOf({AlphaExtension::kId, BetaExtension::kId}).data());
  EXPECT_NE(
      &layoutOf({AlphaExtension::kId}).data(),
      &layoutOf({BetaExtension::kId}).data());
}

namespace {

struct alignas(16) AlignedState {
  std::uint64_t words[3]{};
};

struct AlignedExtension {
  EXTENSION_ID(aligned_in_place);
  using RequestState = AlignedState;
};

struct TrivialByteExtension {
  EXTENSION_ID(trivial_byte_in_place);
  using RequestState = std::uint8_t;
  static constexpr bool kRequestStateInPlace = true;
};
static_assert(InPlaceRequestState<TrivialByteExtension>);

struct TrivialWordExtension {
  EXTENSION_ID(trivial_word_in_place);
  using RequestState = std::uint64_t;
  static constexpr bool kRequestStateInPlace = true;
};
static_assert(InPlaceRequestState<TrivialWordExtension>);

struct OptedInWithoutRequestState {
  static constexpr bool kRequestStateInPlace = true;
};
static_assert(OptedInWithoutRequestState::kRequestStateInPlace);
static_assert(!InPlaceRequestState<OptedInWithoutRequestState>);

} // namespace

// State held in place lives in the slot storage, is destroyed with it, and can
// be emplaced again once cleared.
TEST(ExtensionSlotsTest, StateHeldInPlaceLivesInTheSlotStorage) {
  ExtensionLayoutBuilder builder;
  builder.add(AlphaExtension::kId);
  builder.addInPlace<OwnedExtension::RequestState>(OwnedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  alignas(16) std::byte storage[64];
  ASSERT_LE(layout.storageBytes(), sizeof(storage));
  const auto ordinal = OwnedExtension::kId;
  int destructions = 0;

  {
    ExtensionSlots slots;
    slots.install(layout, storage);
    auto* address = reinterpret_cast<std::byte*>(
        &slots.emplace<OwnedExtension::RequestState>(ordinal, &destructions));
    EXPECT_GE(address, storage + sizeof(void*));
    EXPECT_LE(
        address + sizeof(OwnedExtension::RequestState),
        storage + layout.storageBytes());
    slots.clearOwned(ordinal);
    EXPECT_EQ(destructions, 1);
    EXPECT_EQ(slots.find<OwnedExtension::RequestState>(ordinal), nullptr);
    slots.emplace<OwnedExtension::RequestState>(ordinal, &destructions);
  }
  EXPECT_EQ(destructions, 2);
}

TEST(ExtensionSlotsTest, InPlaceStorageOmitsPointerCellsAndPacksByAlignment) {
  ExtensionLayoutBuilder builder;
  builder.addInPlace<TrivialByteExtension::RequestState>(
      TrivialByteExtension::kId);
  builder.addInPlace<AlignedState>(AlignedExtension::kId);
  builder.addInPlace<TrivialWordExtension::RequestState>(
      TrivialWordExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();

  // Packed in decreasing alignment order (16 -> 8 -> 1) with no pointer cells.
  EXPECT_EQ(
      layout.storageBytes(),
      sizeof(AlignedState) + sizeof(std::uint64_t) + sizeof(std::uint8_t));

  ExtensionSlots slots;
  slots.install(layout);
  auto& aligned = slots.emplaceInPlace<AlignedState>(AlignedExtension::kId);
  auto& word = slots.emplaceInPlace<std::uint64_t>(
      TrivialWordExtension::kId, 0xdeadbeefULL);
  auto& byte = slots.emplaceInPlace<std::uint8_t>(TrivialByteExtension::kId, 7);

  EXPECT_EQ(
      reinterpret_cast<std::uintptr_t>(&aligned) % alignof(AlignedState), 0);
  EXPECT_EQ(
      reinterpret_cast<std::uintptr_t>(&word) % alignof(std::uint64_t), 0);
  EXPECT_EQ(slots.find<AlignedState>(AlignedExtension::kId), &aligned);
  EXPECT_EQ(slots.find<std::uint64_t>(TrivialWordExtension::kId), &word);
  EXPECT_EQ(word, 0xdeadbeefULL);
  EXPECT_EQ(slots.find<std::uint8_t>(TrivialByteExtension::kId), &byte);
  EXPECT_EQ(byte, 7);
}

TEST(ExtensionSlotsTest, TriviallyDestructibleInPlaceStateSkipsTeardown) {
  ExtensionLayoutBuilder builder;
  builder.addInPlace<TrivialByteExtension::RequestState>(
      TrivialByteExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  const auto ordinal = TrivialByteExtension::kId;

  ExtensionSlots slots;
  slots.install(layout);
  slots.emplaceInPlace<std::uint8_t>(ordinal, 1);
  EXPECT_TRUE(slots.hasOwnedState());
  EXPECT_FALSE(slots.hasDestroyableState());
  slots.clearOwned(ordinal);
  EXPECT_EQ(slots.find<std::uint8_t>(ordinal), nullptr);
  EXPECT_EQ(slots.emplaceInPlace<std::uint8_t>(ordinal, 2), 2);
}

TEST(ExtensionSlotsTest, StateHeldInPlaceIsAlignedForItsType) {
  ExtensionLayoutBuilder builder;
  builder.add(AlphaExtension::kId);
  builder.addInPlace<AlignedState>(AlignedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  ExtensionSlots slots;
  slots.install(layout);

  auto& state = slots.emplace<AlignedState>(AlignedExtension::kId);
  EXPECT_EQ(
      reinterpret_cast<std::uintptr_t>(&state) % alignof(AlignedState), 0);
}

TEST(ExtensionSlotsDeathTest, StateHeldInPlaceCannotBeAdopted) {
  ExtensionLayoutBuilder builder;
  builder.addInPlace<OwnedExtension::RequestState>(OwnedExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  ExtensionSlots slots;
  slots.install(layout);

  OwnedExtension::RequestState state(1);
  EXPECT_DEATH(
      slots.adopt(OwnedExtension::kId, &state), "emplaced, not adopted");
}

// A default (unresolved) handle always reads absent and aborts on mutation.
TEST(ExtensionSlotsDeathTest, DefaultSlotHandleIsNeverInstalled) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  constexpr ExtensionSlotHandle<AlphaExtension::ConnState, false> kEmpty{};
  EXPECT_EQ(slots.find(kEmpty), nullptr);
  AlphaExtension::ConnState alpha;
  EXPECT_DEATH(slots.set(kEmpty, &alpha), "extension is not installed");
}

TEST(ExtensionSlotsDeathTest, RunningOutOfSlotsInOneLayoutAborts) {
  EXPECT_DEATH(
      {
        ExtensionLayoutBuilder builder;
        for (ExtensionId id = 1; id <= detail::kMaxSlotsPerLayout + 1; ++id) {
          builder.add(0x60000000ULL + id);
        }
      },
      "too many fast_thrift extensions in one layout");
}

TEST(ExtensionSlotsDeathTest, DuplicateIdsAbortAtInstall) {
  ExtensionLayoutBuilder builder;
  builder.add(AlphaExtension::kId);
  EXPECT_DEATH(
      builder.add(AlphaExtension::kId),
      "two fast_thrift extensions share one id");
}

TEST(ExtensionSlotsDeathTest, PublishingToAnUninstalledExtensionAborts) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  BetaExtension::ConnState beta;
  EXPECT_DEATH(
      slots.set(BetaExtension::kId, &beta), "extension is not installed");
}

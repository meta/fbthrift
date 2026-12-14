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

struct DeltaExtension {
  EXTENSION_ID(delta);
  struct ConnState {
    int value{0};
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

// Past the inline capacity the array spills to the heap; nothing about the
// contract changes, which is what makes the inline size a threshold rather
// than a limit.
TEST(ExtensionSlotsTest, MoreExtensionsThanInlineCapacityStillWork) {
  ExtensionLayoutBuilder builder;
  builder.add(AlphaExtension::kId);
  builder.add(BetaExtension::kId);
  for (ExtensionId id = 2; id < ExtensionSlots::kInlineSlots; ++id) {
    builder.add(id);
  }
  builder.add(DeltaExtension::kId);
  const ExtensionLayout layout = std::move(builder).build();
  ASSERT_GT(layout.slotCount(), ExtensionSlots::kInlineSlots);

  ExtensionSlots slots;
  slots.install(layout);

  AlphaExtension::ConnState alpha;
  DeltaExtension::ConnState delta;
  slots.set(AlphaExtension::kId, &alpha);
  slots.set(DeltaExtension::kId, &delta);

  EXPECT_EQ(slots.find<AlphaExtension::ConnState>(AlphaExtension::kId), &alpha);
  EXPECT_EQ(slots.find<DeltaExtension::ConnState>(DeltaExtension::kId), &delta);
  EXPECT_EQ(slots.find<BetaExtension::ConnState>(BetaExtension::kId), nullptr);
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

// Different layouts in the same process do not share a 62-extension cap, and
// per-layout handles work without touching the layout on lookups.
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
      const auto handle = layouts[group].resolve<int>(id);
      ASSERT_TRUE(static_cast<bool>(handle));
      values[group * 50 + i] = static_cast<int>(group * 50 + i + 1);
      slots.set(handle, &values[group * 50 + i]);
    }
    for (std::size_t i = 0; i < 50; ++i) {
      const auto id = kBaseId + group * 50 + i;
      const auto handle = layouts[group].resolve<int>(id);
      EXPECT_EQ(slots.find(handle), &values[group * 50 + i]);
      EXPECT_EQ(slots.find<int>(id), &values[group * 50 + i]);
    }
    const auto otherId = kBaseId + (1 - group) * 50;
    EXPECT_FALSE(static_cast<bool>(layouts[group].resolve<int>(otherId)));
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

// A default (unresolved) handle always reads absent and aborts on mutation.
TEST(ExtensionSlotsDeathTest, DefaultSlotHandleIsNeverInstalled) {
  const ExtensionLayout layout = layoutOf({AlphaExtension::kId});
  ExtensionSlots slots;
  slots.install(layout);

  constexpr ExtensionSlotHandle<AlphaExtension::ConnState> emptyHandle{};
  EXPECT_FALSE(static_cast<bool>(emptyHandle));
  EXPECT_EQ(slots.find(emptyHandle), nullptr);
  AlphaExtension::ConnState alpha;
  EXPECT_DEATH(slots.set(emptyHandle, &alpha), "extension is not installed");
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

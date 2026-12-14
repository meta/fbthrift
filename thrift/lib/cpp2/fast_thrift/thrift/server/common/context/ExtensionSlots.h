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
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/lang/SafeAssert.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>

namespace apache::thrift::fast_thrift::thrift {

// An extension's identity. Derived from its name at compile time, so a lookup
// compares against an immediate rather than hashing or consulting RTTI.
using ExtensionId = std::uint64_t;

/**
 * Declares an extension's identity. Place it in the extension's own type,
 * alongside the state it wants a context to carry:
 *
 *   struct SapExtension {
 *     EXTENSION_ID(sap);
 *     using ConnState = PerConnectionInternalFields;
 *     using RequestState = PerRequestInternalFields;
 *   };
 *
 * One identity serves both scopes; which one a lookup reaches is decided by
 * which context it is asked of. An extension that wants storage at only one
 * scope declares only that alias, and asking a context for the other does not
 * compile.
 */
#define EXTENSION_ID(name)                                                  \
  static constexpr ::apache::thrift::fast_thrift::thrift::ExtensionId kId = \
      ::apache::thrift::fast_thrift::channel_pipeline::fnv1a_hash(#name)

/**
 * A per-server 4-byte handle identifying one installed extension slot within
 * a built `ExtensionLayout`. Resolved once (e.g. at connection setup) and
 * reused across requests so hot-path lookups touch only `present_` and
 * `storage_`, never `layout_` or any process-wide table.
 */
template <class State, bool InPlace = false>
struct ExtensionSlotHandle {
  using StateType = State;
  static constexpr bool kInPlace = InPlace;

  std::uint16_t byteOffset{0};
  std::uint8_t slotBit{0}; // 1..62 when installed on this layout, 0 otherwise
  std::uint8_t reserved{0};

  explicit constexpr operator bool() const noexcept { return slotBit != 0; }
};

static_assert(sizeof(ExtensionSlotHandle<int, false>) == 4);

class ExtensionLayoutBuilder;

namespace detail {

// Bits 1..62 of a context's presence word belong to slots 0..61 of that
// context's layout; bit 0 is always 0 (absent), and bit 63 says whether the
// context owns its slot storage.
inline constexpr std::size_t kMaxSlotsPerLayout = 62;

constexpr std::uint64_t slotMask(unsigned slotBit) noexcept {
  return std::uint64_t{1} << slotBit;
}

/**
 * One installed extension's slot: the id it answers to, its registration
 * index, and where in a context's storage its pointer or in-place state lives.
 */
struct ExtensionSlotEntry {
  using Deleter = void (*)(void*) noexcept;

  ExtensionId id{0};
  std::uint8_t index{0};
  std::uint8_t inPlaceAlign{0};
  std::uint16_t offset{0};
  std::uint16_t inPlaceSize{0};
  Deleter deleter{nullptr};

  bool isInPlace() const noexcept { return inPlaceSize != 0; }

  bool operator==(const ExtensionSlotEntry&) const = default;
};

/**
 * The immutable plan an `ExtensionLayout` names. Interned by content and never
 * freed, so a context built from it stays valid after its server and every
 * layout handle are gone.
 */
class ExtensionLayoutData {
 public:
  const ExtensionSlotEntry* entries() const noexcept { return entries_.data(); }
  std::size_t entryCount() const noexcept { return entries_.size(); }
  std::uint64_t ownedMask() const noexcept { return ownedMask_; }
  std::uint64_t inPlaceMask() const noexcept { return inPlaceMask_; }
  std::uint64_t destroyMask() const noexcept { return destroyMask_; }
  // Pointer cells for borrowed/heap-owned slots, then packed in-place state.
  std::size_t storageBytes() const noexcept { return storageBytes_; }

  const ExtensionSlotEntry* FOLLY_NULLABLE
  findEntry(ExtensionId id) const noexcept {
    const auto* const data = entries_.data();
    const std::size_t count = entries_.size();
    for (std::size_t i = 0; i < count; ++i) {
      if (data[i].id == id) {
        return &data[i];
      }
    }
    return nullptr;
  }

  template <class State, bool InPlace = false>
  ExtensionSlotHandle<State, InPlace> resolve(ExtensionId id) const noexcept {
    const auto* const entry = findEntry(id);
    if (entry == nullptr) {
      return {};
    }
    if constexpr (InPlace) {
      FOLLY_SAFE_CHECK(
          entry->isInPlace(), "extension state is not held in place");
      FOLLY_SAFE_DCHECK(
          sizeof(State) <= entry->inPlaceSize &&
              alignof(State) <= entry->inPlaceAlign,
          "extension state does not fit the storage reserved for it");
    } else {
      FOLLY_SAFE_CHECK(
          !entry->isInPlace(),
          "extension state held in place requires an in-place slot handle");
    }
    return ExtensionSlotHandle<State, InPlace>{
        .byteOffset = entry->offset,
        .slotBit = static_cast<std::uint8_t>(entry->index + 1),
    };
  }

 private:
  friend class ::apache::thrift::fast_thrift::thrift::ExtensionLayoutBuilder;

  std::uint64_t ownedMask_{0};
  std::uint64_t inPlaceMask_{0};
  std::uint64_t destroyMask_{0};
  std::uint32_t storageBytes_{0};
  std::vector<ExtensionSlotEntry> entries_;
};

// Startup only.
inline const ExtensionLayoutData& internExtensionLayout(
    ExtensionLayoutData&& data) {
  struct Registry {
    std::mutex mutex;
    std::vector<std::unique_ptr<const ExtensionLayoutData>> layouts;
  };
  // Leaked, like the plans it holds.
  static auto* const registry = new Registry();
  const std::lock_guard lock(registry->mutex);
  for (const auto& layout : registry->layouts) {
    if (std::equal(
            data.entries(),
            data.entries() + data.entryCount(),
            layout->entries(),
            layout->entries() + layout->entryCount())) {
      return *layout;
    }
  }
  registry->layouts.push_back(
      std::make_unique<const ExtensionLayoutData>(std::move(data)));
  return *registry->layouts.back();
}

inline const ExtensionLayoutData& emptyExtensionLayoutData() {
  // Leaked, like interned plans.
  static const auto* const empty = new ExtensionLayoutData();
  return *empty;
}

} // namespace detail

// An extension whose request state each context reserves storage for, so
// `emplaceState` constructs it there instead of allocating it.
template <class Ext>
concept InPlaceRequestState = requires {
  typename Ext::RequestState;
  requires Ext::kRequestStateInPlace;
};

/**
 * The slot plan for one scope: which extensions installed, and which slot each
 * one owns.
 *
 * Built while the server starts, once all extensions have registered, and
 * immutable after. Every connection and request on that server reads the same
 * plan without synchronization. Indices are assigned in registration order,
 * which is also the order owned state is destroyed in.
 *
 * An entry may additionally describe request state owned by its context. Its
 * destructor is stored once in this shared layout, not once per request.
 *
 * A copyable handle: contexts point at the interned plan, not at the handle.
 */
class ExtensionLayout {
 public:
  ExtensionLayout() = default;

  const detail::ExtensionSlotEntry* entries() const noexcept {
    return data_->entries();
  }
  std::size_t entryCount() const noexcept { return data_->entryCount(); }
  std::size_t slotCount() const noexcept { return data_->entryCount(); }
  std::size_t storageBytes() const noexcept { return data_->storageBytes(); }
  bool empty() const noexcept { return data_->entryCount() == 0; }
  const detail::ExtensionLayoutData& data() const noexcept { return *data_; }

  template <class State, bool InPlace = false>
  ExtensionSlotHandle<State, InPlace> resolve(ExtensionId id) const noexcept {
    return data_->template resolve<State, InPlace>(id);
  }

 private:
  friend class ExtensionLayoutBuilder;

  explicit ExtensionLayout(const detail::ExtensionLayoutData& data) noexcept
      : data_(&data) {}

  const detail::ExtensionLayoutData* data_{&detail::emptyExtensionLayoutData()};
};

/**
 * Accumulates installed extensions into a layout.
 *
 * Used once per scope while the server starts, before it accepts anything.
 */
class ExtensionLayoutBuilder {
 public:
  void add(ExtensionId id) { add(id, nullptr); }

  void add(ExtensionId id, detail::ExtensionSlotEntry::Deleter deleter) {
    for (const auto& entry : data_.entries_) {
      FOLLY_SAFE_CHECK(
          entry.id != id, "two fast_thrift extensions share one id");
    }
    FOLLY_SAFE_CHECK(
        data_.entries_.size() < detail::kMaxSlotsPerLayout,
        "too many fast_thrift extensions in one layout");
    const auto index = static_cast<std::uint8_t>(data_.entries_.size());
    data_.entries_.push_back(
        detail::ExtensionSlotEntry{
            .id = id, .index = index, .deleter = deleter});
    if (deleter != nullptr) {
      const auto bit = detail::slotMask(index + 1);
      data_.ownedMask_ |= bit;
      data_.destroyMask_ |= bit;
    }
  }

  template <class State>
  void addOwned(ExtensionId id) {
    add(id, +[](void* state) noexcept { delete static_cast<State*>(state); });
  }

  // Reserves storage for `State` in every context's slot storage, where
  // `ExtensionSlots::emplace` constructs it without allocating. Such state is
  // emplaced, never adopted.
  template <class State>
  void addInPlace(ExtensionId id) {
    static_assert(alignof(State) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
    static_assert(sizeof(State) <= std::numeric_limits<std::uint16_t>::max());
    detail::ExtensionSlotEntry::Deleter deleter = nullptr;
    if constexpr (!std::is_trivially_destructible_v<State>) {
      deleter = +[](void* state) noexcept {
        std::destroy_at(static_cast<State*>(state));
      };
    }
    add(id, deleter);
    auto& entry = data_.entries_.back();
    entry.inPlaceAlign = alignof(State);
    entry.inPlaceSize = sizeof(State);
    const auto bit = detail::slotMask(entry.index + 1);
    data_.ownedMask_ |= bit;
    data_.inPlaceMask_ |= bit;
  }

  // Replays an entry from an existing layout, preserving in-place metadata.
  void addEntry(const detail::ExtensionSlotEntry& source) {
    add(source.id, source.deleter);
    if (source.isInPlace()) {
      auto& entry = data_.entries_.back();
      entry.inPlaceAlign = source.inPlaceAlign;
      entry.inPlaceSize = source.inPlaceSize;
      const auto bit = detail::slotMask(entry.index + 1);
      data_.ownedMask_ |= bit;
      data_.inPlaceMask_ |= bit;
    }
  }

  ExtensionLayout build() && {
    if (data_.entries_.empty()) {
      return ExtensionLayout();
    }
    std::size_t bytes = 0;
    std::vector<std::size_t> inPlaceIndices;
    for (std::size_t i = 0; i < data_.entries_.size(); ++i) {
      auto& entry = data_.entries_[i];
      if (entry.isInPlace()) {
        inPlaceIndices.push_back(i);
      } else {
        entry.offset = static_cast<std::uint16_t>(bytes);
        bytes += sizeof(void*);
      }
    }
    std::stable_sort(
        inPlaceIndices.begin(),
        inPlaceIndices.end(),
        [&](std::size_t lhs, std::size_t rhs) {
          return data_.entries_[lhs].inPlaceAlign >
              data_.entries_[rhs].inPlaceAlign;
        });
    for (const std::size_t i : inPlaceIndices) {
      auto& entry = data_.entries_[i];
      bytes = (bytes + entry.inPlaceAlign - 1) / entry.inPlaceAlign *
          entry.inPlaceAlign;
      FOLLY_SAFE_CHECK(
          bytes + entry.inPlaceSize <=
              std::numeric_limits<std::uint16_t>::max(),
          "fast_thrift extension state held in place is too large");
      entry.offset = static_cast<std::uint16_t>(bytes);
      bytes += entry.inPlaceSize;
    }
    data_.storageBytes_ = static_cast<std::uint32_t>(bytes);
    return ExtensionLayout(detail::internExtensionLayout(std::move(data_)));
  }

 private:
  detail::ExtensionLayoutData data_;
};

/**
 * A context's extension slots: one pointer per non-in-place installed
 * extension, packed in-place state after, and a per-layout presence word
 * saying which of this layout's slots currently hold state.
 *
 * Hot-path extensions resolve a 4-byte `ExtensionSlotHandle` once per
 * connection and access slots with 2–3 instructions (`present_` + `storage_`),
 * never reading `layout_`. Handle-less callers fall back to scanning
 * `layout_->entries_` by 64-bit `ExtensionId`.
 *
 * Non-copyable and non-movable: a context stays where it was built.
 */
class ExtensionSlots {
 public:
  ExtensionSlots() = default;
  ~ExtensionSlots() {
    if (present_ != 0 &&
        ((present_ & kOwnsStorage) != 0 ||
         (present_ & layout_->destroyMask()) != 0)) [[unlikely]] {
      destroySlow();
    }
  }

  template <typename AfterDelete>
  void clearAllOwned(AfterDelete&& afterDelete) noexcept {
    if (present_ == 0) {
      return;
    }
    const auto* const layout = layout_;
    const auto destroyMask = layout->destroyMask();
    if ((present_ & destroyMask) == 0) {
      return;
    }
    const auto* const entries = layout->entries();
    const std::size_t count = layout->entryCount();
    for (std::size_t i = 0; i < count; ++i) {
      const auto& entry = entries[i];
      const auto bit = detail::slotMask(entry.index + 1);
      if (entry.deleter == nullptr || (present_ & bit) == 0) {
        continue;
      }
      retract(bit);
      void* const state = entry.isInPlace()
          ? static_cast<void*>(storage_ + entry.offset)
          : *reinterpret_cast<void* const*>(storage_ + entry.offset);
      entry.deleter(state);
      if ((present_ & destroyMask) == 0) {
        break;
      }
      afterDelete();
    }
  }

  bool hasOwnedState() const noexcept {
    const auto live = present_ & ~kOwnsStorage;
    return live != 0 && (live & layout_->ownedMask()) != 0;
  }

  bool hasDestroyableState() const noexcept {
    const auto live = present_ & ~kOwnsStorage;
    return live != 0 && (live & layout_->destroyMask()) != 0;
  }

  void install(const ExtensionLayout& layout) {
    FOLLY_SAFE_CHECK(layout_ == nullptr, "extension slots installed twice");
    if (layout.empty()) {
      return;
    }
    auto* storage =
        static_cast<std::byte*>(::operator new(layout.storageBytes()));
    layout_ = &layout.data();
    storage_ = storage;
    present_ = kOwnsStorage;
  }

  bool install(const ExtensionLayout& layout, void* storage) noexcept {
    FOLLY_SAFE_CHECK(layout_ == nullptr, "extension slots installed twice");
    if (layout.empty()) {
      return false;
    }
    layout_ = &layout.data();
    storage_ = static_cast<std::byte*>(storage);
    return true;
  }

  std::size_t borrowedStorageBytes() const noexcept {
    return storage_ == nullptr || ownsStorage() ? 0 : layout_->storageBytes();
  }

  template <class State, bool InPlace = false>
  ExtensionSlotHandle<State, InPlace> resolve(ExtensionId id) const noexcept {
    return layout_ == nullptr ? ExtensionSlotHandle<State, InPlace>{}
                              : layout_->template resolve<State, InPlace>(id);
  }

  // === Handle-based fast path (no layout_ reads) ===

  template <class State, bool InPlace>
  State* FOLLY_NULLABLE
  find(ExtensionSlotHandle<State, InPlace> handle) const noexcept {
    if ((present_ & detail::slotMask(handle.slotBit)) == 0) {
      return nullptr;
    }
    auto* const slot = storage_ + handle.byteOffset;
    if constexpr (InPlace) {
      return std::launder(reinterpret_cast<State*>(slot));
    } else {
      return *reinterpret_cast<State* const*>(slot);
    }
  }

  template <class State>
  void set(
      ExtensionSlotHandle<State, false> handle,
      State* FOLLY_NULLABLE state) noexcept {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->entryCount() &&
            layout_->entries()[handle.slotBit - 1].offset == handle.byteOffset,
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) == 0,
        "owning extension state must be adopted, not borrowed");
    if (state == nullptr) {
      retract(bit);
    } else {
      *reinterpret_cast<void**>(storage_ + handle.byteOffset) = state;
      publish(bit);
    }
  }

  template <class State>
  void adopt(ExtensionSlotHandle<State, false> handle, State* state) noexcept {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->entryCount() &&
            layout_->entries()[handle.slotBit - 1].offset == handle.byteOffset,
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) != 0 &&
            (layout_->inPlaceMask() & bit) == 0,
        "borrowed or in-place extension state cannot be adopted");
    FOLLY_SAFE_CHECK(state != nullptr, "owned extension state cannot be null");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    *reinterpret_cast<void**>(storage_ + handle.byteOffset) = state;
    publish(bit);
  }

  template <class State, bool InPlace, class... Args>
  State& emplace(ExtensionSlotHandle<State, InPlace> handle, Args&&... args) {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->entryCount() &&
            layout_->entries()[handle.slotBit - 1].offset == handle.byteOffset,
        "extension handle does not match installed layout");
    if constexpr (InPlace) {
      FOLLY_SAFE_DCHECK(
          (layout_->inPlaceMask() & bit) != 0,
          "extension state is not held in place");
      auto* state = ::new (storage_ + handle.byteOffset)
          State(std::forward<Args>(args)...);
      publish(bit);
      return *state;
    } else {
      FOLLY_SAFE_DCHECK(
          (layout_->ownedMask() & bit) != 0 &&
              (layout_->inPlaceMask() & bit) == 0,
          "extension state is not heap-owned");
      auto* state = new State(std::forward<Args>(args)...);
      *reinterpret_cast<void**>(storage_ + handle.byteOffset) = state;
      publish(bit);
      return *state;
    }
  }

  template <class State, bool InPlace>
  void clearOwned(ExtensionSlotHandle<State, InPlace> handle) noexcept {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->entryCount() &&
            layout_->entries()[handle.slotBit - 1].offset == handle.byteOffset,
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) != 0,
        "borrowed extension state is not owned");
    if (!isPresent(bit)) {
      return;
    }
    retract(bit);
    if constexpr (InPlace) {
      if constexpr (!std::is_trivially_destructible_v<State>) {
        std::destroy_at(
            std::launder(
                reinterpret_cast<State*>(storage_ + handle.byteOffset)));
      }
    } else {
      const auto& entry = layout_->entries()[handle.slotBit - 1];
      entry.deleter(
          *reinterpret_cast<void* const*>(storage_ + handle.byteOffset));
    }
  }

  // === ExtensionId fallback (handle-less callers, bridge, tests) ===

  template <class State>
  State* FOLLY_NULLABLE findPointer(ExtensionId id) const noexcept {
    if ((present_ & ~kOwnsStorage) == 0) {
      return nullptr;
    }
    const auto* const entry = layout_->findEntry(id);
    if (entry == nullptr || !isPresent(detail::slotMask(entry->index + 1))) {
      return nullptr;
    }
    return *reinterpret_cast<State* const*>(storage_ + entry->offset);
  }

  template <class State>
  State* FOLLY_NULLABLE find(ExtensionId id) const noexcept {
    if ((present_ & ~kOwnsStorage) == 0) {
      return nullptr;
    }
    const auto* const entry = layout_->findEntry(id);
    if (entry == nullptr) {
      return nullptr;
    }
    const auto bit = detail::slotMask(entry->index + 1);
    if (!isPresent(bit)) {
      return nullptr;
    }
    auto* const slot = storage_ + entry->offset;
    if (entry->isInPlace()) [[likely]] {
      return std::launder(reinterpret_cast<State*>(slot));
    }
    return *reinterpret_cast<State* const*>(slot);
  }

  void set(ExtensionId id, void* FOLLY_NULLABLE state) noexcept {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        (layout_->ownedMask() & bit) == 0,
        "owning extension state must be adopted, not borrowed");
    if (state == nullptr) {
      retract(bit);
    } else {
      *reinterpret_cast<void**>(storage_ + entry.offset) = state;
      publish(bit);
    }
  }

  void adopt(ExtensionId id, void* state) noexcept {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        (layout_->ownedMask() & bit) != 0,
        "borrowed extension state cannot be adopted");
    FOLLY_SAFE_CHECK(
        !entry.isInPlace(),
        "extension state held in place is emplaced, not adopted");
    FOLLY_SAFE_CHECK(state != nullptr, "owned extension state cannot be null");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    *reinterpret_cast<void**>(storage_ + entry.offset) = state;
    publish(bit);
  }

  void clearOwned(ExtensionId id) noexcept {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        (layout_->ownedMask() & bit) != 0,
        "borrowed extension state is not owned");
    if (!isPresent(bit)) {
      return;
    }
    retract(bit);
    if ((layout_->destroyMask() & bit) == 0) {
      return;
    }
    void* const state = entry.isInPlace()
        ? static_cast<void*>(storage_ + entry.offset)
        : *reinterpret_cast<void* const*>(storage_ + entry.offset);
    entry.deleter(state);
  }

  template <class State, class... Args>
  State& emplaceInPlace(ExtensionId id, Args&&... args) {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(entry.isInPlace(), "extension state is not held in place");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    FOLLY_SAFE_DCHECK(
        sizeof(State) <= entry.inPlaceSize &&
            alignof(State) <= entry.inPlaceAlign,
        "extension state does not fit the storage reserved for it");
    auto* state =
        ::new (storage_ + entry.offset) State(std::forward<Args>(args)...);
    publish(bit);
    return *state;
  }

  template <class State, class... Args>
  State& emplaceOnHeap(ExtensionId id, Args&&... args) {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        (layout_->ownedMask() & bit) != 0, "extension state is not owned");
    FOLLY_SAFE_CHECK(
        !entry.isInPlace(),
        "extension state held in place must be emplaced in place");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    auto* state = new State(std::forward<Args>(args)...);
    *reinterpret_cast<void**>(storage_ + entry.offset) = state;
    publish(bit);
    return *state;
  }

  template <class State, class... Args>
  State& emplace(ExtensionId id, Args&&... args) {
    const auto& entry = installedEntry(id);
    if (entry.isInPlace()) {
      return emplaceInPlace<State>(id, std::forward<Args>(args)...);
    }
    return emplaceOnHeap<State>(id, std::forward<Args>(args)...);
  }

  bool installed(ExtensionId id) const noexcept {
    return layout_ != nullptr && layout_->findEntry(id) != nullptr;
  }

  ExtensionSlots(const ExtensionSlots&) = delete;
  ExtensionSlots& operator=(const ExtensionSlots&) = delete;
  ExtensionSlots(ExtensionSlots&&) = delete;
  ExtensionSlots& operator=(ExtensionSlots&&) = delete;

 private:
  FOLLY_NOINLINE void destroySlow() noexcept {
    clearAllOwned([]() noexcept {});
    if (ownsStorage()) {
      ::operator delete(storage_, layout_->storageBytes());
    }
  }

  const detail::ExtensionSlotEntry& installedEntry(
      ExtensionId id) const noexcept {
    const auto* const entry =
        layout_ == nullptr ? nullptr : layout_->findEntry(id);
    FOLLY_SAFE_CHECK(entry != nullptr, "extension is not installed");
    return *entry;
  }

  static constexpr std::uint64_t kOwnsStorage = std::uint64_t{1} << 63;

  bool isPresent(std::uint64_t bit) const noexcept {
    return (present_ & bit) != 0;
  }
  bool ownsStorage() const noexcept { return isPresent(kOwnsStorage); }

  void publish(std::uint64_t bit) noexcept { present_ |= bit; }
  void retract(std::uint64_t bit) noexcept { present_ &= ~bit; }

  const detail::ExtensionLayoutData* FOLLY_NULLABLE layout_{nullptr};
  std::uint64_t present_{0};
  std::byte* FOLLY_NULLABLE storage_{nullptr};
};

static_assert(
    sizeof(void*) != sizeof(std::uint64_t) ||
    sizeof(ExtensionSlots) == 3 * sizeof(void*));

} // namespace apache::thrift::fast_thrift::thrift

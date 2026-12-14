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
#include <cstdint>
#include <memory>
#include <mutex>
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
 * A per-layout resolved handle to one extension slot.
 *
 * Resolved once per connection from an `ExtensionLayout` and reused on every
 * request without touching the layout again. A default-constructed handle has
 * `slotBit == 0` and always reads absent (bit 0 of `present_` is never set).
 */
template <class State>
struct ExtensionSlotHandle {
  std::uint8_t slotBit{0};

  explicit operator bool() const noexcept { return slotBit != 0; }
};

static_assert(sizeof(ExtensionSlotHandle<int>) == 1);

namespace detail {

// Bits 1..62 of a context's presence word belong to slots 0..61 of that
// context's layout; bit 0 is always 0 (absent), and bit 63 says whether the
// context owns its slot storage.
inline constexpr std::size_t kMaxSlotsPerLayout = 62;

constexpr std::uint64_t slotMask(unsigned slotBit) noexcept {
  return std::uint64_t{1} << slotBit;
}

/**
 * One installed extension's slot: the id it answers to and which pointer in a
 * context's slot array belongs to it.
 */
struct ExtensionSlotEntry {
  using Deleter = void (*)(void*) noexcept;

  ExtensionId id{0};
  std::uint8_t index{0};
  Deleter deleter{nullptr};

  bool operator==(const ExtensionSlotEntry&) const = default;
};

/**
 * The immutable plan an `ExtensionLayout` refers to, and every context
 * installed from it reads.
 *
 * Kept process-immortal and interned by value: a server produces at most two
 * distinct plans (connection and request), and a context whose handler or
 * server has already shut down still reads valid metadata.
 */
struct ExtensionLayoutData {
  std::uint64_t ownedMask_{0};
  std::vector<ExtensionSlotEntry> entries_;

  const ExtensionSlotEntry* entries() const noexcept { return entries_.data(); }
  std::size_t entryCount() const noexcept { return entries_.size(); }
  std::size_t slotCount() const noexcept { return entries_.size(); }
  bool empty() const noexcept { return entries_.empty(); }
  std::uint64_t ownedMask() const noexcept { return ownedMask_; }

  template <class State>
  ExtensionSlotHandle<State> resolve(ExtensionId id) const noexcept {
    for (const auto& entry : entries_) {
      if (entry.id == id) {
        return ExtensionSlotHandle<State>{
            .slotBit = static_cast<std::uint8_t>(entry.index + 1),
        };
      }
    }
    return {};
  }

  bool operator==(const ExtensionLayoutData& other) const noexcept {
    return ownedMask_ == other.ownedMask_ && entries_ == other.entries_;
  }
};

inline const ExtensionLayoutData& emptyExtensionLayoutData() noexcept {
  // Leaked: a context can outlive static destruction.
  static const auto* const empty = new ExtensionLayoutData();
  return *empty;
}

inline const ExtensionLayoutData& internExtensionLayout(
    ExtensionLayoutData candidate) {
  if (candidate.empty()) {
    return emptyExtensionLayoutData();
  }
  struct Registry {
    std::mutex mutex;
    std::vector<std::unique_ptr<const ExtensionLayoutData>> layouts;
  };
  // Leaked: a context can outlive static destruction.
  static auto* const registry = new Registry();
  const std::lock_guard lock(registry->mutex);
  for (const auto& existing : registry->layouts) {
    if (*existing == candidate) {
      return *existing;
    }
  }
  registry->layouts.push_back(
      std::make_unique<const ExtensionLayoutData>(std::move(candidate)));
  return *registry->layouts.back();
}

} // namespace detail

/**
 * A lightweight handle to the immutable slot plan for one scope.
 *
 * Built while the server starts, once all extensions have registered, and
 * immutable after. Copying or discarding the handle does not affect contexts
 * installed from it: they point at the interned plan directly.
 */
class ExtensionLayout {
 public:
  ExtensionLayout() noexcept : data_(&detail::emptyExtensionLayoutData()) {}

  const detail::ExtensionLayoutData& data() const noexcept { return *data_; }
  const detail::ExtensionSlotEntry* entries() const noexcept {
    return data_->entries();
  }
  std::size_t entryCount() const noexcept { return data_->entryCount(); }
  std::size_t slotCount() const noexcept { return data_->slotCount(); }
  bool empty() const noexcept { return data_->empty(); }

  std::uint64_t ownedMask() const noexcept { return data_->ownedMask(); }

  template <class State>
  ExtensionSlotHandle<State> resolve(ExtensionId id) const noexcept {
    return data_->template resolve<State>(id);
  }

 private:
  friend class ExtensionLayoutBuilder;

  explicit ExtensionLayout(const detail::ExtensionLayoutData& data) noexcept
      : data_(&data) {}

  const detail::ExtensionLayoutData* data_;
};

/**
 * Accumulates installed extensions into a layout.
 *
 * Used once per scope while the server starts, before it accepts anything.
 */
class ExtensionLayoutBuilder {
 public:
  /**
   * Reserves a slot for `id`.
   *
   * A slot added this way holds a borrowed pointer. `addOwned` instead records
   * the destructor for state the context owns — allocated through
   * `ExtensionSlots::emplace`, or adopted through `ExtensionSlots::adopt`.
   *
   * A repeated id aborts. Two extensions reaching one slot is the failure this
   * mechanism exists to prevent, and startup is the only point at which it can
   * be caught rather than silently aliasing state under traffic.
   */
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
      data_.ownedMask_ |= detail::slotMask(index + 1);
    }
  }

  template <class State>
  void addOwned(ExtensionId id) {
    add(id, +[](void* state) noexcept { delete static_cast<State*>(state); });
  }

  ExtensionLayout build() && {
    return ExtensionLayout(detail::internExtensionLayout(std::move(data_)));
  }

 private:
  detail::ExtensionLayoutData data_;
};

/**
 * A context's extension slots: one pointer per installed extension, and a
 * presence word saying which of them currently hold state.
 *
 * The framework owns the array. Borrowed slots hold state managed by their
 * publisher; owned slots hold extension state — adopted through `adopt` or
 * allocated through `emplace` — and destroy it with the context.
 *
 * Bit `index + 1` of the presence word is set exactly while slot `index` holds
 * state, so handle-based lookups answer hits and misses from the context alone
 * without reading the layout. Slots are mutated only on the context's EventBase
 * before handoff or after all cross-thread readers have finished.
 *
 * Slots are installed after construction rather than built in, so a context
 * created without a layout — every test that does not exercise an extension —
 * costs nothing and reads every lookup as "not installed".
 *
 * The array is storage the context's creator allocated with it, sized from the
 * layout before anything is constructed; a context built without such storage
 * allocates its own.
 *
 * Non-copyable and non-movable: a context stays where it was built.
 */
class ExtensionSlots {
 public:
  ExtensionSlots() = default;
  ~ExtensionSlots() {
    if (present_ != 0 &&
        ((present_ & kOwnsStorage) != 0 ||
         (present_ & layout_->ownedMask()) != 0)) [[unlikely]] {
      destroySlow();
    }
  }

  // Destroys owned state in registration order. Each slot reads empty before
  // its state is destroyed, and a slot an earlier destructor cleared is
  // skipped. `afterDelete` runs after a destructor only when another owned
  // slot remains to be destroyed.
  template <typename AfterDelete>
  void clearAllOwned(AfterDelete&& afterDelete) noexcept {
    if ((present_ & ~kOwnsStorage) == 0) {
      return;
    }
    const auto* const layout = layout_;
    const auto ownedMask = layout->ownedMask();
    if ((present_ & ownedMask) == 0) {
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
      entry.deleter(slots_[entry.index]);
      if ((present_ & ownedMask) == 0) {
        break;
      }
      afterDelete();
    }
  }

  bool hasOwnedState() const noexcept {
    const auto live = present_ & ~kOwnsStorage;
    return live != 0 && (live & layout_->ownedMask()) != 0;
  }

  /**
   * Points this context at `layout`'s plan, allocating its slot array. Called
   * once, by whoever creates the context, before any handler sees it.
   */
  void install(const ExtensionLayout& layout) {
    FOLLY_SAFE_CHECK(layout_ == nullptr, "extension slots installed twice");
    if (layout.empty()) {
      return;
    }
    auto* storage = new void*[layout.slotCount()];
    layout_ = &layout.data();
    slots_ = storage;
    present_ = kOwnsStorage;
  }

  /**
   * As above, with `storage` holding `layout.slotCount()` slots that the
   * creator allocated with the context and that outlive it.
   */
  bool install(const ExtensionLayout& layout, void** storage) noexcept {
    FOLLY_SAFE_CHECK(layout_ == nullptr, "extension slots installed twice");
    if (layout.empty()) {
      return false;
    }
    layout_ = &layout.data();
    slots_ = storage;
    return true;
  }

  // The slots this context uses from its creator's allocation: none when it
  // has no layout or owns its array.
  std::size_t borrowedStorageSlots() const noexcept {
    return slots_ == nullptr || ownsStorage() ? 0 : layout_->entryCount();
  }

  template <class State>
  ExtensionSlotHandle<State> resolve(ExtensionId id) const noexcept {
    return layout_ == nullptr ? ExtensionSlotHandle<State>{}
                              : layout_->template resolve<State>(id);
  }

  template <class State>
  State* FOLLY_NULLABLE find(ExtensionSlotHandle<State> handle) const noexcept {
    if ((present_ & detail::slotMask(handle.slotBit)) == 0) {
      return nullptr;
    }
    return static_cast<State*>(slots_[handle.slotBit - 1]);
  }

  template <class State>
  void set(
      ExtensionSlotHandle<State> handle, State* FOLLY_NULLABLE state) noexcept {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->slotCount(),
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) == 0,
        "owning extension state must be adopted, not borrowed");
    if (state == nullptr) {
      retract(bit);
    } else {
      slots_[handle.slotBit - 1] = state;
      publish(bit);
    }
  }

  template <class State>
  void adopt(ExtensionSlotHandle<State> handle, State* state) noexcept {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->slotCount(),
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) != 0,
        "borrowed extension state cannot be adopted");
    FOLLY_SAFE_CHECK(state != nullptr, "owned extension state cannot be null");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    slots_[handle.slotBit - 1] = state;
    publish(bit);
  }

  template <class State>
  void clearOwned(ExtensionSlotHandle<State> handle) noexcept {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->slotCount(),
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) != 0,
        "borrowed extension state is not owned");
    if (!isPresent(bit)) {
      return;
    }
    retract(bit);
    const std::size_t index = handle.slotBit - 1;
    layout_->entries()[index].deleter(slots_[index]);
  }

  template <class State, class... Args>
  State& emplace(ExtensionSlotHandle<State> handle, Args&&... args) {
    FOLLY_SAFE_CHECK(handle.slotBit != 0, "extension is not installed");
    const auto bit = detail::slotMask(handle.slotBit);
    FOLLY_SAFE_DCHECK(
        layout_ != nullptr && handle.slotBit <= layout_->slotCount(),
        "extension handle does not match installed layout");
    FOLLY_SAFE_DCHECK(
        (layout_->ownedMask() & bit) != 0, "extension state is not owned");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    auto* state = new State(std::forward<Args>(args)...);
    slots_[handle.slotBit - 1] = state;
    publish(bit);
    return *state;
  }

  /**
   * The pointer stored under `id`, or null when no extension installed one or
   * none has published yet.
   *
   * Unchecked in the same sense as any slot: `State` must be the type the
   * extension stored under this id.
   */
  template <class State>
  State* FOLLY_NULLABLE find(ExtensionId id) const noexcept {
    if ((present_ & ~kOwnsStorage) == 0) {
      return nullptr;
    }
    const auto* entry = findEntry(id);
    if (entry == nullptr) {
      return nullptr;
    }
    if ((present_ & detail::slotMask(entry->index + 1)) == 0) {
      return nullptr;
    }
    return static_cast<State*>(slots_[entry->index]);
  }

  /**
   * Publishes `state` under `id`. Non-owning: the extension keeps the object
   * alive for as long as the context can reach it, and clears the slot when it
   * does not.
   *
   * Aborts when `id` is not installed, which is a wiring error rather than a
   * runtime condition.
   */
  void set(ExtensionId id, void* FOLLY_NULLABLE state) noexcept {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        entry.deleter == nullptr,
        "owning extension state must be adopted, not borrowed");
    if (state == nullptr) {
      retract(bit);
    } else {
      slots_[entry.index] = state;
      publish(bit);
    }
  }

  /** Transfers ownership of `state` to an owning slot. */
  void adopt(ExtensionId id, void* state) noexcept {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        entry.deleter != nullptr, "borrowed extension state cannot be adopted");
    FOLLY_SAFE_CHECK(state != nullptr, "owned extension state cannot be null");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    slots_[entry.index] = state;
    publish(bit);
  }

  /** Destroys and clears an owning slot. */
  void clearOwned(ExtensionId id) noexcept {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(
        entry.deleter != nullptr, "borrowed extension state is not owned");
    if (!isPresent(bit)) {
      return;
    }
    retract(bit);
    entry.deleter(slots_[entry.index]);
  }

  /** Constructs owned state in place; the context destroys it with itself. */
  template <class State, class... Args>
  State& emplace(ExtensionId id, Args&&... args) {
    const auto& entry = installedEntry(id);
    const auto bit = detail::slotMask(entry.index + 1);
    FOLLY_SAFE_CHECK(entry.deleter != nullptr, "extension state is not owned");
    FOLLY_SAFE_CHECK(!isPresent(bit), "extension state already exists");
    auto* state = new State(std::forward<Args>(args)...);
    slots_[entry.index] = state;
    publish(bit);
    return *state;
  }

  // Whether `id` has a slot on this context at all.
  bool installed(ExtensionId id) const noexcept {
    return findEntry(id) != nullptr;
  }

  ExtensionSlots(const ExtensionSlots&) = delete;
  ExtensionSlots& operator=(const ExtensionSlots&) = delete;
  ExtensionSlots(ExtensionSlots&&) = delete;
  ExtensionSlots& operator=(ExtensionSlots&&) = delete;

 private:
  FOLLY_NOINLINE void destroySlow() noexcept {
    clearAllOwned([]() noexcept {});
    if (ownsStorage()) {
      delete[] slots_;
    }
  }

  const detail::ExtensionSlotEntry* FOLLY_NULLABLE
  findEntry(ExtensionId id) const noexcept {
    if (layout_ == nullptr) {
      return nullptr;
    }
    const auto* entries = layout_->entries();
    const std::size_t count = layout_->entryCount();
    for (std::size_t i = 0; i < count; ++i) {
      if (entries[i].id == id) {
        return &entries[i];
      }
    }
    return nullptr;
  }

  const detail::ExtensionSlotEntry& installedEntry(
      ExtensionId id) const noexcept {
    const auto* entry = findEntry(id);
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
  void** FOLLY_NULLABLE slots_{nullptr};
};

static_assert(
    sizeof(void*) != sizeof(std::uint64_t) ||
    sizeof(ExtensionSlots) == 3 * sizeof(void*));

} // namespace apache::thrift::fast_thrift::thrift

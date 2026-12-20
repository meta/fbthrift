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

#include <folly/CPortability.h>
#include <folly/ExceptionWrapper.h>
#include <folly/Function.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticSegment.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandlerContext.h>

#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

struct NoErasedStaticHandlers {
  static constexpr bool enabled = false;
  static constexpr bool segmented = false;
  static constexpr std::size_t index = 0;
};

template <std::size_t Index>
struct ErasedStaticHandlersAt {
  static constexpr bool enabled = true;
  static constexpr bool segmented = false;
  static constexpr std::size_t index = Index;
};

template <std::size_t Index>
struct ErasedStaticSegmentsAt {
  static constexpr bool enabled = true;
  static constexpr bool segmented = true;
  static constexpr std::size_t index = Index;
};

template <bool Enabled>
class ErasedStaticHandlerStorage;

template <>
class ErasedStaticHandlerStorage<true> {
 public:
  struct ReadStep {
    void* owner;
    ErasedStaticHandler::ReadStepFn fn;
  };
  struct WriteStep {
    void* owner;
    ErasedStaticHandler::WriteStepFn fn;
  };
  struct BoundEventTarget {
    void* owner{nullptr};
    ErasedStaticHandler::BoundEventFn fn{nullptr};
  };
  struct BoundEventSlot {
    EventKey key{nullptr};
    BoundEventTarget single{};
    std::vector<BoundEventTarget> multi;
  };

  explicit ErasedStaticHandlerStorage(
      std::vector<ErasedStaticHandler>&& handlers) noexcept
      : handlers_(std::move(handlers)) {
    std::size_t readCount = 0;
    std::size_t writeCount = 0;
    std::size_t bpCount = 0;
    for (const auto& h : handlers_) {
      if (h.handlesRead()) {
        ++readCount;
        if (h.readStepFn() == nullptr) {
          allReadSteps_ = false;
        } else if (h.backpressureFlag() != nullptr && ++bpCount > 1) {
          allReadSteps_ = false;
        }
      }
      if (h.handlesWrite()) {
        ++writeCount;
        if (h.writeStepFn() == nullptr) {
          allWriteSteps_ = false;
        }
      }
    }

    if (allReadSteps_ && readCount > 0) {
      readSteps_.reserve(readCount);
      for (auto& h : handlers_) {
        if (h.handlesRead()) {
          if (const bool* bp = h.backpressureFlag(); bp != nullptr) {
            bpFlag_ = bp;
            bpStepIndex_ = static_cast<uint8_t>(readSteps_.size());
          }
          readSteps_.push_back(ReadStep{h.owner(), h.readStepFn()});
        }
      }
    }

    if (allWriteSteps_ && writeCount > 0) {
      writeSteps_.reserve(writeCount);
      for (std::size_t i = handlers_.size(); i != 0; --i) {
        auto& h = handlers_[i - 1];
        if (h.handlesWrite()) {
          writeSteps_.push_back(WriteStep{h.owner(), h.writeStepFn()});
        }
      }
    }
  }

  std::size_t size() const noexcept { return handlers_.size(); }
  ErasedStaticHandler* begin() noexcept { return handlers_.data(); }
  ErasedStaticHandler* end() noexcept {
    return handlers_.data() + handlers_.size();
  }
  ErasedStaticHandler& operator[](std::size_t index) noexcept {
    return handlers_[index];
  }
  const ErasedStaticHandler& operator[](std::size_t index) const noexcept {
    return handlers_[index];
  }

  bool allReadSteps() const noexcept { return allReadSteps_; }
  bool allWriteSteps() const noexcept { return allWriteSteps_; }
  const ReadStep* readStepsData() const noexcept { return readSteps_.data(); }
  std::size_t readStepsCount() const noexcept { return readSteps_.size(); }
  const bool* backpressureFlag() const noexcept { return bpFlag_; }
  uint8_t backpressureStepIndex() const noexcept { return bpStepIndex_; }

  void runWriteSteps(TypeErasedBox& msg) noexcept {
    const auto* steps = writeSteps_.data();
    const auto count = writeSteps_.size();
    for (std::size_t i = 0; i < count; ++i) {
      steps[i].fn(steps[i].owner, msg);
    }
  }

  const BoundEventSlot* findBoundEvent(EventKey key) const noexcept {
    if (boundEvents_ == nullptr) {
      return nullptr;
    }
    for (const auto& slot : *boundEvents_) {
      if (slot.key == key) {
        return &slot;
      }
    }
    return nullptr;
  }

  const BoundEventSlot* addBoundEvent(
      EventKey key, std::vector<BoundEventTarget>&& targets) noexcept {
    if (targets.empty()) {
      return nullptr;
    }
    if (boundEvents_ == nullptr) {
      boundEvents_ = std::make_unique<std::deque<BoundEventSlot>>();
    }
    auto& slot = boundEvents_->emplace_back();
    slot.key = key;
    if (targets.size() == 1) {
      slot.single = targets[0];
    } else {
      slot.multi = std::move(targets);
    }
    return &slot;
  }

 private:
  static constexpr bool kAlwaysFalse{false};

  std::vector<ErasedStaticHandler> handlers_;
  std::vector<ReadStep> readSteps_;
  std::vector<WriteStep> writeSteps_;
  std::unique_ptr<std::deque<BoundEventSlot>> boundEvents_;
  const bool* bpFlag_{&kAlwaysFalse};
  uint8_t bpStepIndex_{0xFF};
  bool allReadSteps_{true};
  bool allWriteSteps_{true};
};

template <>
class ErasedStaticHandlerStorage<false> {
 public:
  explicit ErasedStaticHandlerStorage(
      std::vector<ErasedStaticHandler>&&) noexcept {}
  constexpr std::size_t size() const noexcept { return 0; }
  ErasedStaticHandler* begin() noexcept { return nullptr; }
  ErasedStaticHandler* end() noexcept { return nullptr; }
  ErasedStaticHandler& operator[](std::size_t) noexcept { std::terminate(); }
  const ErasedStaticHandler& operator[](std::size_t) const noexcept {
    std::terminate();
  }
};

template <bool Enabled>
class ErasedStaticSegmentStorage;

template <>
class ErasedStaticSegmentStorage<true> {
 public:
  explicit ErasedStaticSegmentStorage(
      std::vector<ErasedStaticSegment>&& segments) noexcept
      : segments_(std::move(segments)) {
    for (const auto& segment : segments_) {
      size_ += segment.handlerCount();
    }
  }
  std::size_t size() const noexcept { return size_; }
  std::vector<ErasedStaticSegment>& segments() noexcept { return segments_; }

 private:
  std::vector<ErasedStaticSegment> segments_;
  std::size_t size_{0};
};

template <>
class ErasedStaticSegmentStorage<false> {
 public:
  explicit ErasedStaticSegmentStorage(
      std::vector<ErasedStaticSegment>&&) noexcept {}
  constexpr std::size_t size() const noexcept { return 0; }
};

/**
 * The erased run of a static pipeline: its erased handlers, or its erased
 * segments of typed handlers, at typed index Config::index.
 *
 * It dispatches to a handler by its index in the run. In segment mode, an
 * index counts the logical handlers of all segments in order. It also runs the
 * lifecycle loops and the event fan-out over the run, passes messages between
 * the run and the pipeline's typed handlers, and binds each handler's context
 * to the pipeline through one context table per pipeline type.
 *
 * A run refers to the pipeline's two storages and owns no data, so it is valid
 * only while they live.
 */
template <typename Config>
class ErasedRun {
 public:
  static constexpr bool kHasStaticHandlers = Config::enabled;
  static constexpr bool kHasStaticSegments =
      kHasStaticHandlers && Config::segmented;
  static constexpr bool kHasErasedHandlers =
      kHasStaticHandlers && !kHasStaticSegments;
  static constexpr std::size_t kStaticHandlerIndex = Config::index;

  ErasedRun(
      ErasedStaticHandlerStorage<kHasErasedHandlers>& staticHandlers,
      ErasedStaticSegmentStorage<kHasStaticSegments>& staticSegments) noexcept
      : staticHandlers_(staticHandlers), staticSegments_(staticSegments) {}

  HandlerId staticHandlerId(std::size_t index) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      return position.segment->handlerId(position.localIndex);
    } else {
      return staticHandlers_[index].handlerId();
    }
  }

  Result staticOnRead(std::size_t index, TypeErasedBox&& msg) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      if (position.localIndex == 0) {
        return position.segment->onReadFirst(std::move(msg));
      }
      return position.segment->onReadAt(position.localIndex, std::move(msg));
    } else {
      return staticHandlers_[index].onRead(std::move(msg));
    }
  }
  Result staticOnWrite(std::size_t index, TypeErasedBox&& msg) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      if (position.localIndex + 1 == position.segment->handlerCount()) {
        return position.segment->onWriteLast(std::move(msg));
      }
      return position.segment->onWriteAt(position.localIndex, std::move(msg));
    } else {
      return staticHandlers_[index].onWrite(std::move(msg));
    }
  }
  void staticOnException(
      std::size_t index, folly::exception_wrapper&& e) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      if (position.localIndex == 0) {
        position.segment->onExceptionFirst(std::move(e));
      } else {
        position.segment->onExceptionAt(position.localIndex, std::move(e));
      }
    } else {
      staticHandlers_[index].onException(std::move(e));
    }
  }

#define THRIFT_STATIC_SEGMENT_VOID_DISPATCH(                \
    Name, SegmentMethod, HandlerMethod)                     \
  void Name(std::size_t index) noexcept {                   \
    if constexpr (kHasStaticSegments) {                     \
      auto position = staticSegmentPosition(index);         \
      position.segment->SegmentMethod(position.localIndex); \
    } else {                                                \
      staticHandlers_[index].HandlerMethod();               \
    }                                                       \
  }

  THRIFT_STATIC_SEGMENT_VOID_DISPATCH(
      staticOnWriteReady, onWriteReady, onWriteReady)
  THRIFT_STATIC_SEGMENT_VOID_DISPATCH(
      staticOnReadReady, onReadReady, onReadReady)
  THRIFT_STATIC_SEGMENT_VOID_DISPATCH(
      staticOnPipelineActive, onPipelineActive, onPipelineActive)
  THRIFT_STATIC_SEGMENT_VOID_DISPATCH(
      staticOnPipelineInactive, onPipelineInactive, onPipelineInactive)
  THRIFT_STATIC_SEGMENT_VOID_DISPATCH(
      staticHandlerAdded, handlerAdded, handlerAdded)
  THRIFT_STATIC_SEGMENT_VOID_DISPATCH(
      staticHandlerRemoved, handlerRemoved, handlerRemoved)
#undef THRIFT_STATIC_SEGMENT_VOID_DISPATCH

  void staticFireEvent(
      std::size_t index, EventKey key, const void* payload) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      position.segment->fireEvent(position.localIndex, key, payload);
    } else {
      staticHandlers_[index].fireEvent(key, payload);
    }
  }
  bool staticHandlesWriteReady(std::size_t index) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      return position.segment->handlesWriteReady(position.localIndex);
    } else {
      return staticHandlers_[index].handlesWriteReady();
    }
  }
  bool staticHandlesReadReady(std::size_t index) noexcept {
    if constexpr (kHasStaticSegments) {
      auto position = staticSegmentPosition(index);
      return position.segment->handlesReadReady(position.localIndex);
    } else {
      return staticHandlers_[index].handlesReadReady();
    }
  }

  template <std::size_t TypedIndex>
  std::size_t logicalHandlerIndex() const noexcept {
    if constexpr (kHasStaticHandlers && TypedIndex >= kStaticHandlerIndex) {
      return TypedIndex + staticHandlerCount();
    }
    return TypedIndex;
  }

  bool isStaticHandlerIndex(std::size_t index) const noexcept {
    return kHasStaticHandlers && index >= kStaticHandlerIndex &&
        index < kStaticHandlerIndex + staticHandlerCount();
  }

  std::size_t staticHandlerCount() const noexcept {
    if constexpr (kHasStaticSegments) {
      return staticSegments_.size();
    } else {
      return staticHandlers_.size();
    }
  }

  std::optional<std::size_t> findStaticHandler(HandlerId id) noexcept {
    for (std::size_t i = 0; i < staticHandlerCount(); ++i) {
      if (staticHandlerId(i) == id) {
        return i;
      }
    }
    return std::nullopt;
  }

  /**
   * Pass a message on inside the run, or out of it into the pipeline's typed
   * handlers.
   *
   * - fireReadFromStaticHandler and fireExceptionFromStaticHandler deliver to
   *   the run handler at `index`; index staticHandlerCount() leaves the run.
   * - fireWriteFromStaticHandler delivers to the run handler `count - 1`; a
   *   count of 0 leaves the run toward the head.
   * - The segment forms take the segment that the message leaves. A read or an
   *   exception goes to the next segment, and a write to the previous one.
   *   Past either end of the run, or in a run without segments, the message
   *   enters the typed handlers.
   */
  template <typename Pipeline>
  Result fireReadStaticSteps(Pipeline& pipeline, TypeErasedBox&& msg) noexcept {
    const auto* steps = staticHandlers_.readStepsData();
    const auto count = staticHandlers_.readStepsCount();
    const auto bpIdx = staticHandlers_.backpressureStepIndex();
    bool applyBp = true;
    for (std::size_t i = 0; i < count; ++i) {
      const auto action = steps[i].fn(steps[i].owner, msg);
      if (action != ReadStepAction::Continue) [[unlikely]] {
        if (action == ReadStepAction::ContinueNoBackpressure) {
          applyBp = false;
          continue;
        }
        const auto stopRes = readStepStopResult(action);
        if (applyBp && i > bpIdx && *staticHandlers_.backpressureFlag() &&
            stopRes != Result::Error) [[unlikely]] {
          return Result::Backpressure;
        }
        return stopRes;
      }
    }
    const auto result =
        pipeline.template fireReadTypedAt<kStaticHandlerIndex>(std::move(msg));
    if (*staticHandlers_.backpressureFlag() && applyBp &&
        result != Result::Error) [[unlikely]] {
      return Result::Backpressure;
    }
    return result;
  }

  template <typename Pipeline>
  FOLLY_NOINLINE Result fireReadFromStaticHandlerSlow(
      Pipeline& pipeline, std::size_t index, TypeErasedBox&& msg) noexcept {
    return fireReadFromStaticHandler(pipeline, index, std::move(msg));
  }

  template <typename Pipeline>
  FOLLY_NOINLINE Result fireWriteFromStaticHandlerSlow(
      Pipeline& pipeline, std::size_t count, TypeErasedBox&& msg) noexcept {
    return fireWriteFromStaticHandler(pipeline, count, std::move(msg));
  }

  template <typename Pipeline>
  Result fireReadFromStaticHandler(
      Pipeline& pipeline, std::size_t index, TypeErasedBox&& msg) noexcept {
    if constexpr (!kHasStaticSegments) {
      const auto count = staticHandlers_.size();
      while (index < count) {
        auto& handler = staticHandlers_[index++];
        if (!handler.handlesRead()) {
          continue;
        }
        if (handler.hasReadStep() && handler.backpressureFlag() == nullptr)
            [[likely]] {
          const auto action = handler.onReadStep(msg);
          if (action != ReadStepAction::Continue &&
              action != ReadStepAction::ContinueNoBackpressure) [[unlikely]] {
            return readStepStopResult(action);
          }
          continue;
        }
        return handler.onRead(std::move(msg));
      }
      return pipeline.template fireReadTypedAt<kStaticHandlerIndex>(
          std::move(msg));
    } else {
      if (index == staticHandlerCount()) {
        return pipeline.template fireReadTypedAt<kStaticHandlerIndex>(
            std::move(msg));
      }
      return staticOnRead(index, std::move(msg));
    }
  }

  template <typename Pipeline>
  Result fireWriteFromStaticHandler(
      Pipeline& pipeline, std::size_t count, TypeErasedBox&& msg) noexcept {
    if constexpr (!kHasStaticSegments) {
      while (count > 0) {
        auto& handler = staticHandlers_[--count];
        if (!handler.handlesWrite()) {
          continue;
        }
        if (handler.hasWriteStep()) [[likely]] {
          handler.onWriteStep(msg);
          continue;
        }
        return handler.onWrite(std::move(msg));
      }
      return pipeline.template fireWriteTypedAt<kStaticHandlerIndex>(
          std::move(msg));
    } else {
      if (count == 0) {
        return pipeline.template fireWriteTypedAt<kStaticHandlerIndex>(
            std::move(msg));
      }
      return staticOnWrite(count - 1, std::move(msg));
    }
  }

  template <typename Pipeline>
  void fireExceptionFromStaticHandler(
      Pipeline& pipeline,
      std::size_t index,
      folly::exception_wrapper&& e) noexcept {
    if constexpr (!kHasStaticSegments) {
      const auto count = staticHandlers_.size();
      while (index < count && !staticHandlers_[index].handlesException()) {
        ++index;
      }
      if (index == count) {
        pipeline.template fireExceptionTypedAt<kStaticHandlerIndex>(
            std::move(e));
        return;
      }
      staticHandlers_[index].onException(std::move(e));
    } else {
      if (index == staticHandlerCount()) {
        pipeline.template fireExceptionTypedAt<kStaticHandlerIndex>(
            std::move(e));
        return;
      }
      staticOnException(index, std::move(e));
    }
  }

  template <typename Pipeline>
  Result fireReadAfterSegment(
      Pipeline& pipeline,
      std::size_t segmentIndex,
      TypeErasedBox&& msg) noexcept {
    if constexpr (!kHasStaticSegments) {
      return pipeline.template fireReadTypedAt<kStaticHandlerIndex>(
          std::move(msg));
    } else {
      auto& segments = staticSegments_.segments();
      if (++segmentIndex == segments.size()) {
        return pipeline.template fireReadTypedAt<kStaticHandlerIndex>(
            std::move(msg));
      }
      return segments[segmentIndex].onReadFirst(std::move(msg));
    }
  }

  template <typename Pipeline>
  Result fireWriteBeforeSegment(
      Pipeline& pipeline,
      std::size_t segmentIndex,
      TypeErasedBox&& msg) noexcept {
    if constexpr (!kHasStaticSegments) {
      return pipeline.template fireWriteTypedAt<kStaticHandlerIndex>(
          std::move(msg));
    } else {
      if (segmentIndex == 0) {
        return pipeline.template fireWriteTypedAt<kStaticHandlerIndex>(
            std::move(msg));
      }
      return staticSegments_.segments()[segmentIndex - 1].onWriteLast(
          std::move(msg));
    }
  }

  template <typename Pipeline>
  void fireExceptionAfterSegment(
      Pipeline& pipeline,
      std::size_t segmentIndex,
      folly::exception_wrapper&& e) noexcept {
    if constexpr (!kHasStaticSegments) {
      pipeline.template fireExceptionTypedAt<kStaticHandlerIndex>(std::move(e));
    } else {
      auto& segments = staticSegments_.segments();
      if (++segmentIndex == segments.size()) {
        pipeline.template fireExceptionTypedAt<kStaticHandlerIndex>(
            std::move(e));
        return;
      }
      segments[segmentIndex].onExceptionFirst(std::move(e));
    }
  }

  // Calls onPipelineActive() of each handler of the run from head to tail. It
  // stops before the next handler once stopped() returns true.
  void activateStaticHandlers(const auto& stopped) noexcept {
    for (std::size_t i = 0; i < staticHandlerCount() && !stopped(); ++i) {
      staticOnPipelineActive(i);
    }
  }

  void deactivateStaticHandlersFrom(std::size_t count) noexcept {
    while (count != 0) {
      staticOnPipelineInactive(--count);
    }
  }

  // Calls handlerAdded() of each handler of the run from head to tail. It stops
  // before the next handler once stopped() returns true.
  void callStaticHandlersAdded(const auto& stopped) noexcept {
    for (std::size_t i = 0; i < staticHandlerCount() && !stopped(); ++i) {
      staticHandlerAdded(i);
    }
  }

  void callStaticHandlersRemoved() noexcept {
    for (std::size_t i = staticHandlerCount(); i != 0; --i) {
      staticHandlerRemoved(i - 1);
    }
  }

  template <EventOrder Order>
  void dispatchStaticHandlerEvents(EventKey key, const void* payload) noexcept {
    if constexpr (Order == EventOrder::HeadToTail) {
      for (std::size_t i = 0; i < staticHandlerCount(); ++i) {
        staticFireEvent(i, key, payload);
      }
    } else {
      for (std::size_t i = staticHandlerCount(); i != 0; --i) {
        staticFireEvent(i - 1, key, payload);
      }
    }
  }

  template <typename Pipeline>
  void bindStaticHandlerContexts(Pipeline* pipeline) noexcept {
    if constexpr (!kHasStaticHandlers) {
      return;
    }
    const auto& ops = staticHandlerContextOps<Pipeline>();
    if constexpr (kHasStaticSegments) {
      std::size_t base = 0;
      std::size_t segmentIndex = 0;
      for (auto& segment : staticSegments_.segments()) {
        segment.bindContext(pipeline, ops, base, segmentIndex++);
        base += segment.handlerCount();
      }
    } else {
      for (std::size_t i = 0; i < staticHandlers_.size(); ++i) {
        staticHandlers_[i].bindContext(pipeline, ops, i);
      }
    }
  }

  template <typename Pipeline>
  static const StaticHandlerContextOps& staticHandlerContextOps() noexcept {
    static const StaticHandlerContextOps ops{
        .handlerId =
            +[](const void* p, std::size_t index) noexcept {
              return const_cast<Pipeline*>(static_cast<const Pipeline*>(p))
                  ->erasedRun()
                  .staticHandlerId(index);
            },
        .handlerIndex =
            +[](const void*, std::size_t index) noexcept {
              return kStaticHandlerIndex + index;
            },
        .fireRead =
            +[](void* p, std::size_t index, TypeErasedBox&& msg) noexcept {
              auto* self = static_cast<Pipeline*>(p);
              return self->erasedRun().fireReadFromStaticHandler(
                  *self, index + 1, std::move(msg));
            },
        .fireWrite =
            +[](void* p, std::size_t index, TypeErasedBox&& msg) noexcept {
              if (index == 0) {
                return static_cast<Pipeline*>(p)
                    ->template fireWriteTypedAt<kStaticHandlerIndex>(
                        std::move(msg));
              }
              auto* self = static_cast<Pipeline*>(p);
              return self->erasedRun().fireWriteFromStaticHandler(
                  *self, index, std::move(msg));
            },
        .fireException =
            +[](void* p,
                std::size_t index,
                folly::exception_wrapper&& e) noexcept {
              auto* self = static_cast<Pipeline*>(p);
              self->erasedRun().fireExceptionFromStaticHandler(
                  *self, index + 1, std::move(e));
            },
        .fireReadAfterSegment =
            +[](void* p,
                std::size_t segmentIndex,
                TypeErasedBox&& msg) noexcept {
              auto* self = static_cast<Pipeline*>(p);
              return self->erasedRun().fireReadAfterSegment(
                  *self, segmentIndex, std::move(msg));
            },
        .fireWriteBeforeSegment =
            +[](void* p,
                std::size_t segmentIndex,
                TypeErasedBox&& msg) noexcept {
              auto* self = static_cast<Pipeline*>(p);
              return self->erasedRun().fireWriteBeforeSegment(
                  *self, segmentIndex, std::move(msg));
            },
        .fireExceptionAfterSegment =
            +[](void* p,
                std::size_t segmentIndex,
                folly::exception_wrapper&& e) noexcept {
              auto* self = static_cast<Pipeline*>(p);
              self->erasedRun().fireExceptionAfterSegment(
                  *self, segmentIndex, std::move(e));
            },
        .deactivate =
            +[](void* p, std::size_t index) noexcept {
              auto* self = static_cast<Pipeline*>(p);
              self->erasedRun().deactivateStaticHandlersFrom(index + 1);
              self->template deactivateTypedHandlers<kStaticHandlerIndex>();
            },
        .fireEvent =
            +[](void* p, EventKey key, const void* payload) noexcept {
              if constexpr (requires(Pipeline* pl) {
                              pl->fireEventByKey(key, payload);
                            }) {
                static_cast<Pipeline*>(p)->fireEventByKey(key, payload);
              } else {
                static_cast<Pipeline*>(p)->fireBoundEvent(
                    BoundEventRoute{key}, payload);
              }
            },
        .allocate =
            +[](void* p, std::size_t size) noexcept {
              return static_cast<Pipeline*>(p)->allocate(size);
            },
        .copyBuffer =
            +[](void* p, const void* data, std::size_t size) noexcept {
              return static_cast<Pipeline*>(p)->copyBuffer(data, size);
            },
        .post =
            +[](void* p, folly::Function<void()>&& task) {
              static_cast<Pipeline*>(p)->executionDomain().post(
                  std::move(task));
            },
        .inRunningDomainThread =
            +[](const void* p) noexcept {
              return static_cast<const Pipeline*>(p)
                  ->executionDomain()
                  .inRunningDomainThread();
            },
        .pipeline =
            +[](void* p) noexcept {
              return PipelineRef(*static_cast<Pipeline*>(p));
            },
        .close = +[](void* p) noexcept { static_cast<Pipeline*>(p)->close(); },
        .awaitWriteReady =
            +[](void* p, std::size_t index) noexcept {
              static_cast<Pipeline*>(p)->awaitStaticWriteReady(index);
            },
        .cancelAwaitWriteReady =
            +[](void* p, std::size_t index) noexcept {
              static_cast<Pipeline*>(p)->cancelStaticWriteReady(index);
            },
        .isAwaitingWriteReady =
            +[](const void* p, std::size_t index) noexcept {
              return static_cast<const Pipeline*>(p)
                  ->isAwaitingStaticWriteReady(index);
            },
        .awaitReadReady =
            +[](void* p, std::size_t index) noexcept {
              static_cast<Pipeline*>(p)->awaitStaticReadReady(index);
            },
        .cancelAwaitReadReady =
            +[](void* p, std::size_t index) noexcept {
              static_cast<Pipeline*>(p)->cancelStaticReadReady(index);
            },
        .isAwaitingReadReady =
            +[](const void* p, std::size_t index) noexcept {
              return static_cast<const Pipeline*>(p)->isAwaitingStaticReadReady(
                  index);
            },
    };
    return ops;
  }

 private:
  struct SegmentPosition {
    ErasedStaticSegment* segment;
    std::size_t localIndex;
  };

  SegmentPosition staticSegmentPosition(std::size_t index) noexcept {
    for (auto& segment : staticSegments_.segments()) {
      if (index < segment.handlerCount()) {
        return {&segment, index};
      }
      index -= segment.handlerCount();
    }
    std::terminate();
  }

  ErasedStaticHandlerStorage<kHasErasedHandlers>& staticHandlers_;
  ErasedStaticSegmentStorage<kHasStaticSegments>& staticSegments_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

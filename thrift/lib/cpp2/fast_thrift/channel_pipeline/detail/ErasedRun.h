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

#include <folly/ExceptionWrapper.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedStaticSegment.h>

#include <cstddef>
#include <exception>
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
  explicit ErasedStaticHandlerStorage(
      std::vector<ErasedStaticHandler>&& handlers) noexcept
      : handlers_(std::move(handlers)) {}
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

 private:
  std::vector<ErasedStaticHandler> handlers_;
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
 * Reaches the erased handlers or typed segments of a static pipeline by their
 * index in the run. In segment mode, an index counts the logical handlers of
 * all segments in order.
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

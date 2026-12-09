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

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

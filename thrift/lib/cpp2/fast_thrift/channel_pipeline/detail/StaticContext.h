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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>

#include <cstddef>
#include <tuple>
#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <typename Tuple, typename T>
struct StaticTupleTypeCount;

template <typename T, typename... Ts>
struct StaticTupleTypeCount<std::tuple<Ts...>, T>
    : std::integral_constant<
          std::size_t,
          (std::size_t{0} + ... + std::same_as<T, Ts>)> {};

enum class StaticContextRole { Handler, Head, Tail };

// The role and position determine where reads and writes resume.
template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    HandlerId Id,
    typename StateTuple = std::tuple<>,
    StaticContextRole Role = StaticContextRole::Handler>
class StaticContext {
 public:
  using ExecutionDomainType = Domain;

  explicit StaticContext(Pipeline* pipeline) noexcept : pipeline_(pipeline) {}

  static constexpr HandlerId handlerId() noexcept { return Id; }
  std::size_t handlerIndex() const noexcept {
    return pipeline_->template contextHandlerIndex<Index>();
  }

  void activate() noexcept {}

  FOLLY_ALWAYS_INLINE Result fireRead(TypeErasedBox&& msg) noexcept {
    if constexpr (Role == StaticContextRole::Tail) {
      return Result::Error;
    } else if constexpr (Role == StaticContextRole::Head) {
      return pipeline_->template fireReadFrom<0>(std::move(msg));
    } else {
      return pipeline_->template fireReadFrom<Index + 1>(std::move(msg));
    }
  }

  FOLLY_ALWAYS_INLINE Result fireWrite(TypeErasedBox&& msg) noexcept {
    if constexpr (Role == StaticContextRole::Head) {
      return Result::Error;
    } else {
      return pipeline_->template fireWriteFrom<Index>(std::move(msg));
    }
  }

  FOLLY_ALWAYS_INLINE void fireException(
      folly::exception_wrapper&& e) noexcept {
    if constexpr (Role == StaticContextRole::Head) {
      pipeline_->template fireExceptionFrom<0>(std::move(e));
    } else if constexpr (Role == StaticContextRole::Handler) {
      pipeline_->template fireExceptionFrom<Index + 1>(std::move(e));
    }
  }

  template <PipelineEvent E>
    requires std::is_void_v<typename E::Payload>
  void fireEvent() noexcept {
    pipeline_->template fireEvent<E>();
  }

  template <PipelineEvent E>
    requires(!std::is_void_v<typename E::Payload>)
  void fireEvent(const typename E::Payload& payload) noexcept {
    pipeline_->template fireEvent<E>(payload);
  }

  template <PipelineEvent E, std::size_t RouteIndex, typename... Args>
  void firePublishedEvent(Args&&... args) noexcept {
    pipeline_->template firePublishedEvent<Index, E, RouteIndex>(
        std::forward<Args>(args)...);
  }

  void deactivate() noexcept {
    pipeline_->template deactivateFromContext<Index>();
  }

  Pipeline* pipeline() const noexcept { return pipeline_; }

  decltype(auto) taskState() noexcept
    requires requires(Pipeline& p) { p.taskState(); }
  {
    return pipeline_->taskState();
  }
  decltype(auto) taskState() const noexcept
    requires requires(const Pipeline& p) { p.taskState(); }
  {
    return std::as_const(*pipeline_).taskState();
  }

  decltype(auto) executionDomain() noexcept
    requires requires(Pipeline& p) { p.executionDomain(); }
  {
    return pipeline_->executionDomain();
  }
  decltype(auto) executionDomain() const noexcept
    requires requires(const Pipeline& p) { p.executionDomain(); }
  {
    return std::as_const(*pipeline_).executionDomain();
  }

  template <typename F>
  void post(F&& task) const
    requires requires(Pipeline& p) {
      p.executionDomain().post(std::forward<F>(task));
    }
  {
    pipeline_->executionDomain().post(std::forward<F>(task));
  }

  bool inRunningDomainThread() const noexcept
    requires requires(const Pipeline& p) {
      p.executionDomain().inRunningDomainThread();
    }
  {
    return std::as_const(*pipeline_).executionDomain().inRunningDomainThread();
  }

  BytesPtr allocate(std::size_t size) noexcept
    requires requires(Pipeline& p) { p.allocate(size); }
  {
    return pipeline_->allocate(size);
  }

  BytesPtr copyBuffer(const void* data, std::size_t size) noexcept
    requires requires(Pipeline& p) { p.copyBuffer(data, size); }
  {
    return pipeline_->copyBuffer(data, size);
  }

  void close() noexcept { pipeline_->close(); }

  void awaitWriteReady() noexcept {
    pipeline_->template awaitWriteReady<Index, Role>();
  }
  void cancelAwaitWriteReady() noexcept {
    pipeline_->template cancelAwaitWriteReady<Index, Role>();
  }
  bool isAwaitingWriteReady() const noexcept {
    return pipeline_->template isAwaitingWriteReady<Index, Role>();
  }

  void awaitReadReady() noexcept {
    pipeline_->template awaitReadReady<Index, Role>();
  }
  void cancelAwaitReadReady() noexcept {
    pipeline_->template cancelAwaitReadReady<Index, Role>();
  }
  bool isAwaitingReadReady() const noexcept {
    return pipeline_->template isAwaitingReadReady<Index, Role>();
  }

  template <typename T>
    requires(StaticTupleTypeCount<StateTuple, T>::value == 1)
  T& state() noexcept {
    return pipeline_->template state<T>();
  }

  template <typename T>
    requires(StaticTupleTypeCount<StateTuple, T>::value == 1)
  const T& state() const noexcept {
    return std::as_const(*pipeline_).template state<T>();
  }

 private:
  Pipeline* pipeline_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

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

#include <concepts>
#include <cstddef>
#include <thread>
#include <type_traits>
#include <utility>

#include <glog/logging.h>
#include <folly/Function.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>

namespace apache::thrift::fast_thrift::channel_pipeline {

namespace detail {
enum class StaticContextRole;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    HandlerId Id,
    typename StateTuple,
    StaticContextRole Role>
class StaticContext;
} // namespace detail

/**
 * A one-shot continuation for writes in a static pipeline. Acquire it in the
 * running domain. Use it there, or consume it with fireWrite() or discard()
 * from a worker if the domain supports posting back to the owner.
 *
 * The guard keeps the context alive until the continuation finishes. Acquire
 * the handle while the pipeline is active. An existing handle can write after
 * deactivation, until the pipeline starts closing or its owner releases it.
 * When posting, Success means the operation was accepted for dispatch.
 */
class StaticContextHandle {
  struct Ops {
    bool (*inDomain)(const void*) noexcept;
    void (*post)(void*, folly::Function<void()>);
    Result (*write)(void*, TypeErasedBox&&) noexcept;
  };

 public:
  template <
      typename Pipeline,
      typename Domain,
      std::size_t Index,
      HandlerId Id,
      typename StateTuple,
      detail::StaticContextRole Role>
  explicit StaticContextHandle(
      detail::StaticContext<Pipeline, Domain, Index, Id, StateTuple, Role>&
          context) noexcept
      : context_(&context),
        ops_(&opsFor<std::remove_reference_t<decltype(context)>>()),
        inlineThread_(inlineThread<Domain>()),
        guard_(acquireGuard(context)) {
    if (!guard_) {
      context_ = nullptr;
    }
  }

  StaticContextHandle() = default;
  StaticContextHandle(const StaticContextHandle&) = delete;
  StaticContextHandle& operator=(const StaticContextHandle&) = delete;
  StaticContextHandle& operator=(StaticContextHandle&&) = delete;

  StaticContextHandle(StaticContextHandle&& other) noexcept
      : context_(std::exchange(other.context_, nullptr)),
        ops_(other.ops_),
        inlineThread_(other.inlineThread_),
        guard_(std::move(other.guard_)) {}

  ~StaticContextHandle() {
    CHECK(!context_ || inDomain())
        << "Consume or discard a live StaticContextHandle before leaving its domain";
  }

  Result fireWrite(TypeErasedBox&& message) && noexcept {
    return std::move(*this).dispatch(
        [message =
             std::move(message)](StaticContextHandle& handle) mutable noexcept {
          return handle.ops_->write(handle.context_, std::move(message));
        });
  }

  void discard() && noexcept {
    (void)std::move(*this).dispatch(
        [](StaticContextHandle&) noexcept { return Result::Success; });
  }

 private:
  template <typename Context>
  static PipelineGuard acquireGuard(Context& context) noexcept {
    DCHECK(context.inRunningDomainThread());
    auto* pipeline = context.pipeline();
    return pipeline->canAcquireContextHandle() ? PipelineRef(*pipeline).guard()
                                               : PipelineGuard{};
  }

  template <typename Domain>
  static std::thread::id inlineThread() noexcept {
    if constexpr (std::same_as<Domain, InlineExecution>) {
      // InlineExecution reports any active inline queue on the calling
      // thread. Pin this handle to the thread that acquired the guard.
      return std::this_thread::get_id();
    } else {
      return {};
    }
  }

  template <typename Context>
  static const Ops& opsFor() noexcept {
    static constexpr Ops ops{
        .inDomain =
            [](const void* ptr) noexcept {
              return static_cast<const Context*>(ptr)->inRunningDomainThread();
            },
        .post =
            [](void* ptr, folly::Function<void()> task) {
              static_cast<Context*>(ptr)->post(std::move(task));
            },
        .write =
            [](void* ptr, TypeErasedBox&& message) noexcept {
              auto& ctx = *static_cast<Context*>(ptr);
              if (!ctx.pipeline()->canResumeContext()) {
                return Result::Error;
              }
              return ctx.fireWrite(std::move(message));
            },
    };
    return ops;
  }

  bool inDomain() const noexcept {
    return (inlineThread_ == std::thread::id{} ||
            inlineThread_ == std::this_thread::get_id()) &&
        ops_->inDomain(context_);
  }

  template <typename Operation>
  Result dispatch(Operation op) && noexcept {
    if (!context_) {
      return Result::Error;
    }
    if (inDomain()) {
      auto handle = std::move(*this);
      return op(handle);
    }
    CHECK(
        inlineThread_ == std::thread::id{} ||
        inlineThread_ == std::this_thread::get_id())
        << "InlineExecution cannot post to a different thread";
    auto* context = context_;
    auto* ops = ops_;
    ops->post(
        context,
        [handle = std::move(*this), op = std::move(op)]() mutable noexcept {
          auto pending = std::move(handle);
          (void)op(pending);
        });
    return Result::Success;
  }

  void* context_{nullptr};
  const Ops* ops_{nullptr};
  std::thread::id inlineThread_{};
  PipelineGuard guard_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline

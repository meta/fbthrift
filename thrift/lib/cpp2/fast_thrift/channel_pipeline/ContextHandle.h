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

#include <folly/io/async/DelayedDestruction.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineImpl.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ContextImpl.h>

#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline {

namespace coro {
class ContextHandle;
class ReadAwaitable;
class WriteAwaitable;
class ExceptionAwaitable;
} // namespace coro

/**
 * A one-shot handle that resumes a handler context in its execution domain.
 *
 * The handle may move through asynchronous work on any thread. Calling a fire
 * method consumes the handle and enqueues the context operation in the
 * pipeline's execution domain. The pipeline guard is released after that
 * operation completes in the domain.
 *
 * Construct the handle with serialized access to the pipeline. A live
 * handle may be destroyed in the running domain. On a worker, consume it
 * with a fire method or discard(). A moved-from handle may be destroyed
 * anywhere.
 */
class ContextHandle final {
 public:
  explicit ContextHandle(detail::ContextImpl& context) noexcept
      : context_(&context), pipelineGuard_(context.pipeline()) {}

  ContextHandle(const ContextHandle&) = delete;
  ContextHandle& operator=(const ContextHandle&) = delete;
  ContextHandle& operator=(ContextHandle&&) = delete;

  ContextHandle(ContextHandle&& other) noexcept
      : context_(std::exchange(other.context_, nullptr)),
        pipelineGuard_(std::move(other.pipelineGuard_)) {}

  ~ContextHandle() {
    CHECK(
        context_ == nullptr ||
        context_->pipeline()->domain().inRunningDomainThread())
        << "Destroy a live ContextHandle in its execution domain or call "
           "discard()";
  }

  void fireRead(TypeErasedBox&& message) && noexcept {
    std::move(*this).runOnDomain(
        [message = std::move(message)](
            detail::ContextImpl& context, bool closed) mutable {
          if (!closed) {
            (void)context.fireRead(std::move(message));
          }
        });
  }

  void fireWrite(TypeErasedBox&& message) && noexcept {
    std::move(*this).runOnDomain(
        [message = std::move(message)](
            detail::ContextImpl& context, bool closed) mutable {
          if (!closed) {
            (void)context.fireWrite(std::move(message));
          }
        });
  }

  void fireException(folly::exception_wrapper&& exception) && noexcept {
    std::move(*this).runOnDomain(
        [exception = std::move(exception)](
            detail::ContextImpl& context, bool closed) mutable {
          if (!closed) {
            context.fireException(std::move(exception));
          }
        });
  }

  void discard() && noexcept {
    std::move(*this).runOnDomain([](detail::ContextImpl&, bool) noexcept {});
  }

 private:
  template <typename Func>
  bool runInlineIfInDomain(Func&& func) && noexcept {
    if (!context_->pipeline()->domain().inRunningDomainThread()) {
      return false;
    }

    auto handle = std::move(*this);
    func(*handle.context_, handle.context_->pipeline()->isClosed());
    return true;
  }

  template <typename Func>
  void runOnDomain(Func&& func) && noexcept {
    context_->pipeline()->domain().post(
        [pending = std::move(*this),
         func = std::forward<Func>(func)]() mutable noexcept {
          auto handle = std::move(pending);
          func(*handle.context_, handle.context_->pipeline()->isClosed());
        });
  }

  detail::ContextImpl* context_;
  folly::DelayedDestruction::DestructorGuard pipelineGuard_;

  friend class coro::ContextHandle;
  friend class coro::ReadAwaitable;
  friend class coro::WriteAwaitable;
  friend class coro::ExceptionAwaitable;
};

static_assert(!std::is_copy_constructible_v<ContextHandle>);
static_assert(!std::is_copy_assignable_v<ContextHandle>);
static_assert(std::is_nothrow_move_constructible_v<ContextHandle>);
static_assert(!std::is_move_assignable_v<ContextHandle>);

} // namespace apache::thrift::fast_thrift::channel_pipeline

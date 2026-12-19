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

#include <folly/CancellationToken.h>
#include <folly/CppAttributes.h>
#include <folly/Executor.h>
#include <folly/Try.h>
#include <folly/coro/Coroutine.h>
#include <folly/coro/Traits.h>
#include <folly/coro/WithAsyncStack.h>
#include <folly/io/async/Request.h>
#include <folly/lang/CustomizationPoint.h>
#include <folly/tracing/AsyncStack.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ContextHandle.h>

#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::coro {

namespace detail {

template <typename Promise>
struct AsyncFrameCapture {
  folly::AsyncStackFrame* frame{nullptr};
  folly::AsyncStackRoot* root{nullptr};

  static AsyncFrameCapture capture(folly::coro::coroutine_handle<Promise> h) {
    AsyncFrameCapture cap;
    if constexpr (!std::is_void_v<Promise>) {
      if constexpr (requires { h.promise().getAsyncFrame(); }) {
        cap.frame = &h.promise().getAsyncFrame();
        cap.root = cap.frame->getStackRoot();
        folly::deactivateAsyncStackFrame(*cap.frame);
      }
    }
    return cap;
  }

  void resumeWithContext(
      folly::coro::coroutine_handle<Promise> h,
      std::shared_ptr<folly::RequestContext> savedCtx) const noexcept {
    folly::RequestContextScopeGuard guard(std::move(savedCtx));
    if (frame) {
      folly::resumeCoroutineWithNewAsyncStackRoot(h, *frame);
    } else {
      h.resume();
    }
  }

  void restoreOnThrow() const noexcept {
    if (frame && root) {
      folly::activateAsyncStackFrame(*root, *frame);
    }
  }
};

// Stands in for the result of an exception fire, which returns nothing.
struct NoFireResult {
  constexpr explicit NoFireResult(Result) noexcept {}
};

} // namespace detail

enum class FireOp { Read, Write, Exception };

/**
 * Fires one message or exception on a ContextHandle's context in its execution
 * domain, then resumes the awaiting coroutine.
 *
 * On the domain thread the fire runs inline and the coroutine does not
 * suspend. Elsewhere the fire is posted to the domain, and the coroutine
 * resumes on its own executor if it has one, else on the domain thread.
 *
 * Once the pipeline is closing or closed, a read or a write resumes with
 * Result::Error, and an exception is dropped.
 */
template <FireOp Op>
class DomainAwaitable final {
  static constexpr bool kIsException = Op == FireOp::Exception;
  using Payload =
      std::conditional_t<kIsException, folly::exception_wrapper, TypeErasedBox>;
  using FireResult = std::conditional_t<kIsException, void, Result>;

 public:
  DomainAwaitable(
      channel_pipeline::ContextHandle handle, Payload payload) noexcept
      : handle_(std::move(handle)), payload_(std::move(payload)) {}

  /** Preserve the awaiting Task's executor after domain completion. */
  DomainAwaitable&& viaIfAsync(
      folly::Executor::KeepAlive<> executor) && noexcept {
    executor_ = std::move(executor);
    return std::move(*this);
  }

  bool await_ready() noexcept {
    return std::move(handle_).runInlineIfInDomain(
        [this](channel_pipeline::detail::ContextImpl& context, bool closed) {
          fire(context, closed);
        });
  }

  template <typename Promise>
  bool await_suspend(folly::coro::coroutine_handle<Promise> h) noexcept {
    auto cap = detail::AsyncFrameCapture<Promise>::capture(h);
    auto savedCtx = folly::RequestContext::saveContext();
    std::move(handle_).runOnDomain(
        [this, h, cap, savedCtx = std::move(savedCtx)](
            channel_pipeline::detail::ContextImpl& ctxImpl,
            bool closed) mutable noexcept {
          fire(ctxImpl, closed);
          folly::Executor* domainExecutor =
              ctxImpl.pipeline()->domain().getExecutor();
          if (executor_ && executor_.get() == domainExecutor) {
            cap.resumeWithContext(h, std::move(savedCtx));
            return;
          }
          if (executor_) {
            try {
              executor_->add(
                  [h, cap, savedCtx = std::move(savedCtx)]() mutable noexcept {
                    cap.resumeWithContext(h, std::move(savedCtx));
                  });
              return;
            } catch (...) {
              cap.restoreOnThrow();
            }
          }
          cap.resumeWithContext(h, std::move(savedCtx));
        });
    return true;
  }

  FireResult await_resume() const noexcept {
    if constexpr (!kIsException) {
      return result_;
    }
  }
  folly::Try<FireResult> await_resume_try() const noexcept {
    if constexpr (kIsException) {
      return folly::Try<void>();
    } else {
      return folly::Try<Result>(result_);
    }
  }

  // Trusted awaitable: we handle async-stack + cancellation ourselves,
  // so folly::coro::movable_task doesn't wrap us in ViaIfAsync/WithAsyncStack.
  friend DomainAwaitable tag_invoke(
      folly::cpo_t<folly::coro::co_withAsyncStack>,
      DomainAwaitable&& self) noexcept {
    return std::move(self);
  }
  friend DomainAwaitable co_withCancellation(
      const folly::CancellationToken&, DomainAwaitable&& self) noexcept {
    return std::move(self);
  }
  friend DomainAwaitable co_withCancellation(
      folly::CancellationToken&&, DomainAwaitable&& self) noexcept {
    return std::move(self);
  }

 private:
  void fire(
      channel_pipeline::detail::ContextImpl& context, bool closed) noexcept {
    if constexpr (Op == FireOp::Read) {
      result_ = closed ? Result::Error : context.fireRead(std::move(payload_));
    } else if constexpr (Op == FireOp::Write) {
      result_ = closed ? Result::Error : context.fireWrite(std::move(payload_));
    } else if (!closed) {
      context.fireException(std::move(payload_));
    }
  }

  channel_pipeline::ContextHandle handle_;
  Payload payload_;
  folly::Executor::KeepAlive<> executor_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] std::
      conditional_t<kIsException, detail::NoFireResult, Result> result_{
          Result::Error};
};

using ReadAwaitable = DomainAwaitable<FireOp::Read>;
using WriteAwaitable = DomainAwaitable<FireOp::Write>;
using ExceptionAwaitable = DomainAwaitable<FireOp::Exception>;

/** Allocation-free coroutine adapter for channel_pipeline ContextHandle. */
class ContextHandle final {
 public:
  explicit ContextHandle(
      channel_pipeline::detail::ContextImpl& context) noexcept
      : handle_(context) {}

  explicit ContextHandle(channel_pipeline::ContextHandle handle) noexcept
      : handle_(std::move(handle)) {}

  ContextHandle(const ContextHandle&) = delete;
  ContextHandle& operator=(const ContextHandle&) = delete;
  ContextHandle& operator=(ContextHandle&&) = delete;
  ContextHandle(ContextHandle&&) noexcept = default;
  ~ContextHandle() = default;

  void discard() && noexcept { std::move(handle_).discard(); }

  ReadAwaitable co_fireRead(TypeErasedBox message) && noexcept {
    return ReadAwaitable{std::move(handle_), std::move(message)};
  }

  WriteAwaitable co_fireWrite(TypeErasedBox message) && noexcept {
    return WriteAwaitable{std::move(handle_), std::move(message)};
  }

  ExceptionAwaitable co_fireException(
      folly::exception_wrapper exception) && noexcept {
    return ExceptionAwaitable{std::move(handle_), std::move(exception)};
  }

 private:
  channel_pipeline::ContextHandle handle_;
};

static_assert(!std::is_copy_constructible_v<ContextHandle>);
static_assert(!std::is_copy_assignable_v<ContextHandle>);
static_assert(std::is_nothrow_move_constructible_v<ContextHandle>);
static_assert(!std::is_move_assignable_v<ContextHandle>);

} // namespace apache::thrift::fast_thrift::channel_pipeline::coro

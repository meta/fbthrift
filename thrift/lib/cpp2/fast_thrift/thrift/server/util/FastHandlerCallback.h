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

#include <cassert>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include <folly/CancellationToken.h>
#include <folly/ExceptionWrapper.h>
#include <folly/Executor.h>
#include <folly/Portability.h>
#include <folly/io/async/DelayedDestruction.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/Request.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/GeneratedCodeHelper.h>
#include <thrift/lib/cpp2/TrustedServerException.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/common/allocator/EvbAllocator.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftServerAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftRequestContext.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/event_handler/Cpp2BridgeExtension.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/FastHandlerCancellationSlot.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponseError.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponsePayloads.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

namespace detail {

inline constexpr auto kHandlerCallbackNotCompleted =
    "FastHandlerCallback not completed";
inline constexpr auto kHandlerExecutorUnavailable =
    "Fast handler executor rejected or dropped request";

template <typename U>
struct IsUniquePtr : std::false_type {};
template <typename U>
struct IsUniquePtr<std::unique_ptr<U>> : std::true_type {};

FOLLY_EXPORT inline folly::Executor*& currentHandlerExecutor() noexcept {
  static thread_local folly::Executor* executor = nullptr;
  return executor;
}

inline bool isOnHandlerExecutor(folly::Executor* executor) noexcept {
  return executor == nullptr || executor == currentHandlerExecutor();
}

class HandlerExecutorScope {
 public:
  explicit HandlerExecutorScope(folly::Executor* executor) noexcept
      : previous_(std::exchange(currentHandlerExecutor(), executor)) {}

  HandlerExecutorScope(const HandlerExecutorScope&) = delete;
  HandlerExecutorScope& operator=(const HandlerExecutorScope&) = delete;
  HandlerExecutorScope(HandlerExecutorScope&&) = delete;
  HandlerExecutorScope& operator=(HandlerExecutorScope&&) = delete;

  ~HandlerExecutorScope() { currentHandlerExecutor() = previous_; }

 private:
  folly::Executor* previous_;
};

struct HandlerInvocationState {
  void* callback;
  HandlerInvocationState* previous;
  bool destroyDeferred{false};
};

FOLLY_EXPORT inline HandlerInvocationState*&
currentHandlerInvocation() noexcept {
  static thread_local HandlerInvocationState* invocation = nullptr;
  return invocation;
}

inline bool deferHandlerCallbackDestroy(void* callback) noexcept {
  auto* invocation = currentHandlerInvocation();
  if (invocation == nullptr || invocation->callback != callback) {
    return false;
  }
  invocation->destroyDeferred = true;
  return true;
}

template <typename F>
class HandlerExecutorTask {
  static_assert(std::is_nothrow_move_constructible_v<F>);

 private:
  struct State {
    explicit State(channel_pipeline::EvbExecutionDomain domain) noexcept
        : domain(std::move(domain)) {}

    channel_pipeline::EvbExecutionDomain domain;
    std::optional<F> fn;
  };

 public:
  explicit HandlerExecutorTask(channel_pipeline::EvbExecutionDomain domain)
      : state_(std::make_unique<State>(std::move(domain))) {}

  void emplace(F&& fn) noexcept { state_->fn.emplace(static_cast<F&&>(fn)); }

  HandlerExecutorTask(channel_pipeline::EvbExecutionDomain domain, F&& fn)
      : state_(std::make_unique<State>(std::move(domain))) {
    state_->fn.emplace(static_cast<F&&>(fn));
  }

  template <typename Factory>
  HandlerExecutorTask(
      channel_pipeline::EvbExecutionDomain domain,
      std::in_place_t,
      Factory&& factory)
      : state_(std::make_unique<State>(std::move(domain))) {
    state_->fn.emplace(static_cast<Factory&&>(factory)());
  }

  HandlerExecutorTask(const HandlerExecutorTask&) = delete;
  HandlerExecutorTask& operator=(const HandlerExecutorTask&) = delete;
  HandlerExecutorTask(HandlerExecutorTask&&) noexcept = default;
  HandlerExecutorTask& operator=(HandlerExecutorTask&&) = delete;

  ~HandlerExecutorTask() {
    static_assert(std::is_nothrow_invocable_v<F&>);

    if (!state_ || !state_->fn) {
      return;
    }
    auto state = std::move(state_);
    auto& domain = state->domain;
    auto fallback = [state = std::move(state)]() mutable noexcept {
      (*state->fn)();
    };
    static_assert(
        sizeof(fallback) <= 6 * sizeof(void*),
        "fallback task outgrew folly::Function's in-situ buffer");
    if (domain.inRunningDomainThread()) {
      fallback();
    } else {
      domain.post(std::move(fallback));
    }
  }

  void run(folly::Executor* executor) noexcept {
    if (!state_) {
      return;
    }
    auto state = std::move(state_);
    HandlerExecutorScope scope(executor);
    (*state->fn)();
  }

 private:
  std::unique_ptr<State> state_;
};

template <typename F>
void runOnHandlerExecutor(
    folly::Executor* executor, HandlerExecutorTask<F>&& task) noexcept {
  auto run = [executor, task = std::move(task)]() mutable noexcept {
    task.run(executor);
  };
  static_assert(
      sizeof(run) <= 6 * sizeof(void*),
      "completion task outgrew folly::Function's in-situ buffer");
  try {
    executor->add(std::move(run));
  } catch (...) {
    // Destruction of the sole task owner performs the fallback. A second
    // action here would compete if add() consumed the task before throwing.
  }
}

template <typename F>
void completeOnHandlerExecutorNothrow(
    CancellationSlot& slot,
    ThriftServerAppAdapter* handler,
    uint32_t streamId,
    ThriftRequestContextPtr& requestContext,
    const std::shared_ptr<folly::RequestContext>& cpuContext,
    folly::DelayedDestruction::DestructorGuard& adapterGuard,
    channel_pipeline::EvbExecutionDomain& domain,
    folly::Executor* executor,
    F&& fn) {
  static_assert(std::is_nothrow_move_constructible_v<std::decay_t<F>>);
  assert(executor == nullptr || !isOnHandlerExecutor(executor));

  auto makeTask = [&]() noexcept {
    return [handler,
            streamId,
            requestContext = std::move(requestContext),
            cpuContext,
            adapterGuard = std::move(adapterGuard),
            fn = static_cast<F&&>(fn)]() mutable noexcept {
      server::RequestContextScopeGuard requestContextGuard(
          requestContext.get(), cpuContext);
      fn(handler, streamId, std::move(requestContext), std::move(adapterGuard));
    };
  };
  using Task = HandlerExecutorTask<decltype(makeTask())>;

  // Allocate task storage before claiming completion. Once the CPU slot is
  // claimed, building the closure only performs noexcept moves.
  Task task(domain);
  if (!slot.tryComplete()) {
    return;
  }
  task.emplace(makeTask());
  if (executor != nullptr) {
    runOnHandlerExecutor(executor, std::move(task));
  } else {
    domain.post(
        [task = std::move(task)]() mutable noexcept { task.run(nullptr); });
  }
}

template <typename F>
void completeOnHandlerExecutor(
    CancellationSlot& slot,
    ThriftServerAppAdapter* handler,
    uint32_t streamId,
    ThriftRequestContextPtr& requestContext,
    const std::shared_ptr<folly::RequestContext>& cpuContext,
    folly::DelayedDestruction::DestructorGuard& adapterGuard,
    channel_pipeline::EvbExecutionDomain& domain,
    folly::Executor* executor,
    F&& fn) {
  using Completion = std::decay_t<F>;
  if constexpr (std::is_nothrow_move_constructible_v<Completion>) {
    completeOnHandlerExecutorNothrow(
        slot,
        handler,
        streamId,
        requestContext,
        cpuContext,
        adapterGuard,
        domain,
        executor,
        static_cast<F&&>(fn));
  } else {
    // The box is created before requestContext or adapterGuard moves. Generated
    // result types avoid this allocation; custom throwing-move types require
    // the indirection only when their completion is deferred.
    auto boxed = std::make_unique<Completion>(static_cast<F&&>(fn));
    completeOnHandlerExecutorNothrow(
        slot,
        handler,
        streamId,
        requestContext,
        cpuContext,
        adapterGuard,
        domain,
        executor,
        [boxed = std::move(boxed)](
            ThriftServerAppAdapter* handler,
            uint32_t streamId,
            ThriftRequestContextPtr requestContext,
            folly::DelayedDestruction::DestructorGuard&&
                adapterGuard) mutable noexcept {
          (*boxed)(
              handler,
              streamId,
              std::move(requestContext),
              std::move(adapterGuard));
        });
  }
}

/**
 * Sole-ownership handle for a FastHandlerCallback.
 *
 * Move-only on purpose. A request has exactly one owner at any instant and
 * ownership is handed along a chain — dispatcher, then CPU pool task, then
 * handler, then possibly a continuation. A cancellation callback may borrow
 * the pointer concurrently, but CancellationSlot chooses one winner; only
 * that winner touches or moves the callback's other fields.
 *
 * Making the handle uncopyable is what enforces that: a second simultaneous
 * owner would reintroduce the "who destroys it?" question that a reference
 * count exists to answer, and there is deliberately no reference count.
 */
template <typename T>
class CallbackPtr {
 public:
  CallbackPtr() = default;
  explicit CallbackPtr(T* ptr) noexcept : ptr_(ptr) {}

  CallbackPtr(const CallbackPtr&) = delete;
  CallbackPtr& operator=(const CallbackPtr&) = delete;

  CallbackPtr(CallbackPtr&& other) noexcept
      : ptr_(std::exchange(other.ptr_, nullptr)) {}
  CallbackPtr& operator=(CallbackPtr&& other) noexcept {
    if (this != &other) {
      reset();
      ptr_ = std::exchange(other.ptr_, nullptr);
    }
    return *this;
  }

  ~CallbackPtr() { reset(); }

  void reset() noexcept {
    if (auto* ptr = std::exchange(ptr_, nullptr)) {
      if (!deferHandlerCallbackDestroy(ptr)) {
        ptr->destroyOnEventBase();
      }
    }
  }

  // Yields the pointer without destroying it, for a hand-off that cannot carry
  // the handle itself. The caller takes on the destroy-on-EventBase
  // obligation, so ownership is still held by exactly one party.
  [[nodiscard]] T* release() noexcept { return std::exchange(ptr_, nullptr); }

  T* get() const noexcept { return ptr_; }
  T* operator->() const noexcept { return ptr_; }
  T& operator*() const noexcept { return *ptr_; }
  explicit operator bool() const noexcept { return ptr_ != nullptr; }

  friend bool operator==(const CallbackPtr& ptr, std::nullptr_t) noexcept {
    return ptr.ptr_ == nullptr;
  }

 private:
  T* ptr_{nullptr};
};

template <typename Callback>
class HandlerInvocationScope {
 public:
  explicit HandlerInvocationScope(Callback* callback) noexcept
      : state_{callback, std::exchange(currentHandlerInvocation(), &state_)} {}

  HandlerInvocationScope(const HandlerInvocationScope&) = delete;
  HandlerInvocationScope& operator=(const HandlerInvocationScope&) = delete;
  HandlerInvocationScope(HandlerInvocationScope&&) = delete;
  HandlerInvocationScope& operator=(HandlerInvocationScope&&) = delete;

  ~HandlerInvocationScope() {
    deactivate();
    if (state_.destroyDeferred) {
      static_cast<Callback*>(state_.callback)->destroyOnEventBase();
    }
  }

  void completeException(
      CallbackPtr<Callback>& owner, folly::exception_wrapper ew) noexcept {
    deactivate();
    Callback* callback = owner ? owner.release() : nullptr;
    if (callback == nullptr && state_.destroyDeferred) {
      callback = static_cast<Callback*>(state_.callback);
    }
    state_.destroyDeferred = false;
    state_.callback = nullptr;
    if (callback == nullptr) {
      return;
    }
    try {
      callback->exception(std::move(ew));
    } catch (...) {
    }
    callback->destroyOnEventBase();
  }

 private:
  void deactivate() noexcept {
    if (currentHandlerInvocation() == &state_) {
      currentHandlerInvocation() = state_.previous;
    }
  }

  HandlerInvocationState state_;
};

// what() materializes a std::string, so it can throw under memory pressure.
// The callers are noexcept, so an allocation failure degrades to an empty
// reason rather than terminating the process.
inline std::string exceptionMessage(
    const folly::exception_wrapper& ew) noexcept {
  try {
    return ew.what().toStdString();
  } catch (...) {
    return {};
  }
}

inline void writeAppError(
    ThriftServerAppAdapter* handler,
    uint32_t streamId,
    ThriftRequestContextPtr requestContext,
    folly::DelayedDestruction::DestructorGuard&& adapterGuard,
    const folly::exception_wrapper& ew) noexcept {
  auto message = makeAppErrorMessage(
      streamId,
      "TApplicationException",
      exceptionMessage(ew),
      apache::thrift::ErrorBlame::SERVER);
  message.requestContext = std::move(requestContext);
  handler->writeResponse(std::move(message), std::move(adapterGuard));
}

// Shared exception cascade — declared exception via insert_exn (success
// frame with declaredException metadata) vs undeclared (success frame with
// appUnknownException metadata). Templated on Presult/ProtocolWriter so the
// per-method types only need to flow in from the codegen instantiation
// site; the kHasReturnType bit is also a template arg because insert_exn
// itself is templated on it.
template <typename Presult, typename ProtocolWriter, bool HasReturnType>
inline void writeExceptionCascade(
    ThriftServerAppAdapter* a,
    uint32_t sid,
    ThriftRequestContextPtr requestContext,
    folly::DelayedDestruction::DestructorGuard&& adapterGuard,
    folly::exception_wrapper ew,
    bool dispatchFailed) noexcept {
  if (const auto* trusted = ew.get_exception<TrustedServerException>()) {
    auto message = makeFrameworkErrorMessage(
        sid,
        mapExCodeToErrorCode(trusted->errorCode())
            .value_or(apache::thrift::ResponseRpcErrorCode::UNKNOWN),
        trusted->what());
    message.requestContext = std::move(requestContext);
    a->writeResponse(std::move(message), std::move(adapterGuard));
    return;
  }

  Presult presult;
  std::optional<apache::thrift::ErrorClassification> classification;
  bool handled = ::apache::thrift::detail::ap::insert_exn<HasReturnType>(
      presult, ew, [&]<typename Ex>(Ex&) {
        classification = getDeclaredExceptionClassification<Ex>(ew);
      });
  server::recordCpp2BridgeException(requestContext.get(), ew, handled);
  auto message = handled ? makeDeclaredExceptionMessage<ProtocolWriter>(
                               sid, presult, ew, classification)
      : dispatchFailed ? makeUnknownExceptionMessage(sid, ew)
                       : makeUndeclaredHandlerExceptionMessage(sid, ew);
  message.requestContext = std::move(requestContext);
  a->writeResponse(std::move(message), std::move(adapterGuard));
}

} // namespace detail

/**
 * Per-request completion handle handed to a FastServiceHandler method.
 *
 * Lifetime is sole ownership, not shared: exactly one owner at any instant,
 * passed hand to hand — dispatcher, then CPU pool task, then handler, then
 * possibly a continuation. Each hand-off travels through something that
 * already synchronizes (an executor queue, a future, an EventBase queue), so
 * the new owner sees everything the previous one wrote. Cancellation may
 * concurrently borrow the callback; its slot atomically arbitrates with
 * completion, and only the winner touches or moves the remaining fields.
 * Ownership itself therefore needs neither a reference count nor a vtable.
 *
 * Destruction releases two deliberately non-atomic counts: the adapter's
 * DelayedDestruction guard and, via the request context, a ThriftConnContext
 * reference. The callback acquires its guard during the EventBase turn that
 * dispatches the request. destroyOnEventBase returns retained guards and
 * request contexts to the EventBase before releasing them.
 */
template <typename T>
class FastHandlerCallback {
 public:
  using ResultFn = void (*)(
      ThriftServerAppAdapter*,
      uint32_t,
      ThriftRequestContextPtr,
      folly::DelayedDestruction::DestructorGuard&&,
      T&&) noexcept;
  using ExceptionFn = void (*)(
      ThriftServerAppAdapter*,
      uint32_t,
      ThriftRequestContextPtr,
      folly::DelayedDestruction::DestructorGuard&&,
      folly::exception_wrapper,
      bool) noexcept;

  // The adapter must be bound to evb. Construct during an EventBase turn.
  // The EventBase KeepAlive (EvbExecutionDomain) is only acquired eagerly when
  // work can leave the EventBase (CPU executor or cancellation race); inline
  // EventBase callbacks rely on adapterGuard_ pinning handler_'s
  // connection-scoped EvbExecutionDomain and acquire lazily only if moved
  // off-thread.
  FastHandlerCallback(
      ResultFn resultFn,
      ExceptionFn exceptionFn,
      ThriftServerAppAdapter* handler,
      uint32_t streamId,
      folly::EventBase& evb,
      folly::Executor* executor,
      ThriftRequestContextPtr requestContext)
      : resultFn_(resultFn),
        exceptionFn_(exceptionFn),
        handler_(handler),
        adapterGuard_(handler->acquireCallbackGuard(evb)),
        streamId_(streamId),
        evb_(&evb),
        executionDomain_(
            (executor != nullptr ||
             (requestContext != nullptr &&
              requestContext->isCancellationEnabled()))
                ? std::optional<channel_pipeline::EvbExecutionDomain>(
                      std::in_place, evb)
                : std::nullopt),
        executor_(executor),
        requestContext_(std::move(requestContext)),
        cpuRequestContext_(
            executor && requestContext_
                ? server::captureFollyRequestContext(*requestContext_)
                : nullptr),
        cancellationSlot_(
            requestContext_ != nullptr &&
                requestContext_->isCancellationEnabled(),
            executor == nullptr ? detail::HandlerState::Running
                                : detail::HandlerState::AwaitingDispatch) {}

  FastHandlerCallback(
      ResultFn resultFn,
      ExceptionFn exceptionFn,
      ThriftServerAppAdapter* handler,
      uint32_t streamId,
      folly::EventBase& evb,
      folly::Executor* executor,
      std::nullptr_t)
      : FastHandlerCallback(
            resultFn,
            exceptionFn,
            handler,
            streamId,
            evb,
            executor,
            ThriftRequestContextPtr{}) {}

  FastHandlerCallback(const FastHandlerCallback&) = delete;
  FastHandlerCallback& operator=(const FastHandlerCallback&) = delete;
  FastHandlerCallback(FastHandlerCallback&&) = delete;
  FastHandlerCallback& operator=(FastHandlerCallback&&) = delete;

  // Callable from any thread. When configured, completion returns to the CPU
  // executor for response serialization; the adapter's writeResponse then
  // handles the EventBase hop.
  //
  // Safe even after the connection has been force-closed: the donated guard
  // keeps the adapter alive, and writeResponse drops the write because
  // pipelineActive_ is false.
  void result(T value) {
    if (tryCompleteInline([&]() noexcept {
          resultFn_(
              handler_,
              streamId_,
              std::move(requestContext_),
              std::move(adapterGuard_),
              std::move(value));
        })) {
      return;
    }
    complete([resultFn = resultFn_, value = std::move(value)](
                 ThriftServerAppAdapter* handler,
                 uint32_t streamId,
                 ThriftRequestContextPtr requestContext,
                 folly::DelayedDestruction::DestructorGuard&&
                     adapterGuard) mutable noexcept {
      resultFn(
          handler,
          streamId,
          std::move(requestContext),
          std::move(adapterGuard),
          std::move(value));
    });
  }

  // The context rides onto the error response too: an exception reply is a
  // response like any other, and the write-side handlers owe it the same
  // request-derived state a success reply gets.
  void exception(folly::exception_wrapper ew) {
    if (tryCompleteInline([&]() noexcept {
          exceptionFn_(
              handler_,
              streamId_,
              std::move(requestContext_),
              std::move(adapterGuard_),
              std::move(ew),
              /*dispatchFailed=*/false);
        })) {
      return;
    }
    complete([exceptionFn = exceptionFn_, ew = std::move(ew)](
                 ThriftServerAppAdapter* handler,
                 uint32_t streamId,
                 ThriftRequestContextPtr requestContext,
                 folly::DelayedDestruction::DestructorGuard&&
                     adapterGuard) mutable noexcept {
      exceptionFn(
          handler,
          streamId,
          std::move(requestContext),
          std::move(adapterGuard),
          std::move(ew),
          /*dispatchFailed=*/false);
    });
  }

  // Writes a TApplicationException frame directly rather than through the
  // declared/undeclared cascade, for requests that never decoded far enough
  // for the cascade to mean anything. Marks the callback complete so the
  // destructor does not add a second response.
  void sendAppError(const folly::exception_wrapper& ew) noexcept {
    if (tryCompleteInline([&]() noexcept {
          detail::writeAppError(
              handler_,
              streamId_,
              std::move(requestContext_),
              std::move(adapterGuard_),
              ew);
        })) {
      return;
    }
    try {
      complete([ew = ew](
                   ThriftServerAppAdapter* handler,
                   uint32_t streamId,
                   ThriftRequestContextPtr requestContext,
                   folly::DelayedDestruction::DestructorGuard&&
                       adapterGuard) mutable noexcept {
        detail::writeAppError(
            handler,
            streamId,
            std::move(requestContext),
            std::move(adapterGuard),
            ew);
      });
    } catch (...) {
      // Callback destruction will synthesize the fallback response.
    }
  }

  uint32_t streamId() const noexcept { return streamId_; }

  folly::EventBase* getEventBase() const { return evb_; }

  // Where a generated dispatcher should run a coroutine handler body. Null
  // when dispatch is configured to stay on the EventBase. Raw rather than a
  // KeepAlive: the executor outlives the
  // adapter, which this callback already keeps alive through adapterGuard_,
  // so a per-request refcount would buy nothing.
  folly::Executor* getHandlerExecutor() const noexcept { return executor_; }

  ThriftRequestContext* requestContext() const noexcept {
    return requestContext_.get();
  }

  const std::shared_ptr<folly::RequestContext>& cpuRequestContext()
      const noexcept {
    return cpuRequestContext_;
  }

  folly::CancellationToken getCancellationToken() const noexcept {
    return requestContext_ == nullptr ? folly::CancellationToken{}
                                      : requestContext_->getCancellationToken();
  }

  bool isCancellationRequested() const noexcept {
    return requestContext_ != nullptr &&
        requestContext_->isCancellationRequested();
  }

  void cancelled() noexcept {
    if (!cancellationSlot_.tryComplete()) {
      return;
    }
    handler_->acknowledgeCancellation(
        streamId_, std::move(requestContext_), std::move(adapterGuard_));
  }

  // Distinguishes executor rejection/drop from an abandoned handler callback.
  void markHandlerStarted() noexcept { cancellationSlot_.markHandlerStarted(); }

  // Called by CallbackPtr when the sole owner lets go.
  void destroyOnEventBase() noexcept {
    // A completed callback may outlive the adapter after donating its guard.
    if (!adapterGuard_ || evb_->inRunningEventBaseThread()) {
      delete this;
      return;
    }
    if (!executionDomain_.has_value()) {
      executionDomain_.emplace(*evb_);
    }
    executionDomain_->post([this] { delete this; });
  }

  // ---- Codegen-targeted static helpers ----
  // Codegen instantiates these with the per-method Presult / ProtocolWriter
  // and passes the function pointers to the ctor above. Each thunk builds
  // the response message via util/ResponsePayloads.h and hands it to the
  // adapter's single writeResponse entry point.

  template <typename Presult, typename ProtocolWriter>
  static void writeSuccess(
      ThriftServerAppAdapter* a,
      uint32_t sid,
      ThriftRequestContextPtr requestContext,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard,
      T&& value) noexcept {
    Presult presult;
    if constexpr (detail::IsUniquePtr<T>::value) {
      presult.template get<0>().value = value.get();
    } else {
      presult.template get<0>().value = &value;
    }
    presult.setIsSet(0, true);
    auto message = makeSuccessResponseMessage<ProtocolWriter>(sid, presult);
    message.requestContext = std::move(requestContext);
    a->writeResponse(std::move(message), std::move(adapterGuard));
  }

  template <typename Presult, typename ProtocolWriter>
  static void writeException(
      ThriftServerAppAdapter* a,
      uint32_t sid,
      ThriftRequestContextPtr requestContext,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard,
      folly::exception_wrapper ew,
      bool dispatchFailed) noexcept {
    detail::
        writeExceptionCascade<Presult, ProtocolWriter, /*HasReturnType=*/true>(
            a,
            sid,
            std::move(requestContext),
            std::move(adapterGuard),
            std::move(ew),
            dispatchFailed);
  }

 private:
  template <typename F>
  bool tryCompleteInline(F&& fn) noexcept {
    static_assert(std::is_nothrow_invocable_v<F&>);
    if (!detail::isOnHandlerExecutor(executor_) ||
        (executor_ == nullptr && !evb_->inRunningEventBaseThread())) {
      return false;
    }
    if (!cancellationSlot_.tryComplete()) {
      return true;
    }
    server::RequestContextScopeGuard requestContextGuard(
        requestContext_.get(), cpuRequestContext_);
    fn();
    return true;
  }

  template <typename F>
  void complete(F&& fn) {
    if (!executionDomain_.has_value()) {
      executionDomain_.emplace(*evb_);
    }
    detail::completeOnHandlerExecutor(
        cancellationSlot_,
        handler_,
        streamId_,
        requestContext_,
        cpuRequestContext_,
        adapterGuard_,
        *executionDomain_,
        executor_,
        static_cast<F&&>(fn));
  }

  // Pre-dispatch failures must not retry the executor that rejected the task.
  void completeInline(folly::exception_wrapper ew) noexcept {
    if (!cancellationSlot_.tryComplete()) {
      return;
    }
    server::RequestContextScopeGuard requestContextGuard(
        requestContext_.get(), cpuRequestContext_);
    exceptionFn_(
        handler_,
        streamId_,
        std::move(requestContext_),
        std::move(adapterGuard_),
        std::move(ew),
        /*dispatchFailed=*/true);
  }

  // Destruction before dispatch reports executor
  // overload; destruction after dispatch reports an abandoned callback.
  ~FastHandlerCallback() {
    DCHECK(!adapterGuard_ || evb_->inRunningEventBaseThread());
    CHECK(!requestContext_ || requestContext_->canDestroyOnCurrentThread());
    try {
      if (cancellationSlot_.state() == detail::HandlerState::Completed) {
        return;
      }
      if (isCancellationRequested()) {
        cancelled();
        return;
      }
      if (cancellationSlot_.state() == detail::HandlerState::AwaitingDispatch) {
        completeInline(
            folly::make_exception_wrapper<TApplicationException>(
                TApplicationException::LOADSHEDDING,
                detail::kHandlerExecutorUnavailable));
        return;
      }
      exception(
          folly::make_exception_wrapper<TApplicationException>(
              TApplicationException::INTERNAL_ERROR,
              detail::kHandlerCallbackNotCompleted));
    } catch (...) {
      // Error construction must not make destruction terminate the process.
    }
  }

  ResultFn resultFn_;
  ExceptionFn exceptionFn_;
  ThriftServerAppAdapter* handler_;
  // Keeps the adapter alive while this request is outstanding. The non-atomic
  // count is acquired and released on the EventBase.
  folly::DelayedDestruction::DestructorGuard adapterGuard_;
  uint32_t streamId_;
  // Non-owning on the EVB fast path (handler_'s connection-scoped
  // EvbExecutionDomain is pinned by adapterGuard_). Populated eagerly when work
  // may leave the EVB or race cancellation, or lazily before releasing
  // adapterGuard_ off-thread.
  folly::EventBase* evb_;
  std::optional<channel_pipeline::EvbExecutionDomain> executionDomain_;
  // Non-owning; see getHandlerExecutor().
  folly::Executor* executor_{nullptr};
  ThriftRequestContextPtr requestContext_;
  std::shared_ptr<folly::RequestContext> cpuRequestContext_;
  detail::CancellationSlot cancellationSlot_;
};

template <>
class FastHandlerCallback<void> {
 public:
  using DoneFn = void (*)(
      ThriftServerAppAdapter*,
      uint32_t,
      ThriftRequestContextPtr,
      folly::DelayedDestruction::DestructorGuard&&) noexcept;
  using ExceptionFn = void (*)(
      ThriftServerAppAdapter*,
      uint32_t,
      ThriftRequestContextPtr,
      folly::DelayedDestruction::DestructorGuard&&,
      folly::exception_wrapper,
      bool) noexcept;

  // See FastHandlerCallback<T>'s constructor.
  FastHandlerCallback(
      DoneFn doneFn,
      ExceptionFn exceptionFn,
      ThriftServerAppAdapter* handler,
      uint32_t streamId,
      folly::EventBase& evb,
      folly::Executor* executor,
      ThriftRequestContextPtr requestContext)
      : doneFn_(doneFn),
        exceptionFn_(exceptionFn),
        handler_(handler),
        adapterGuard_(handler->acquireCallbackGuard(evb)),
        streamId_(streamId),
        evb_(&evb),
        executionDomain_(
            (executor != nullptr ||
             (requestContext != nullptr &&
              requestContext->isCancellationEnabled()))
                ? std::optional<channel_pipeline::EvbExecutionDomain>(
                      std::in_place, evb)
                : std::nullopt),
        executor_(executor),
        requestContext_(std::move(requestContext)),
        cpuRequestContext_(
            executor && requestContext_
                ? server::captureFollyRequestContext(*requestContext_)
                : nullptr),
        cancellationSlot_(
            requestContext_ != nullptr &&
                requestContext_->isCancellationEnabled(),
            executor == nullptr ? detail::HandlerState::Running
                                : detail::HandlerState::AwaitingDispatch) {}

  FastHandlerCallback(
      DoneFn doneFn,
      ExceptionFn exceptionFn,
      ThriftServerAppAdapter* handler,
      uint32_t streamId,
      folly::EventBase& evb,
      folly::Executor* executor,
      std::nullptr_t)
      : FastHandlerCallback(
            doneFn,
            exceptionFn,
            handler,
            streamId,
            evb,
            executor,
            ThriftRequestContextPtr{}) {}

  FastHandlerCallback(const FastHandlerCallback&) = delete;
  FastHandlerCallback& operator=(const FastHandlerCallback&) = delete;
  FastHandlerCallback(FastHandlerCallback&&) = delete;
  FastHandlerCallback& operator=(FastHandlerCallback&&) = delete;

  // Safe to call from any thread; see FastHandlerCallback<T>::result.
  void done() {
    if (tryCompleteInline([&]() noexcept {
          doneFn_(
              handler_,
              streamId_,
              std::move(requestContext_),
              std::move(adapterGuard_));
        })) {
      return;
    }
    complete([doneFn = doneFn_](
                 ThriftServerAppAdapter* handler,
                 uint32_t streamId,
                 ThriftRequestContextPtr requestContext,
                 folly::DelayedDestruction::DestructorGuard&&
                     adapterGuard) mutable noexcept {
      doneFn(
          handler,
          streamId,
          std::move(requestContext),
          std::move(adapterGuard));
    });
  }

  // See FastHandlerCallback<T>::exception.
  void exception(folly::exception_wrapper ew) {
    if (tryCompleteInline([&]() noexcept {
          exceptionFn_(
              handler_,
              streamId_,
              std::move(requestContext_),
              std::move(adapterGuard_),
              std::move(ew),
              /*dispatchFailed=*/false);
        })) {
      return;
    }
    complete([exceptionFn = exceptionFn_, ew = std::move(ew)](
                 ThriftServerAppAdapter* handler,
                 uint32_t streamId,
                 ThriftRequestContextPtr requestContext,
                 folly::DelayedDestruction::DestructorGuard&&
                     adapterGuard) mutable noexcept {
      exceptionFn(
          handler,
          streamId,
          std::move(requestContext),
          std::move(adapterGuard),
          std::move(ew),
          /*dispatchFailed=*/false);
    });
  }

  // See FastHandlerCallback<T>::sendAppError.
  void sendAppError(const folly::exception_wrapper& ew) noexcept {
    if (tryCompleteInline([&]() noexcept {
          detail::writeAppError(
              handler_,
              streamId_,
              std::move(requestContext_),
              std::move(adapterGuard_),
              ew);
        })) {
      return;
    }
    try {
      complete([ew = ew](
                   ThriftServerAppAdapter* handler,
                   uint32_t streamId,
                   ThriftRequestContextPtr requestContext,
                   folly::DelayedDestruction::DestructorGuard&&
                       adapterGuard) mutable noexcept {
        detail::writeAppError(
            handler,
            streamId,
            std::move(requestContext),
            std::move(adapterGuard),
            ew);
      });
    } catch (...) {
      // Callback destruction will synthesize the fallback response.
    }
  }

  uint32_t streamId() const noexcept { return streamId_; }

  folly::EventBase* getEventBase() const { return evb_; }

  // Where a generated dispatcher should run a coroutine handler body. Null
  // when dispatch is configured to stay on the EventBase. Raw rather than a
  // KeepAlive: the executor outlives the
  // adapter, which this callback already keeps alive through adapterGuard_,
  // so a per-request refcount would buy nothing.
  folly::Executor* getHandlerExecutor() const noexcept { return executor_; }

  ThriftRequestContext* requestContext() const noexcept {
    return requestContext_.get();
  }

  const std::shared_ptr<folly::RequestContext>& cpuRequestContext()
      const noexcept {
    return cpuRequestContext_;
  }

  folly::CancellationToken getCancellationToken() const noexcept {
    return requestContext_ == nullptr ? folly::CancellationToken{}
                                      : requestContext_->getCancellationToken();
  }

  bool isCancellationRequested() const noexcept {
    return requestContext_ != nullptr &&
        requestContext_->isCancellationRequested();
  }

  void cancelled() noexcept {
    if (!cancellationSlot_.tryComplete()) {
      return;
    }
    handler_->acknowledgeCancellation(
        streamId_, std::move(requestContext_), std::move(adapterGuard_));
  }

  // Distinguishes executor rejection/drop from an abandoned handler callback.
  void markHandlerStarted() noexcept { cancellationSlot_.markHandlerStarted(); }

  // See FastHandlerCallback<T>::destroyOnEventBase.
  void destroyOnEventBase() noexcept {
    // A completed callback may outlive the adapter after donating its guard.
    if (!adapterGuard_ || evb_->inRunningEventBaseThread()) {
      delete this;
      return;
    }
    if (!executionDomain_.has_value()) {
      executionDomain_.emplace(*evb_);
    }
    executionDomain_->post([this] { delete this; });
  }

  // ---- Codegen-targeted static helpers (void return) ----

  template <typename Presult, typename ProtocolWriter>
  static void writeDone(
      ThriftServerAppAdapter* a,
      uint32_t sid,
      ThriftRequestContextPtr requestContext,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard) noexcept {
    Presult presult;
    auto message = makeSuccessResponseMessage<ProtocolWriter>(sid, presult);
    message.requestContext = std::move(requestContext);
    a->writeResponse(std::move(message), std::move(adapterGuard));
  }

  template <typename Presult, typename ProtocolWriter>
  static void writeException(
      ThriftServerAppAdapter* a,
      uint32_t sid,
      ThriftRequestContextPtr requestContext,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard,
      folly::exception_wrapper ew,
      bool dispatchFailed) noexcept {
    detail::
        writeExceptionCascade<Presult, ProtocolWriter, /*HasReturnType=*/false>(
            a,
            sid,
            std::move(requestContext),
            std::move(adapterGuard),
            std::move(ew),
            dispatchFailed);
  }

 private:
  template <typename F>
  bool tryCompleteInline(F&& fn) noexcept {
    static_assert(std::is_nothrow_invocable_v<F&>);
    if (!detail::isOnHandlerExecutor(executor_) ||
        (executor_ == nullptr && !evb_->inRunningEventBaseThread())) {
      return false;
    }
    if (!cancellationSlot_.tryComplete()) {
      return true;
    }
    server::RequestContextScopeGuard requestContextGuard(
        requestContext_.get(), cpuRequestContext_);
    fn();
    return true;
  }

  template <typename F>
  void complete(F&& fn) {
    if (!executionDomain_.has_value()) {
      executionDomain_.emplace(*evb_);
    }
    detail::completeOnHandlerExecutor(
        cancellationSlot_,
        handler_,
        streamId_,
        requestContext_,
        cpuRequestContext_,
        adapterGuard_,
        *executionDomain_,
        executor_,
        static_cast<F&&>(fn));
  }

  // Pre-dispatch failures must not retry the executor that rejected the task.
  void completeInline(folly::exception_wrapper ew) noexcept {
    if (!cancellationSlot_.tryComplete()) {
      return;
    }
    server::RequestContextScopeGuard requestContextGuard(
        requestContext_.get(), cpuRequestContext_);
    exceptionFn_(
        handler_,
        streamId_,
        std::move(requestContext_),
        std::move(adapterGuard_),
        std::move(ew),
        /*dispatchFailed=*/true);
  }

  // See FastHandlerCallback<T>::~FastHandlerCallback.
  ~FastHandlerCallback() {
    DCHECK(!adapterGuard_ || evb_->inRunningEventBaseThread());
    CHECK(!requestContext_ || requestContext_->canDestroyOnCurrentThread());
    try {
      if (cancellationSlot_.state() == detail::HandlerState::Completed) {
        return;
      }
      if (isCancellationRequested()) {
        cancelled();
        return;
      }
      if (cancellationSlot_.state() == detail::HandlerState::AwaitingDispatch) {
        completeInline(
            folly::make_exception_wrapper<TApplicationException>(
                TApplicationException::LOADSHEDDING,
                detail::kHandlerExecutorUnavailable));
        return;
      }
      exception(
          folly::make_exception_wrapper<TApplicationException>(
              TApplicationException::INTERNAL_ERROR,
              detail::kHandlerCallbackNotCompleted));
    } catch (...) {
      // Error construction must not make destruction terminate the process.
    }
  }

  DoneFn doneFn_;
  ExceptionFn exceptionFn_;
  ThriftServerAppAdapter* handler_;
  // See FastHandlerCallback<T>::adapterGuard_.
  folly::DelayedDestruction::DestructorGuard adapterGuard_;
  uint32_t streamId_;
  // See FastHandlerCallback<T>::evb_ / executionDomain_.
  folly::EventBase* evb_;
  std::optional<channel_pipeline::EvbExecutionDomain> executionDomain_;
  // Non-owning; see getHandlerExecutor().
  folly::Executor* executor_{nullptr};
  ThriftRequestContextPtr requestContext_;
  std::shared_ptr<folly::RequestContext> cpuRequestContext_;
  detail::CancellationSlot cancellationSlot_;
};

template <typename T>
using FastHandlerCallbackPtr = detail::CallbackPtr<FastHandlerCallback<T>>;

// The callback sits on the per-request path, so it carries no vtable: nothing
// about it is dispatched dynamically, and destruction is driven by the handle
// rather than a virtual destructor. Asserted rather than commented so that
// reintroducing a base class or a virtual is a build failure.
static_assert(
    !std::is_polymorphic_v<FastHandlerCallback<void>>,
    "FastHandlerCallback must not gain a vtable");
static_assert(
    !std::is_polymorphic_v<FastHandlerCallback<int>>,
    "FastHandlerCallback must not gain a vtable");

// Unique ownership is what removes the need for a reference count. A copyable
// handle would allow two simultaneous owners and quietly bring the whole
// question back.
static_assert(
    !std::is_copy_constructible_v<FastHandlerCallbackPtr<void>> &&
        !std::is_copy_assignable_v<FastHandlerCallbackPtr<void>>,
    "FastHandlerCallbackPtr must stay move-only");

// Constructs a callback during a turn on the adapter's bound EventBase.
template <
    typename Cb,
    typename ResultFn,
    typename ExceptionFn,
    typename Context>
detail::CallbackPtr<Cb> makeFastHandlerCallback(
    ResultFn resultFn,
    ExceptionFn exceptionFn,
    ThriftServerAppAdapter* handler,
    uint32_t streamId,
    folly::EventBase& evb,
    folly::Executor* executor,
    Context&& requestContext) {
  return detail::CallbackPtr<Cb>(new Cb(
      resultFn,
      exceptionFn,
      handler,
      streamId,
      evb,
      executor,
      static_cast<Context&&>(requestContext)));
}

} // namespace apache::thrift::fast_thrift::thrift

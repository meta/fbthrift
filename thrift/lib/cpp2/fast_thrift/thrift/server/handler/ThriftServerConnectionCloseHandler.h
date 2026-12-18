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

#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>

#include <folly/CPortability.h>
#include <folly/CppAttributes.h>
#include <folly/ExceptionWrapper.h>
#include <folly/Portability.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <folly/logging/xlog.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/common/ThriftControlPayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/common/ThriftRequestPayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/common/ThriftResponsePayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Event.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/StreamResponsePayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponsePayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/SetupMessages.h>

namespace apache::thrift::fast_thrift::thrift {

/**
 * ThriftServerConnectionCloseHandler — duplex pipeline handler that owns the
 * in-flight request counter for a thrift server connection and
 * sequences the connection's terminal phase entirely internally.
 *
 * Sits immediately upstream of the tail adapter in the thrift pipeline.
 *
 *   ThriftServerTransportAdapter (head)
 *     → [thrift handlers] → ThriftServerConnectionCloseHandler → tail adapter
 *
 * Owns two deadlines. Owners (ConnectionManager etc.) need only
 * trigger drain and wait for the closeCallback; they do not need to
 * know about either deadline.
 *
 *   drainTimeout — how long to wait for in-flight responses to flush
 *     to the wire after a CloseConnection event. Expiry forces pipeline
 *     deactivation (the socket goes away regardless of stragglers).
 *
 *   reapTimeout — how long to wait for in-flight handler callbacks to
 *     return after the pipeline has been deactivated. Expiry forces a
 *     graceful close: a warning is logged, the connection settles via
 *     ConnectionClosed, and the adapter outlives the pipeline until
 *     stragglers drain (each FastHandlerCallback holds a DestructorGuard
 *     on the adapter). Straggler writes are silently dropped by the
 *     adapter because pipelineActive_ is cleared on ConnectionClosed.
 *
 * State machine:
 *
 *                       CloseConnection event
 *               Open ────────────────► Draining
 *                │                       │  ├── drain timer fires ──┐
 *                │                       │  │                       │
 *                │                       │  └── in-flight == 0      │
 *                │                       ▼      (deactivate)        │
 *                │                     Closed                       │
 *                │                                                  ▼
 *                │   pipeline deactivated externally     ClosedReaping
 *                │   (peer FIN, transport error, drain        │  │
 *                │   timer expiry above)                      │  │
 *                ├──────────────────────────────────────────► │  │
 *                │           in-flight > 0                    │  │
 *                │                                            │  │
 *                │   pipeline deactivated, in-flight == 0     │  │
 *                └──────────────────────────────────────────► │  │
 *                                                             │  │
 *                                              in-flight == 0 │  │ reap
 *                                                             ▼  ▼ timer
 *                                                          Closed   fires
 *                                                                    │
 *                                                                    ▼
 *                                                                  Closed
 *                                                              (forced;
 * stragglers drop writes via the adapter's pipelineActive_ flag)
 *
 * Closed transitions broadcast a ConnectionClosed pipeline event; the
 * tail adapter handles it by firing the user closeCallback. From the
 * owner's perspective the only observable edges are: close triggered
 * (via the broadcast CloseConnection event from the adapter) and
 * closeCallback fires (signaling "safe to drop the connection").
 */
template <typename Context>
class ThriftServerConnectionCloseHandler {
 public:
  // Default deadlines. Both are connection-scoped, intended to be
  // configurable per-service by the pipeline builder; the values here
  // are reasonable fallbacks for unit tests and unconfigured paths.
  static constexpr std::chrono::milliseconds kDefaultDrainTimeout{30'000};
  static constexpr std::chrono::milliseconds kDefaultReapTimeout{60'000};

  ThriftServerConnectionCloseHandler() = default;

  ThriftServerConnectionCloseHandler(
      std::chrono::milliseconds drainTimeout,
      std::chrono::milliseconds reapTimeout) noexcept
      : drainTimeout_(drainTimeout), reapTimeout_(reapTimeout) {}
  using PublishedEvents =
      channel_pipeline::Events<ThriftServerConnectionClosedEvent>;
  using SubscribedEvents = channel_pipeline::Events<
      ThriftServerCloseConnectionEvent,
      ThriftServerRequestCompletedEvent>;

  // HandlerLifecycle
  void handlerAdded(Context& ctx) noexcept
    requires std::same_as<
        typename Context::ExecutionDomainType,
        channel_pipeline::EvbExecutionDomain>
  {
    auto* evb = ctx.executionDomain().getExecutor();
    drainTimer_ = folly::AsyncTimeout::make(*evb, [this, &ctx]() noexcept {
      if (state_ != State::Draining) {
        return;
      }
      // Force-deactivate. The synchronous onPipelineInactive cascade
      // re-enters us, observes Draining→inFlight>0, and arms the reap
      // timer. We don't reschedule the drain timer; leaving it
      // un-armed is correct.
      ctx.deactivate();
    });
    reapTimer_ = folly::AsyncTimeout::make(*evb, [this, &ctx]() noexcept {
      if (state_ != State::ClosedReaping) {
        return;
      }
      // Force-close. ConnectionClosed clears the adapter's
      // pipelineActive_ flag and drops its pipelineGuard_, so the
      // pipeline is free to die. Each in-flight FastHandlerCallback
      // holds a DestructorGuard on the adapter, so the adapter
      // outlives the pipeline until the last straggler is destroyed;
      // their writes hit pipelineActive_==false and are dropped.
      XLOGF(
          WARN,
          "ThriftServerConnectionCloseHandler reap timed out after {}ms "
          "with {} in-flight callback(s) outstanding; forcing close. "
          "Adapter will persist until stragglers drain.",
          reapTimeout_.count(),
          inFlight_);
      transitionToClosed(ctx);
    });
  }

  void handlerRemoved(Context& /*ctx*/) noexcept {
    drainTimer_.reset();
    reapTimer_.reset();
  }

  void onPipelineActive(Context& /*ctx*/) noexcept {}

  // Pipeline deactivation arrives via two paths: (a) external — the
  // transport tore the socket down (peer FIN, transport error) — or
  // (b) internal — our own drain timer fired and called deactivate().
  // Both look identical from here.
  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void onPipelineInactive(
      Context& ctx) noexcept {
    if (state_ == State::Closed) {
      return;
    }
    // If we were Draining, cancel the drain timer — we're past it now.
    // cancelTimeout is safe even if not scheduled.
    drainTimer_->cancelTimeout();
    if (inFlight_ == 0) {
      transitionToClosed(ctx);
      return;
    }
    state_ = State::ClosedReaping;
    reapTimer_->scheduleTimeout(reapTimeout_);
  }

  void onReadReady(Context& /*ctx*/) noexcept {}
  void onWriteReady(Context& /*ctx*/) noexcept {}

  // Inbound: reject if not Open, else count and forward. Both Draining
  // and ClosedReaping reject new work — the former because we've sent
  // CONNECTION_CLOSE, the latter because the socket is already gone.
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    if (state_ != State::Open) [[unlikely]] {
      return channel_pipeline::Result::Error;
    }
    if (isRequestWork(msg.get<ThriftServerRequestMessage>().payload))
        [[likely]] {
      ++inFlight_;
    }
    return ctx.fireRead(std::move(msg));
  }

  // Outbound: every response is paired with a prior inbound request
  // (CONNECTION_CLOSE we emit during drain enters via ctx.fireWrite,
  // which skips our own onWrite). Decrement first, then decide whether
  // to forward. ClosedReaping bails out: the socket is gone, no wire
  // write is possible — but the decrement must still happen so
  // maybeFinalize can drive the transition to Closed. Drop writes that
  // arrive after Closed while the connection owner is still tearing down.
  channel_pipeline::Result onWrite(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    if (state_ == State::Closed) [[unlikely]] {
      return channel_pipeline::Result::Error;
    }
    if (!isRequestWork(msg.get<ThriftServerResponseMessage>().payload))
        [[unlikely]] {
      return ctx.fireWrite(std::move(msg));
    }
    DCHECK_GT(inFlight_, 0u);
    --inFlight_;
    if (state_ == State::ClosedReaping) [[unlikely]] {
      maybeFinalize(ctx);
      return channel_pipeline::Result::Error;
    }
    auto result = ctx.fireWrite(std::move(msg));
    maybeFinalize(ctx);
    return result;
  }

  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  template <channel_pipeline::PipelineEvent E>
    requires std::same_as<E, ThriftServerCloseConnectionEvent>
  void on(
      Context& ctx, const ThriftServerCloseConnectionEvent& event) noexcept {
    if (event.forceClose) {
      if (state_ != State::Closed) {
        transitionToClosed(ctx);
      }
      return;
    }
    handleCloseConnectionEvent(ctx, event);
  }

  template <channel_pipeline::PipelineEvent E>
    requires std::same_as<E, ThriftServerRequestCompletedEvent>
  void on(Context& ctx, const ThriftServerRequestCompletedEvent&) noexcept {
    if (state_ == State::Closed) [[unlikely]] {
      return;
    }
    DCHECK_GT(inFlight_, 0u);
    --inFlight_;
    maybeFinalize(ctx);
  }

  // === Test accessors ===
  bool isDraining() const noexcept { return state_ == State::Draining; }
  bool isReaping() const noexcept { return state_ == State::ClosedReaping; }
  bool isClosed() const noexcept { return state_ == State::Closed; }
  uint32_t inFlight() const noexcept { return inFlight_; }
  std::chrono::milliseconds drainTimeout() const noexcept {
    return drainTimeout_;
  }
  std::chrono::milliseconds reapTimeout() const noexcept {
    return reapTimeout_;
  }

 private:
  // Count only the frames that OPEN a request exchange: REQUEST_RESPONSE and
  // REQUEST_STREAM. Everything else is not request work — connection setup is
  // answered with a connection-level frame (counting it would leave a count no
  // write can retire), and REQUEST_N / CANCEL are established-stream flow
  // control for an exchange already retired at its initial response (the stream
  // itself is owned by the mux, not the in-flight request count). A new
  // request-opening payload must be admitted here.
  static bool isRequestWork(
      const ThriftServerInboundPayloadVariant& payload) noexcept {
    return payload.template is<ThriftServerRequestResponsePayload>() ||
        payload.template is<ThriftRequestStreamPayload>();
  }

  // A request is retired by its INITIAL response: a unary response
  // (ThriftInitialResponsePayload), a unary error (ThriftErrorPayload), or a
  // stream's first response (ThriftStreamInitialResponsePayload). Everything
  // else is not request work — setup responses/rejections are connection-level;
  // ThriftStreamPayload is stream continuation (data chunks and the terminal
  // complete/error), which drain does not wait for (the stream's lifecycle is
  // owned by the mux, matching regular Thrift); ThriftServerStreamOpenPayload
  // is the app->mux message consumed below this handler and never reaches the
  // wire. A new payload that retires a request must be admitted here.
  static bool isRequestWork(
      const ThriftServerOutboundPayloadVariant& payload) noexcept {
    return payload.template is<ThriftInitialResponsePayload>() ||
        payload.template is<ThriftErrorPayload>() ||
        payload.template is<ThriftStreamInitialResponsePayload>();
  }

  enum class State : uint8_t {
    Open,
    Draining,
    ClosedReaping,
    Closed,
  };

  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void handleCloseConnectionEvent(
      Context& ctx, const ThriftServerCloseConnectionEvent& evt) noexcept {
    if (state_ != State::Open) {
      return;
    }
    state_ = State::Draining;
    drainTimer_->scheduleTimeout(drainTimeout_);
    const auto writeResult = ctx.fireWrite(
        channel_pipeline::erase_and_box(
            evt.rejection ? makeSetupRejectionMessage(
                                evt.rejection->code, evt.rejection->reason)
                          : makeConnectionCloseMessage()));
    if (writeResult == channel_pipeline::Result::Error) [[unlikely]] {
      // The client will never learn the connection is going away, so there is
      // nothing to drain for and nothing to reap: close outright. In-flight
      // requests are failed — ConnectionClosed clears the adapter's
      // pipelineActive_ flag, so their responses are dropped there.
      XLOGF(
          WARN,
          "ThriftServerConnectionCloseHandler failed to write the {} frame; "
          "failing {} in-flight request(s) and closing.",
          evt.rejection ? "setup rejection" : "connection close",
          inFlight_);
      transitionToClosed(ctx);
      // We still own the socket — a failed write does not imply a dead
      // transport, so deactivate to make the teardown happen.
      ctx.deactivate();
      return;
    }
    maybeFinalize(ctx);
  }

  void maybeFinalize(Context& ctx) noexcept {
    if (inFlight_ != 0 || state_ == State::Open) [[likely]] {
      return;
    }
    finalize(ctx);
  }

  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void finalize(Context& ctx) noexcept {
    if (state_ == State::Draining) {
      transitionToClosed(ctx);
      // Draining still owns the socket — deactivate now so the
      // transport tears the connection down. ClosedReaping was
      // triggered BY deactivation, so it skips this step.
      ctx.deactivate();
    } else if (state_ == State::ClosedReaping) {
      transitionToClosed(ctx);
    }
  }

  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void transitionToClosed(
      Context& ctx) noexcept {
    state_ = State::Closed;
    drainTimer_->cancelTimeout();
    reapTimer_->cancelTimeout();
    PublishedEvents::template fire<ThriftServerConnectionClosedEvent>(ctx);
  }

  uint32_t inFlight_{0};
  State state_{State::Open};
  std::chrono::milliseconds drainTimeout_{kDefaultDrainTimeout};
  std::chrono::milliseconds reapTimeout_{kDefaultReapTimeout};
  std::unique_ptr<folly::AsyncTimeout> drainTimer_;
  std::unique_ptr<folly::AsyncTimeout> reapTimer_;
};

} // namespace apache::thrift::fast_thrift::thrift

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

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/ExceptionWrapper.h>
#include <folly/Executor.h>
#include <folly/Portability.h>
#include <folly/Synchronized.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/DelayedDestruction.h>
#include <folly/io/async/EventBase.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/util/ThriftServerMethodDispatchTable.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Event.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ServerRequestMetadataPool.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

template <typename T>
class FastHandlerCallback;

/**
 * ThriftServerAppAdapter — base class for generated fast server handlers.
 *
 * The generated <Service>AppAdapter extends this class, inheriting pipeline
 * integration, request dispatch, and the single writeResponse write entry
 * point. Payload construction lives in ResponsePayloads.h — callers build a
 * ThriftServerResponseMessage there, then hand it to writeResponse().
 *
 * Satisfies TailEndpointHandler concept (onRead / onException) and the
 * ThriftAppAdapter concept consumed by ThriftServerCompositeAppAdapter.
 *
 * The adapter holds no terminal-phase state of its own. Close coordination
 * (drain, in-flight reap, deferred closeCallback) is owned by the
 * pipeline-resident ThriftServerConnectionCloseHandler; the adapter just
 * emits the CloseConnection event from close() and fires the user
 * closeCallback in response to the inbound ConnectionClosed event.
 *
 * Lifetime: upper-layer owners must hold the adapter Ptr until
 * closeCallback fires. After that, the adapter may persist independently
 * of the pipeline until in-flight FastHandlerCallbacks drain — each one
 * holds a DestructorGuard on the adapter, so the underlying object stays
 * valid even if the upper-layer Ptr is dropped. Once the pipeline is
 * gone (signaled to the adapter via ConnectionClosed), pipelineActive_
 * is false and straggler writeResponse calls are silently dropped.
 *
 * Threading: when a CPU executor is attached, the generated service path runs
 * off the connection's EventBase. Two refcounts reachable from a request
 * are deliberately non-atomic — this adapter's DelayedDestruction
 * guardCount_, and the ThriftConnContext refcount held via
 * ThriftRequestContext. Both are per-connection, so concurrent requests
 * would contend on them.
 *
 * FastHandlerCallback acquires its guard during a turn on the connection's
 * EventBase. If the callback runs on a CPU executor, it moves the guard and
 * request context with the response back to the EventBase. An abandoned
 * callback is also destroyed on the EventBase. Drain these tasks before
 * stopping the loop and releasing the adapter.
 */
class ThriftServerAppAdapter : public folly::DelayedDestruction {
 public:
  // Canonical owning-pointer alias. Adapters are folly::DelayedDestruction
  // objects, so they can't be deleted with plain delete. Every site that
  // owns an adapter (FastThriftServer's per-connection state, factory
  // returns, composite children) should use this alias.
  using Ptr = std::
      unique_ptr<ThriftServerAppAdapter, folly::DelayedDestruction::Destructor>;

  // Per-method handler signature for SINGLE_REQUEST_SINGLE_RESPONSE RPCs.
  // The dispatcher pre-extracts the components codegen actually needs from
  // the inbound frame so the handler doesn't have to reach back into
  // ThriftServerRequestMessage / ParsedFrame.
  //   streamId       — Rocket stream id; echo into the response so the client
  //                    can match it to the in-flight request.
  //   data           — request payload IOBuf, ready to feed into a protocol
  //                    reader for argument deserialization.
  //   protocol       — wire protocol id (Binary / Compact / ...) for the
  //                    codec.
  //   requestContext — per-request context stamped by
  //                    ThriftServerRequestContextHandler; ownership moves into
  //                    the FastHandlerCallback so it outlives async handlers.
  using RequestResponseProcessFn = void (*)(
      ThriftServerAppAdapter*,
      uint32_t streamId,
      std::unique_ptr<folly::IOBuf> data,
      apache::thrift::ProtocolId protocol,
      ThriftRequestContextPtr requestContext) noexcept;

  ThriftServerAppAdapter() = default;
  explicit ThriftServerAppAdapter(
      std::shared_ptr<const ThriftServerMethodDispatchTable> dispatchTable)
      : dispatchTable_(std::move(dispatchTable)) {}
  ThriftServerAppAdapter(ThriftServerAppAdapter&&) = delete;
  ThriftServerAppAdapter& operator=(ThriftServerAppAdapter&&) = delete;

  void setCloseCallback(std::function<void()> cb);

  template <channel_pipeline::PipelineRefTarget<
      channel_pipeline::EvbExecutionDomain> P>
  void setPipeline(P* pipeline) noexcept {
    DCHECK(pipeline != nullptr);
    setPipeline(channel_pipeline::PipelineRef(*pipeline));
  }

  // Requires a connection EventBase turn or exclusive setup before publication.
  void setPipeline(channel_pipeline::PipelineRef pipeline) noexcept;

  // Attach the executor that generated dispatchers use for request
  // deserialization, method execution, and response serialization. When
  // unset, the service path stays inline on the connection's EventBase.
  //
  // Must be called before the connection starts reading — the executor is
  // read without synchronization on the dispatch path.
  void setCPUExecutor(folly::Executor::KeepAlive<> executor) noexcept {
    cpuExecutor_ = std::move(executor);
  }

  // Drops the pipeline reference and releases the DestructorGuard taken in
  // setPipeline. Must be called before the adapter is destroyed.
  //
  // Requires a connection EventBase turn or exclusive cleanup after the loop
  // and its producers have drained. The EventBase keepalive remains until
  // adapter destruction so callbacks surviving a reap timeout can still
  // return there and observe pipelineActive_ == false.
  void resetPipeline() noexcept;

  channel_pipeline::PipelineRef pipeline() const noexcept { return pipeline_; }

  // === TailEndpointHandler interface ===

  // Unresolved entry point, used when this adapter is the pipeline tail on
  // its own. Resolves the method against the shared immutable dispatch table
  // and invokes its unbound dispatch thunk with this connection's adapter.
  channel_pipeline::Result dispatchRequest(
      channel_pipeline::TypeErasedBox&& msg) noexcept {
    return dispatchRequest(std::move(msg), nullptr);
  }
  channel_pipeline::Result dispatchRequest(
      channel_pipeline::TypeErasedBox&& msg,
      ServerRequestMetadataPool* metadataPool) noexcept;

  template <typename Context>
    requires std::same_as<
        typename Context::ExecutionDomainType,
        channel_pipeline::EvbExecutionDomain>
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    if constexpr (requires {
                    ctx.template state<RequestMetadataPoolBinding>();
                  }) {
      return dispatchRequest(
          std::move(msg),
          ctx.template state<RequestMetadataPoolBinding>().pool);
    } else {
      return dispatchRequest(std::move(msg));
    }
  }

  void onException(folly::exception_wrapper&& e) noexcept;

  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  using PublishedEvents = channel_pipeline::Events<
      ThriftServerCloseConnectionEvent,
      ThriftServerRequestCompletedEvent>;
  using SubscribedEvents =
      channel_pipeline::Events<ThriftServerConnectionClosedEvent>;

  template <channel_pipeline::PipelineEvent E>
    requires std::same_as<E, ThriftServerConnectionClosedEvent>
  void on() noexcept {
    onConnectionClosed();
  }
  void onWriteReady() noexcept {}

  // Write entry point for callers that may be off the EventBase.
  //
  // `adapterGuard` must be a guard the caller already owns — typically the
  // one a FastHandlerCallback took at construction time. It is *moved*, never
  // constructed here: constructing a DestructorGuard bumps this adapter's
  // non-atomic guardCount_, which is only safe on the EventBase, whereas
  // moving one just transfers a pointer. Ownership rides into the hop so the
  // adapter cannot be destroyed before the write runs, and the guard is
  // released on the EventBase.
  //
  // Build the message via the free functions in
  // thrift/server/util/ResponsePayloads.h (makeResponseMessage,
  // makeErrorMessage, makeFrameworkErrorMessage, makeUnknownExceptionMessage,
  // makeSuccessResponseMessage<>, makeDeclaredExceptionMessage<>, ...).
  void writeResponse(
      ThriftServerResponseMessage&& message,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard) noexcept;

  // Synchronous write entry point. The caller already serializes access
  // with the connection's EventBase and keeps the adapter alive.
  void writeResponse(ThriftServerResponseMessage&& message) noexcept;

  // Completes a request after its cancellation token has been observed. No
  // wire response is produced; pipeline bookkeeping is retired by event.
  void acknowledgeCancellation(
      uint32_t streamId,
      ThriftRequestContextPtr requestContext,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard) noexcept;

  // Initiate connection close. Internally fires a
  // ThriftServerCloseConnectionEvent pipeline event; the
  // pipeline-resident ThriftServerConnectionCloseHandler picks it up and runs
  // the terminal state machine (drain timeout → reap → force-close on stuck
  // handler callbacks). The user closeCallback fires when the connection has
  // fully settled. No-op if the pipeline is not yet wired.
  void close() noexcept;

  const std::shared_ptr<const ThriftServerMethodDispatchTable>&
  methodDispatchTable() const noexcept {
    return dispatchTable_;
  }

  bool hasMethod(std::string_view name) const noexcept;

  static FOLLY_ALWAYS_INLINE channel_pipeline::Result dispatchRequestResponse(
      ThriftServerAppAdapter* owner,
      RequestResponseProcessFn method,
      channel_pipeline::TypeErasedBox&& msg,
      ServerRequestMetadataPool* metadataPool) noexcept;

  template <typename Adapter, auto Process>
  static constexpr ThriftServerMethodDispatchTable::Method
  makeRequestResponseMethod(std::string_view name) noexcept {
    return {
        name,
        +[](ThriftServerAppAdapter* owner,
            channel_pipeline::TypeErasedBox&& msg,
            ServerRequestMetadataPool* metadataPool) noexcept {
          return dispatchRequestResponse(
              owner,
              +[](ThriftServerAppAdapter* adapter,
                  uint32_t streamId,
                  std::unique_ptr<folly::IOBuf> data,
                  apache::thrift::ProtocolId protocol,
                  ThriftRequestContextPtr requestContext) noexcept {
                (static_cast<Adapter*>(adapter)->*Process)(
                    streamId,
                    std::move(data),
                    protocol,
                    std::move(requestContext));
              },
              std::move(msg),
              metadataPool);
        }};
  }

 protected:
  void addMethodHandler(
      std::string_view name, RequestResponseProcessFn handler);

  channel_pipeline::FusedWriteLink fusedWrite_;
  channel_pipeline::PipelineRef pipeline_;
  // Keeps pipeline_ alive while pipelineActive_ is true. Released on
  // ConnectionClosed (or in resetPipeline) so the pipeline can die
  // independently of any straggler FastHandlerCallbacks. Straggler
  // writes are gated by pipelineActive_ and never touch pipeline_
  // after release.
  channel_pipeline::PipelineGuard pipelineGuard_;
  // EVB-only. Set true in setPipeline(), cleared on ConnectionClosed
  // (and on adapter destruction via resetPipeline). When false,
  // writeResponseOnEventBase drops without touching pipeline_.
  bool pipelineActive_{false};

  ~ThriftServerAppAdapter() override;

  folly::EventBase* getEventBase() const {
    return executionDomain_ ? executionDomain_->getExecutor() : nullptr;
  }

  // Executor for the generated service path, or null when it should run
  // inline on the EventBase.
  folly::Executor* cpuExecutor() const noexcept { return cpuExecutor_.get(); }

 private:
  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void handleWrongRpcKind(
      uint32_t streamId,
      apache::thrift::RpcKind kind,
      ThriftRequestContextPtr requestContext) noexcept;
  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void handleUnknownMethod(
      uint32_t streamId,
      std::string_view methodName,
      ThriftRequestContextPtr requestContext) noexcept;
  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE void handleMissingPipeline() noexcept;

  void onConnectionClosed() noexcept;

  // Requires a turn on the connection's EventBase, or a caller that
  // serializes access with it.
  void writeResponseOnEventBase(ThriftServerResponseMessage&& message) noexcept;
  void acknowledgeCancellationOnEventBase(
      uint32_t streamId, ThriftRequestContextPtr requestContext) noexcept;

  // Holds the EventBase keep-alive that resetPipeline() leaves in place
  // until adapter destruction.
  std::optional<channel_pipeline::EvbExecutionDomain> executionDomain_;
  // Null unless the server was configured with a CPU executor. Written once
  // at wiring time, read on every dispatch.
  folly::Executor::KeepAlive<> cpuExecutor_{};
  std::shared_ptr<const ThriftServerMethodDispatchTable> dispatchTable_;
  // Compatibility path for hand-written adapters. Generated adapters use a
  // shared immutable table and leave this vector empty.
  std::unique_ptr<std::vector<std::pair<std::string, RequestResponseProcessFn>>>
      localMethods_;
  folly::Synchronized<std::function<void()>> closeCallback_;

  template <typename T>
  friend class FastHandlerCallback;

  // Acquire a non-atomic guard during a turn on the bound EventBase.
  folly::DelayedDestruction::DestructorGuard acquireCallbackGuard(
      folly::EventBase& eventBase) noexcept;

  void fireCloseCallback() noexcept;
};

FOLLY_ALWAYS_INLINE channel_pipeline::Result
ThriftServerAppAdapter::dispatchRequestResponse(
    ThriftServerAppAdapter* owner,
    RequestResponseProcessFn method,
    channel_pipeline::TypeErasedBox&& msg,
    ServerRequestMetadataPool* metadataPool) noexcept {
  auto request = msg.take<ThriftServerRequestMessage>();
  DCHECK(request.streamId != 0) << "Invalid stream ID";
  DCHECK(owner != nullptr);
  DCHECK(method != nullptr);

  // A method dispatches identically whether it opens a unary exchange
  // (REQUEST_RESPONSE) or a server stream (REQUEST_STREAM): the generated
  // process function takes the same (streamId, data, protocol, context) and
  // picks its response shape. Nothing past extraction reads the metadata —
  // method name and headers already moved into the request context — so
  // recycle or release it before invoking method to avoid keeping metadataPool
  // live across the handler call.
  auto& inbound = request.payload;
  apache::thrift::ProtocolId protocol{};
  std::unique_ptr<folly::IOBuf> data;
  if (inbound.is<ThriftServerRequestResponsePayload>()) {
    auto& requestResponse = inbound.get<ThriftServerRequestResponsePayload>();
    DCHECK(requestResponse.metadata != nullptr);
    protocol = requestResponse.metadata->protocol().value_or(0);
    data = std::move(requestResponse.data);
    if (metadataPool != nullptr) {
      metadataPool->give(requestResponse.metadata);
    } else {
      recycleServerRequestMetadata(requestResponse.metadata);
      requestResponse.metadata.reset();
    }
  } else if (inbound.is<ThriftRequestStreamPayload>()) {
    auto& requestStream = inbound.get<ThriftRequestStreamPayload>();
    DCHECK(requestStream.metadata != nullptr);
    protocol = requestStream.metadata->protocol().value_or(0);
    data = std::move(requestStream.data);
    requestStream.metadata.reset();
  } else {
    // Result::Error propagates to TransportHandler, which closes the
    // connection.
    return channel_pipeline::Result::Error;
  }
  method(
      owner,
      request.streamId,
      std::move(data),
      protocol,
      std::move(request.requestContext));
  return channel_pipeline::Result::Success;
}

} // namespace apache::thrift::fast_thrift::thrift

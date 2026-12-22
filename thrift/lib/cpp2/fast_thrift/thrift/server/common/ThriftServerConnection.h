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
#include <utility>
#include <variant>
#include <vector>

#include <glog/logging.h>

#include <folly/io/async/EventBase.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/BufferAllocator.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftInlineAppPipelineAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftServerAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftServerCompositeAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftServerTransportAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Event.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ExtensionStateStore.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftConnContext.h>

namespace apache::thrift::fast_thrift::thrift::server {

/**
 * ThriftServerConnection — full server-side connection state for a single
 * accepted client. Owns both the thrift pipeline and (transitively, via
 * the ThriftServerTransportAdapter) the underlying rocket pipeline and
 * transport.
 *
 *   thrift pipeline:
 *     ThriftServerTransportAdapter → [thrift handlers] → tail adapter
 *   rocket pipeline (owned by ThriftServerTransportAdapter):
 *     TransportHandler → [rocket handlers] → RocketServerAppAdapter
 *
 * The variation in tail shape is hidden inside `tail` as a variant.
 */
struct ThriftServerConnection {
  /**
   * Tail when the pipeline serves a single user adapter directly.
   */
  struct SimpleTail {
    ThriftServerAppAdapter::Ptr adapter;
  };

  /**
   * Tail when the pipeline fans out to a composite that routes by method
   * name to the user adapter plus monitoring/status/debug/metadata
   * children. The composite borrows raw T* into its children, so children
   * must outlive the composite — declaration order (children first) makes
   * this hold automatically since member dtors run in reverse.
   */
  struct CompositeTail {
    std::vector<ThriftServerAppAdapter::Ptr> children;
    ThriftServerCompositeAppAdapter::Ptr adapter;
  };

  class ApplicationPipelineCloseCallback final
      : private folly::EventBase::LoopCallback {
   public:
    explicit ApplicationPipelineCloseCallback(folly::EventBase& evb) noexcept
        : evb_(evb) {}

    ~ApplicationPipelineCloseCallback() override { cancelLoopCallback(); }

    void set(std::function<void()> callback) {
      callback_ = std::move(callback);
      if (!callback_) {
        cancelLoopCallback();
      }
    }

    void schedule() noexcept {
      if (callback_) {
        evb_.runInLoop(this);
      }
    }

   private:
    void runLoopCallback() noexcept override {
      auto callback = std::exchange(callback_, {});
      callback();
    }

    folly::EventBase& evb_;
    std::function<void()> callback_;
  };

  struct ApplicationPipelineTail {
    std::unique_ptr<ApplicationPipelineCloseCallback> closeCallback;
    std::unique_ptr<ThriftInlineAppPipelineAdapter> adapter;
  };

  using Tail = std::variant<
      std::monostate,
      SimpleTail,
      CompositeTail,
      ApplicationPipelineTail>;

  // Tail of the thrift pipeline. `std::monostate` is the empty state used
  // by the dtor to explicitly destroy the active alternative — declaration
  // order is NOT the source of truth for teardown sequencing; see ~dtor.
  Tail tail;

  // Buffer allocator used by the thrift pipeline.
  channel_pipeline::SimpleBufferAllocator thriftAllocator;

  // Per-connection state shared between this connection's extensions. Handlers
  // hold references into it, so it must outlive thriftPipeline — as a value
  // member it is destroyed after the dtor body, which is where the pipeline
  // goes.
  ExtensionStateStore extensionStates;

  // Head of the thrift pipeline. Owns the rocket connection (transport
  // handler, app adapter, rocket pipeline) via its rocketConnection()
  // member.
  std::unique_ptr<ThriftServerTransportAdapter> thriftTransportAdapter;

  // Thrift pipeline. Destroyed first among the owned fields here.
  channel_pipeline::PipelineOwner thriftPipeline;

  // The factory and ThriftServerRequestContextHandler share this context.
  // Custom pipelines can run without a Thrift connection context.
  ThriftConnContextPtr connContext;

  // Begin reading. May synchronously drain pre-received bytes (e.g. the
  // post-StopTLS handoff buffer) and dispatch the first request inline, so
  // callers must complete every piece of accept-time setup
  // (onConnectionAccepted hook, registration in the owning
  // connection-manager map) before calling this.
  void start() noexcept {
    DCHECK(!started_) << "ThriftServerConnection::start called twice";
    started_ = true;
    if (connContext) {
      ThriftServerConnectionAttemptEvent attempt{
          .connContext = *connContext,
          .rejection =
              thriftTransportAdapter->resolvePeerIdentities(*connContext)};
      if (!attempt.rejection) {
        thriftPipeline
            ->bindEvents<
                channel_pipeline::Events<ThriftServerConnectionAttemptEvent>>()
            .fire<ThriftServerConnectionAttemptEvent>(&attempt);
      }
      if (attempt.rejection) [[unlikely]] {
        forceClose();
        thriftTransportAdapter->rocketConnection().disconnect();
        return;
      }
    }
    thriftTransportAdapter->rocketConnection().start();
  }

  // Initiate close. From the owner's perspective this is fire-and-wait:
  // call close(), then wait for the closeCallback to fire before
  // dropping the ThriftServerConnection. Internally we just trigger
  // drain — the pipeline-resident ThriftServerConnectionCloseHandler owns the
  // terminal state machine (drain timeout, reap, LOG(FATAL) on stuck
  // callbacks) and fires ConnectionClosed inbound when settling is
  // complete, which the tail adapter turns into the closeCallback.
  // Must run on the thrift pipeline's EventBase.
  void close() noexcept {
    visitTail([](auto& t) { t.adapter->close(); });
  }

  // Wire a callback fired once when the connection has fully closed
  // (all in-flight handler callbacks have settled or LOG(FATAL)'d).
  // The tail receives ConnectionClosed from the connection close handler.
  void setCloseCallback(std::function<void()> cb) {
    visitTail([&](auto& t) {
      if constexpr (std::is_same_v<
                        std::decay_t<decltype(t)>,
                        ApplicationPipelineTail>) {
        t.closeCallback->set(std::move(cb));
      } else {
        t.adapter->setCloseCallback(std::move(cb));
      }
    });
  }

  // Move-only: the user-defined destructor below would otherwise suppress the
  // implicit moves that factory paths use (e.g., TypeErasedBox::take<T>).
  //
  // Move-assign only onto a connection that holds no pipeline. The defaulted
  // assignment replaces tail, thriftAllocator, extensionStates and
  // thriftTransportAdapter before thriftPipeline. So the old pipeline would
  // end after the adapters that it calls and the state that its handlers use.
  ThriftServerConnection() = default;
  ThriftServerConnection(ThriftServerConnection&&) noexcept = default;
  ThriftServerConnection& operator=(ThriftServerConnection&&) noexcept =
      default;
  ThriftServerConnection(const ThriftServerConnection&) = delete;
  ThriftServerConnection& operator=(const ThriftServerConnection&) = delete;

  // Explicit ordered teardown.
  //
  //   1. Closing the pipeline walks handler nodes and may fire callbacks on
  //      the tail adapter (raw pointer). So the tail must still be alive when
  //      thriftPipeline closes.
  //   2. The head holds a guard on thriftPipeline, and so does a SimpleTail
  //      or CompositeTail adapter (each set in setPipeline). The
  //      ApplicationPipelineTail adapter holds none. Step 1 releases every
  //      guard that the adapters hold. Step 3 then frees the pipeline at
  //      once, unless another guard still holds it or, for a static pipeline
  //      only, a fused dispatch is open on this thread. Such a delayed free
  //      runs no hook, because the pipeline is already closed.
  //
  // Every step is explicit — do NOT rely on member declaration order.
  // Each Ptr/visit is null-tolerant so a moved-from instance's dtor is a
  // no-op (Ptrs/variant are reset by the move).
  ~ThriftServerConnection() {
    // Complete lifecycle notification while every handler and the transport
    // are still alive, including emergency destruction with in-flight work.
    if (thriftPipeline) {
      thriftPipeline->deactivate();
      forceClose();
      if (std::holds_alternative<ApplicationPipelineTail>(tail)) {
        // Outstanding reply guards can prolong pipeline storage. Remove all
        // handlers before destroying the borrowed endpoints.
        thriftPipeline->close();
      }
    }
    // 1. Release the guards that the adapters hold on thriftPipeline
    //    (constraint 2). Monostate is legitimate (moved-from / explicitly
    //    cleared); skip silently rather than DCHECK like the public-API
    //    visitTail.
    std::visit(
        [](auto& t) {
          using T = std::decay_t<decltype(t)>;
          if constexpr (!std::is_same_v<T, std::monostate>) {
            if (t.adapter) {
              t.adapter->resetPipeline();
            }
          }
        },
        tail);
    if (thriftTransportAdapter) {
      thriftTransportAdapter->resetPipeline();
    }
    // 2. Drop intrusive_ptr early so any pipeline-handler co-owning it
    //    sees a single ref and releases cleanly during step 3.
    connContext.reset();
    // 3. Close the thrift pipeline, then destroy it. Both head and tail are
    //    still alive, so any handler-removed callback into them is safe.
    if (thriftPipeline) {
      thriftPipeline->close();
    }
    thriftPipeline.reset();
    // 4. Destroy the tail adapter(s). monostate is the empty state;
    //    assigning it explicitly destroys the active tail.
    tail = std::monostate{};
    // 5. Tear down the transport adapter (which owns the rocket
    //    connection: rocket pipeline, rocket adapter, transport).
    thriftTransportAdapter.reset();
    // 6. thriftAllocator is a value member; it has no .reset() to call.
    //    It destructs at the end of this dtor as part of the implicit
    //    member-destruction phase.
  }

 private:
  void forceClose() noexcept {
    thriftPipeline
        ->bindEvents<
            channel_pipeline::Events<ThriftServerCloseConnectionEvent>>()
        .fire<ThriftServerCloseConnectionEvent>(
            ThriftServerCloseConnectionEvent{
                .rejection = std::nullopt, .forceClose = true});
  }

  // visitTail — std::visit wrapper. monostate is the dtor-only empty
  // state; no public caller should ever observe it.
  template <typename F>
  void visitTail(F&& f) {
    std::visit(
        [&](auto& t) {
          if constexpr (std::is_same_v<
                            std::decay_t<decltype(t)>,
                            std::monostate>) {
            DCHECK(false) << "invalid app adapter";
          } else {
            std::forward<F>(f)(t);
          }
        },
        tail);
  }

  bool started_{false};
};

} // namespace apache::thrift::fast_thrift::thrift::server

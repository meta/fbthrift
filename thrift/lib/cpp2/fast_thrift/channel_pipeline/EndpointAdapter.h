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

#include <type_traits>

#include <folly/ExceptionWrapper.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineFwd.h>

namespace apache::thrift::fast_thrift::channel_pipeline {

// Selects an external adapter in place of a typed pipeline endpoint.
struct NoPipelineEndpoint {};

template <typename H, typename Ctx>
concept EndpointHandlerAddedWithContext = requires(H& h, Ctx& ctx) {
  { h.handlerAdded(ctx) } noexcept -> std::same_as<void>;
};

/**
 * EndpointHandlerLifecycle concept — base lifecycle methods for all endpoint
 * handlers.
 *
 * All endpoint handlers must implement these lifecycle methods:
 * - handlerAdded(): Called when handler is added to the pipeline (build()).
 *   Static tail endpoints may implement handlerAdded(Ctx&) instead.
 * - handlerRemoved(): Called when handler is removed (pipeline destroyed)
 * - onPipelineActive(): Called when pipeline becomes active (connection ready)
 * - onPipelineInactive(): Called when pipeline becomes inactive (closing)
 */
template <typename H, typename AddedContext = void>
concept EndpointHandlerLifecycle =
    (EndpointHandlerAddedWithContext<H, AddedContext> || requires(H& h) {
      { h.handlerAdded() } noexcept -> std::same_as<void>;
    }) && requires(H& h) {
      { h.handlerRemoved() } noexcept -> std::same_as<void>;
      { h.onPipelineActive() } noexcept -> std::same_as<void>;
      { h.onPipelineInactive() } noexcept -> std::same_as<void>;
    };

/**
 * HeadEndpointHandler concept — endpoint at the head of the pipeline.
 *
 * The head receives data via onWrite() and read-ready notifications via
 * onReadReady().
 *
 * Flow: fireWrite() propagates through handlers and arrives at head's
 * onWrite(). When downstream backpressure releases, the pipeline propagates
 * onReadReady() to the head so the transport can resume reads.
 *
 * Required methods:
 * - onWrite(Ctx&, TypeErasedBox&&): Handle data exiting the
 * pipeline
 * - onReadReady(): Handle read-ready notification (resume transport reads)
 * - Plus all EndpointHandlerLifecycle methods
 */
template <typename H, typename Ctx = detail::ContextImpl>
concept HeadEndpointHandler =
    HandlerDomainCompatible<H, Ctx> && EndpointHandlerLifecycle<H> &&
    requires(H h, Ctx& ctx, TypeErasedBox&& msg) {
      { h.onWrite(ctx, std::move(msg)) } noexcept -> std::same_as<Result>;
      { h.onReadReady() } noexcept -> std::same_as<void>;
    };

/**
 * TailEndpointHandler concept — endpoint at the tail of the pipeline.
 *
 * The tail receives data via onRead(), exceptions via onException(), and
 * write-ready notifications via onWriteReady().
 *
 * Flow: fireRead() propagates through handlers and arrives at tail's onRead().
 * When upstream backpressure releases, the pipeline propagates onWriteReady()
 * to the tail so the app can produce more outbound messages.
 *
 * Required methods:
 * - onRead(Ctx&, TypeErasedBox&&): Handle data entering the
 * pipeline
 * - onException(exception_wrapper&&): Handle pipeline exceptions
 * - onWriteReady(): Handle write-ready notification (resume producing writes)
 * - Plus all EndpointHandlerLifecycle methods
 */
template <
    typename T,
    typename Ctx = detail::ContextImpl,
    bool AllowContextOnAdded = false>
concept TailEndpointHandler =
    HandlerDomainCompatible<T, Ctx> &&
    EndpointHandlerLifecycle<
        T,
        std::conditional_t<AllowContextOnAdded, Ctx, void>> &&
    requires(
        T t, Ctx& ctx, TypeErasedBox&& msg, folly::exception_wrapper&& ex) {
      { t.onRead(ctx, std::move(msg)) } noexcept -> std::same_as<Result>;
      { t.onException(std::move(ex)) } noexcept -> std::same_as<void>;
      { t.onWriteReady() } noexcept -> std::same_as<void>;
    };

/**
 * ValidEndpointPair concept — validates head/tail endpoint combination.
 *
 * Each end has an endpoint handler or NoPipelineEndpoint for adapter dispatch.
 */
template <
    typename Head,
    typename Tail,
    typename Ctx = detail::ContextImpl,
    bool AllowTailContextOnAdded = false>
concept ValidEndpointPair = (std::same_as<Head, NoPipelineEndpoint> ||
                             HeadEndpointHandler<Head, Ctx>) &&
    (std::same_as<Tail, NoPipelineEndpoint> ||
     TailEndpointHandler<Tail, Ctx, AllowTailContextOnAdded>);

} // namespace apache::thrift::fast_thrift::channel_pipeline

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

#include <utility>

#include <folly/CPortability.h>
#include <folly/CppAttributes.h>
#include <folly/ExceptionWrapper.h>
#include <folly/io/async/Request.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/event_handler/Cpp2BridgeExtension.h>

#include <folly/lang/Hint.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/MethodMetadata.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftConnContext.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftRequestContext.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/PayloadUtils.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/RequestMetadata.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponsePayloads.h>

namespace apache::thrift::fast_thrift::thrift {

/**
 * ThriftServerRequestContextHandler — duplex pipeline handler that creates a
 * fresh ThriftRequestContext for every inbound request and populates all
 * context fields derived from the connection and request metadata.
 *
 * Outbound it does the closing half: hands the response headers accumulated on
 * that context to the outgoing metadata. The handler that opens the context
 * also drains it, and this is the last point on the write path that still can
 * — everything nearer the wire is serializing.
 *
 * Must sit upstream of any handler that wants to write into the request's
 * context (i.e. between ThriftServerTransportAdapter and any handler that
 * sets fields on ThriftRequestContext). Symmetrically, every handler and
 * extension that contributes a response header must sit downstream of it.
 * A supplied method registry is authoritative: RPCs absent from it are
 * answered before downstream handlers run.
 */
template <typename Context>
class ThriftServerRequestContextHandler {
 public:
  // `requestExtensionLayout` is the server's request-scope slot plan, or null
  // on a server with no extensions.
  explicit ThriftServerRequestContextHandler(
      const ExtensionLayout* FOLLY_NULLABLE requestExtensionLayout) noexcept
      : ThriftServerRequestContextHandler(
            requestExtensionLayout, /*methodMetadata=*/nullptr) {}

  ThriftServerRequestContextHandler(
      const ExtensionLayout* FOLLY_NULLABLE requestExtensionLayout,
      const ThriftServerMethodMetadataRegistry* FOLLY_NULLABLE
          methodMetadata) noexcept
      : requestExtensionLayout_(
            requestExtensionLayout == nullptr ? ExtensionLayout{}
                                              : *requestExtensionLayout),
        methodMetadata_(methodMetadata) {}

  ThriftServerRequestContextHandler(
      const ExtensionLayout* FOLLY_NULLABLE requestExtensionLayout,
      const ThriftServerMethodMetadataRegistry* FOLLY_NULLABLE methodMetadata,
      ThriftConnContextPtr connContext,
      bool enableRequestHeaders,
      const ThriftServerResolvedMethodTable* FOLLY_NULLABLE resolvedMethods =
          nullptr) noexcept
      : requestExtensionLayout_(
            requestExtensionLayout == nullptr ? ExtensionLayout{}
                                              : *requestExtensionLayout),
        methodMetadata_(methodMetadata),
        resolvedMethods_(resolvedMethods),
        connContext_(std::move(connContext)),
        enableRequestHeaders_(enableRequestHeaders) {}

  // HandlerLifecycle
  void handlerAdded(Context& /*ctx*/) noexcept
    requires std::same_as<
        typename Context::ExecutionDomainType,
        channel_pipeline::EvbExecutionDomain>
  {}
  void handlerRemoved(Context& /*ctx*/) noexcept {}

  // InboundHandler
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    auto& request = msg.get<ThriftServerRequestMessage>();
    // The setup message carries no request context and is answered further
    // down; nothing here applies to it. Tested positively: a valueless payload
    // is not a setup message and must still be handled.
    if (request.payload.template is<ThriftConnectionSetupPayload>())
        [[unlikely]] {
      request.payload.template get<ThriftConnectionSetupPayload>()
          .setup->connContext = connContext_.get();
      return ctx.fireRead(std::move(msg));
    }
    // Established-stream control frames are not RPCs. The mux routes them to
    // the original stream, which already owns the one request context/FRC for
    // that RPC; allocating another pair here would be both wrong and hot-path
    // overhead on every credit update.
    if (isStreamControlRequest(request.payload)) [[unlikely]] {
      return ctx.fireRead(std::move(msg));
    }
    // The request's own folly context stays bound for the rest of this hop.
    // The request context adopts it instead of creating and binding one of
    // its own, so the thread switches context once in and once back out.
    folly::LocalRequestContextScopeGuard follyContextScope;
    request.requestContext = makeThriftRequestContext(
        *ctx.executionDomain().getExecutor(),
        folly::RequestContext::saveContextLocal(),
        requestExtensionLayout_);
    request.requestContext->setConnectionContext(connContext_);
    bool unknownMethod = false;
    auto populateRequestMetadata = [&](auto& payload) {
      auto& metadata = payload.metadata;
      if (metadata == nullptr ||
          !isRequestRpcMetadataValid(*metadata, payload.kRpcKind)) {
        return false;
      }
      if (resolvedMethods_ != nullptr) [[likely]] {
        if (const auto* resolved =
                resolvedMethods_->find(metadata->name()->view());
            resolved != nullptr) [[likely]] {
          request.requestContext->setResolvedMethod(resolved);
          unknownMethod =
              methodMetadata_ != nullptr && resolved->methodMetadata == nullptr;
          if (enableRequestHeaders_ && metadata->otherMetadata().has_value()) {
            request.requestContext->setHeaders(
                std::move(*metadata->otherMetadata()));
          }
          return true;
        }
      }
      unknownMethod =
          populateRequestMetadataSlow(*request.requestContext, *metadata);
      return true;
    };
    bool validMetadata = true;
    if (request.payload.template is<ThriftServerRequestResponsePayload>()) {
      validMetadata = populateRequestMetadata(
          request.payload.template get<ThriftServerRequestResponsePayload>());
    } else if (request.payload.template is<ThriftRequestStreamPayload>()) {
      validMetadata = populateRequestMetadata(
          request.payload.template get<ThriftRequestStreamPayload>());
    }
    if (!validMetadata || unknownMethod) [[unlikely]] {
      return rejectRequest(ctx, request, validMetadata);
    }
    return ctx.fireRead(std::move(msg));
  }

  void onReadReady(Context& /*ctx*/) noexcept {}

  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

  void onPipelineActive(Context& /*ctx*/) noexcept {}

  // OutboundHandler
  channel_pipeline::Result onWrite(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    auto& response = msg.template get<ThriftServerResponseMessage>();
    if (response.requestContext == nullptr) {
      attachResponseHeaders(response);
      return ctx.fireWrite(std::move(msg));
    }
    if (folly::RequestContext::try_get() ==
        response.requestContext->getFollyRequestContext().get()) {
      attachResponseHeaders(response);
      return ctx.fireWrite(std::move(msg));
    }
    server::RequestContextScopeGuard guard(response.requestContext.get());
    attachResponseHeaders(response);
    return ctx.fireWrite(std::move(msg));
  }

  void onWriteReady(Context& /*ctx*/) noexcept {}

  void onPipelineInactive(Context& /*ctx*/) noexcept {}

 private:
  // Answers a request whose metadata is invalid or names an unknown method.
  [[FOLLY_ATTR_GNU_COLD]] FOLLY_NOINLINE static channel_pipeline::Result
  rejectRequest(
      Context& ctx,
      ThriftServerRequestMessage& request,
      bool validMetadata) noexcept {
    auto response = validMetadata
        ? makeUnknownMethodMessage(
              request.streamId, request.requestContext->getMethodName())
        : makeFrameworkErrorMessage(
              request.streamId,
              apache::thrift::ResponseRpcErrorCode::REQUEST_PARSING_FAILURE,
              "Invalid metadata object");
    response.requestContext = std::move(request.requestContext);
    return ctx.fireWrite(channel_pipeline::erase_and_box(std::move(response)));
  }

  FOLLY_NOINLINE bool populateRequestMetadataSlow(
      ThriftRequestContext& requestContext,
      apache::thrift::RequestRpcMetadata& metadata) const noexcept {
    const auto methodName = metadata.name()->view();
    const auto* method = methodMetadata_ == nullptr
        ? nullptr
        : methodMetadata_->find(methodName);
    requestContext.setMethodMetadata(method);
    requestContext.setMethodName(std::move(*metadata.name()).str());
    if (enableRequestHeaders_ && metadata.otherMetadata().has_value()) {
      requestContext.setHeaders(std::move(*metadata.otherMetadata()));
    }
    return methodMetadata_ != nullptr && method == nullptr;
  }

  ExtensionLayout requestExtensionLayout_;
  const ThriftServerMethodMetadataRegistry* FOLLY_NULLABLE methodMetadata_{
      nullptr};
  const ThriftServerResolvedMethodTable* FOLLY_NULLABLE resolvedMethods_{
      nullptr};
  ThriftConnContextPtr connContext_;
  bool enableRequestHeaders_{false};
};

} // namespace apache::thrift::fast_thrift::thrift

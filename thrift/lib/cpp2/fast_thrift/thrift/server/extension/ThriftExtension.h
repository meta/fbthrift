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
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <folly/ExceptionWrapper.h>

#include <thrift/lib/cpp2/fast_thrift/thrift/common/ThriftRequestPayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/common/ThriftResponsePayloads.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftRequestContext.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/extension/ThriftConnectionExtension.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/PayloadUtils.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponsePayloads.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

/**
 * Safe, curated view/mutator types and concepts for FastThriftServer
 * extensions.
 *
 * Extensions are the recommended way to hook the request/response path. Rather
 * than a raw channel_pipeline handler (which owns message lifetime and the raw
 * pipeline context), an extension implements exactly one small callback over a
 * restricted view of the request. The framework adapts it into a pipeline
 * handler (see ThriftExtensionPipelineHandler) and enforces the forwarding /
 * rejection contract, so an extension can neither retain, replace, nor manually
 * forward a message.
 *
 * An extension declares the access it needs through its parameter type: take a
 * ThriftRequestView to read, or a ThriftRequestMutator to read and write. The
 * mutator *is* a view, so a read/write extension keeps every read accessor.
 */

/**
 * Outcome of an extension's request callback: proceed with the request, or
 * reject it with a cause.
 *
 * On reject the request is dropped and a protocol-correct error response
 * carrying the cause is emitted back to the client.
 */
class RequestVerdict {
 public:
  static RequestVerdict proceed() noexcept { return RequestVerdict(); }

  static RequestVerdict reject(folly::exception_wrapper cause) noexcept {
    return RequestVerdict(std::move(cause));
  }

  // noexcept despite allocating: constructing Ex can throw bad_alloc, which
  // terminates rather than unwinds. OOM ⇒ terminate is the pipeline-wide
  // contract, not a hazard introduced here.
  template <typename Ex, typename... Args>
  static RequestVerdict reject(Args&&... args) noexcept {
    return RequestVerdict(
        folly::make_exception_wrapper<Ex>(std::forward<Args>(args)...));
  }

  // Reject the request kind with a protocol-level WRONG_RPC_KIND error.
  static RequestVerdict rejectWrongRpcKind() noexcept {
    RequestVerdict verdict;
    verdict.rejection_ = Rejection::WrongRpcKind;
    return verdict;
  }

  /**
   * Serve this request, then stop admitting further ones on the connection
   * until the extension resumes it.
   *
   * Backpressure is expressed here, on the request itself, because this is
   * where the result can still reach the transport: the verdict travels back
   * out of the pipeline as Result::Backpressure and stops the socket being
   * read before the next request arrives. An extension deciding out-of-band
   * instead — off a write completion, say — could not take effect until a
   * request had already been let through.
   *
   * Only honoured for an extension wired for backpressure (one declaring
   * onBackpressureAttached, so it holds a ReadResumer); returning it from any
   * other extension is a programming error and fails a DCHECK, since nothing
   * would ever lift the pause.
   */
  static RequestVerdict backpressure() noexcept {
    RequestVerdict verdict;
    verdict.backpressure_ = true;
    return verdict;
  }

  bool isRejected() const noexcept { return rejection_ != Rejection::None; }

  bool isWrongRpcKind() const noexcept {
    return rejection_ == Rejection::WrongRpcKind;
  }

  bool appliesBackpressure() const noexcept { return backpressure_; }

  // Empty for protocol rejections and accepted requests.
  const folly::exception_wrapper& cause() const& noexcept { return cause_; }
  folly::exception_wrapper&& cause() && noexcept { return std::move(cause_); }

 private:
  enum class Rejection : uint8_t { None, ApplicationError, WrongRpcKind };

  RequestVerdict() = default;
  explicit RequestVerdict(folly::exception_wrapper cause) noexcept
      : cause_(std::move(cause)),
        rejection_(cause_ ? Rejection::ApplicationError : Rejection::None) {}

  folly::exception_wrapper cause_;
  Rejection rejection_{Rejection::None};
  bool backpressure_{false};
};

/**
 * Read-only view of an inbound request. Accessors are lazy over the underlying
 * request metadata and never copy. The view is valid only for the duration of
 * the callback — do not retain it.
 *
 * Base of ThriftRequestMutator. The destructor is non-virtual: views are
 * stack-constructed by the framework adapter and never destroyed through a
 * base pointer.
 */
class ThriftRequestView {
  friend class ThriftRequestMutator;
  friend class server::compatibility::detail::NativeContextAccess;

 public:
  explicit ThriftRequestView(const ThriftServerRequestMessage& request) noexcept
      : request_(request) {}

  ThriftRequestView(const ThriftRequestView&) = delete;
  ThriftRequestView& operator=(const ThriftRequestView&) = delete;
  ThriftRequestView(ThriftRequestView&&) = delete;
  ThriftRequestView& operator=(ThriftRequestView&&) = delete;
  ~ThriftRequestView() = default;

  // Invoked method name, or empty if the request carries no method metadata.
  std::string_view methodName() const noexcept {
    if (request_.requestContext != nullptr &&
        !request_.requestContext->getMethodName().empty()) {
      return request_.requestContext->getMethodName();
    }
    const auto* md = request_.payload.getRequestRpcMetadata();
    if (md != nullptr && md->name().has_value()) {
      return md->name()->view();
    }
    return {};
  }

  std::string_view qualifiedMethodName() const noexcept {
    if (request_.requestContext != nullptr) {
      if (const auto* metadata = request_.requestContext->getMethodMetadata()) {
        return metadata->qualifiedMethodName;
      }
    }
    return methodName();
  }

  bool hasResolvedMethod() const noexcept {
    return request_.requestContext != nullptr &&
        request_.requestContext->getMethodMetadata() != nullptr;
  }

  ThriftConnectionView connection() const noexcept {
    return ThriftConnectionView(
        request_.requestContext == nullptr
            ? nullptr
            : request_.requestContext->getConnectionContext());
  }

  // Taken from the payload variant's discriminator rather than the optional
  // metadata field, so it is always well-defined.
  apache::thrift::RpcKind rpcKind() const noexcept {
    return request_.payload.rpcKind();
  }

  // Protocol the client encoded with. `protocol` is an optional metadata field
  // and the server tolerates its absence, so this reports the same COMPACT
  // default the server itself applies when decoding.
  apache::thrift::ProtocolId protocol() const noexcept {
    const auto* md = request_.payload.getRequestRpcMetadata();
    if (md != nullptr && md->protocol().has_value()) {
      return *md->protocol();
    }
    return apache::thrift::ProtocolId::COMPACT;
  }

  // Size in bytes of the serialized request arguments (0 if absent).
  std::size_t serializedSize() const noexcept {
    if (request_.payload.is<ThriftServerRequestResponsePayload>()) {
      const auto& rr =
          request_.payload.get<ThriftServerRequestResponsePayload>();
      if (rr.data != nullptr) {
        return rr.data->computeChainDataLength();
      }
    }
    return 0;
  }

  // Value of custom request header `key`, or nullptr if absent.
  //
  // The per-request context is the only place headers live. Declaring
  // kUsesHeaders requires the server to populate it with inbound headers;
  // otherwise this reads empty. The lookup is free of temporaries — the
  // context's map is searchable by string_view.
  const std::string* header(std::string_view key) const noexcept {
    return request_.requestContext == nullptr
        ? nullptr
        : request_.requestContext->getHeader(key);
  }

  const std::string* header(
      const folly::F14HashToken& token, std::string_view key) const noexcept {
    return request_.requestContext == nullptr
        ? nullptr
        : request_.requestContext->getHeader(token, key);
  }

  bool hasHeaders() const noexcept {
    return request_.requestContext != nullptr &&
        !request_.requestContext->getHeaders().empty();
  }

  std::optional<std::reference_wrapper<const ThriftRequestContext::HeaderMap>>
  requestHeaders() const noexcept {
    if (request_.requestContext == nullptr) {
      return std::nullopt;
    }
    return std::cref(request_.requestContext->getHeaders());
  }

  // Rocket stream id correlating this request with its response.
  uint32_t streamId() const noexcept { return request_.streamId; }

  const ExtensionSlots* FOLLY_NULLABLE extensionSlots() const noexcept {
    return request_.requestContext == nullptr
        ? nullptr
        : &request_.requestContext->extensionSlots();
  }

  template <class Ext>
  ExtensionSlotHandle<typename Ext::RequestState, InPlaceRequestState<Ext>>
  resolveSlot() const noexcept {
    return request_.requestContext == nullptr
        ? ExtensionSlotHandle<
              typename Ext::RequestState,
              InPlaceRequestState<Ext>>{}
        : request_.requestContext->template resolveSlot<Ext>();
  }

  // State published on this request by another installed extension.
  // `Ext`'s per-request state, or null for responses produced without a
  // per-request context, such as framework and connection-level responses.
  template <class Ext>
  typename Ext::RequestState* tryState() const noexcept {
    return request_.requestContext == nullptr
        ? nullptr
        : request_.requestContext->template tryState<Ext>();
  }

  template <class State, bool InPlace>
  State* tryState(ExtensionSlotHandle<State, InPlace> handle) const noexcept {
    return request_.requestContext == nullptr
        ? nullptr
        : request_.requestContext->tryState(handle);
  }

  template <class Ext>
  typename Ext::ConnState* tryConnectionState() const noexcept {
    const auto* connection = request_.requestContext == nullptr
        ? nullptr
        : request_.requestContext->getConnectionContext();
    return connection == nullptr ? nullptr
                                 : connection->template tryState<Ext>();
  }

  template <class State>
  State* tryConnectionState(
      ExtensionSlotHandle<State, false> handle) const noexcept {
    const auto* connection = request_.requestContext == nullptr
        ? nullptr
        : request_.requestContext->getConnectionContext();
    return connection == nullptr ? nullptr : connection->tryState(handle);
  }

  template <class Ext, class... Args>
  typename Ext::RequestState& emplaceState(Args&&... args) const {
    return request_.requestContext->template emplaceState<Ext>(
        std::forward<Args>(args)...);
  }

  template <class State, bool InPlace, class... Args>
  State& emplaceState(
      ExtensionSlotHandle<State, InPlace> handle, Args&&... args) const {
    return request_.requestContext->emplaceState(
        handle, std::forward<Args>(args)...);
  }

 private:
  const ThriftServerRequestMessage& request_;
};

/**
 * Read/write access to an inbound request: every ThriftRequestView accessor
 * plus header mutation. It intentionally does not expose the raw payload, so an
 * extension cannot swap out or take ownership of the message. Valid only for
 * the duration of the callback.
 */
class ThriftRequestMutator final : public ThriftRequestView {
 public:
  explicit ThriftRequestMutator(ThriftServerRequestMessage& request) noexcept
      : ThriftRequestView(request) {}

  // Set (or overwrite) a custom request header seen by downstream extensions
  // and the service.
  //
  // noexcept despite allocating: extension callbacks are themselves noexcept,
  // so an escaping bad_alloc terminates either way. OOM ⇒ terminate is the
  // pipeline-wide contract, not a hazard introduced here.
  void setHeader(std::string key, std::string value) noexcept {
    request_.requestContext->setHeaderOwned(std::move(key), std::move(value));
  }

  template <class Ext>
  void adoptState(typename Ext::RequestState* state) noexcept {
    request_.requestContext->template adoptState<Ext>(state);
  }

  void setResponseHeader(std::string key, std::string value) noexcept {
    request_.requestContext->mutableResponseHeaders()[std::move(key)] =
        std::move(value);
  }

  std::optional<std::reference_wrapper<ThriftRequestContext::HeaderMap>>
  mutableResponseHeaders() noexcept {
    if (request_.requestContext == nullptr) {
      return std::nullopt;
    }
    return std::ref(request_.requestContext->mutableResponseHeaders());
  }
};

/**
 * Read-only view of an outbound response. Header access is only meaningful for
 * a response that has a per-request context behind it. Responses generated
 * before request-context construction report empty.
 *
 * Base of ThriftResponseMutator; see ThriftRequestView for the non-virtual
 * destructor rationale.
 */
class ThriftResponseView {
  friend class ThriftResponseMutator;
  friend class server::compatibility::detail::NativeContextAccess;

 public:
  explicit ThriftResponseView(
      const ThriftServerResponseMessage& response) noexcept
      : response_(response) {}

  ThriftResponseView(const ThriftResponseView&) = delete;
  ThriftResponseView& operator=(const ThriftResponseView&) = delete;
  ThriftResponseView(ThriftResponseView&&) = delete;
  ThriftResponseView& operator=(ThriftResponseView&&) = delete;
  ~ThriftResponseView() = default;

  bool hasRequestContext() const noexcept {
    return response_.requestContext != nullptr;
  }

  bool isRequestRetiring() const noexcept {
    return isRequestRetiringResponse(response_.payload);
  }

  bool isInitialResponse() const noexcept {
    return response_.payload.is<ThriftInitialResponsePayload>();
  }

  bool isUndeclaredHandlerException() const noexcept {
    return isInitialResponse() &&
        response_.payload.get<ThriftInitialResponsePayload>()
            .isUndeclaredHandlerException;
  }

  // True if this response carries a terminal error frame rather than a normal
  // reply.
  bool isError() const noexcept {
    return response_.payload.is<ThriftErrorPayload>();
  }

  bool isApplicationError() const noexcept {
    return response_.payload.is<ThriftInitialResponsePayload>() &&
        isAppUnknownException(
               response_.payload.get<ThriftInitialResponsePayload>());
  }

  // Serialized application data on an initial reply, excluding metadata and
  // framing. Walks the buffer chain when called; absent data and other payload
  // kinds, including ERROR frames and continuing stream chunks, report zero.
  std::size_t serializedSize() const noexcept {
    const folly::IOBuf* data = nullptr;
    if (response_.payload.is<ThriftInitialResponsePayload>()) {
      data = response_.payload.get<ThriftInitialResponsePayload>().data.get();
    } else if (response_.payload.is<ThriftStreamInitialResponsePayload>()) {
      data = response_.payload.get<ThriftStreamInitialResponsePayload>()
                 .data.get();
    }
    return data == nullptr ? 0 : data->computeChainDataLength();
  }

  // Borrows the initial reply's wire exception metadata for this callback.
  // Named application errors may use a wire name different from the C++ type.
  // ERROR frames and other payload kinds have no typed exception metadata here.
  const apache::thrift::PayloadExceptionMetadataBase* FOLLY_NULLABLE
  exceptionMetadata() const noexcept {
    const apache::thrift::ResponseRpcMetadata* metadata = nullptr;
    if (response_.payload.is<ThriftInitialResponsePayload>()) {
      metadata =
          response_.payload.get<ThriftInitialResponsePayload>().metadata.get();
    } else if (response_.payload.is<ThriftStreamInitialResponsePayload>()) {
      metadata = response_.payload.get<ThriftStreamInitialResponsePayload>()
                     .metadata.get();
    }
    if (metadata == nullptr || !metadata->payloadMetadata().has_value()) {
      return nullptr;
    }
    const auto& payloadMetadata = *metadata->payloadMetadata();
    if (payloadMetadata.getType() !=
        apache::thrift::PayloadMetadata::Type::exceptionMetadata) {
      return nullptr;
    }
    return &*payloadMetadata.exceptionMetadata();
  }

  std::string_view methodName() const noexcept {
    return response_.requestContext == nullptr
        ? std::string_view{}
        : std::string_view(response_.requestContext->getMethodName());
  }

  std::string_view qualifiedMethodName() const noexcept {
    if (response_.requestContext != nullptr) {
      if (const auto* metadata =
              response_.requestContext->getMethodMetadata()) {
        return metadata->qualifiedMethodName;
      }
    }
    return methodName();
  }

  ThriftConnectionView connection() const noexcept {
    return ThriftConnectionView(
        response_.requestContext == nullptr
            ? nullptr
            : response_.requestContext->getConnectionContext());
  }

  // Value of custom response header `key`, or nullptr if absent.
  //
  // Reads the headers the response is going to carry, off the per-request
  // context — the extensions run while the response is still accumulating them
  // and before they are handed to the outgoing metadata.
  const std::string* header(std::string_view key) const noexcept {
    if (response_.requestContext == nullptr) {
      return nullptr;
    }
    return response_.requestContext->getResponseHeader(key);
  }

  const std::string* requestHeader(std::string_view key) const noexcept {
    return response_.requestContext == nullptr
        ? nullptr
        : response_.requestContext->getHeader(key);
  }

  bool hasRequestHeaders() const noexcept {
    return response_.requestContext != nullptr &&
        !response_.requestContext->getHeaders().empty();
  }

  std::optional<std::reference_wrapper<const ThriftRequestContext::HeaderMap>>
  requestHeaders() const noexcept {
    if (response_.requestContext == nullptr) {
      return std::nullopt;
    }
    return std::cref(response_.requestContext->getHeaders());
  }

  const ExtensionSlots* FOLLY_NULLABLE extensionSlots() const noexcept {
    return response_.requestContext == nullptr
        ? nullptr
        : &response_.requestContext->extensionSlots();
  }

  template <class Ext>
  typename Ext::RequestState* tryState() const noexcept {
    return response_.requestContext == nullptr
        ? nullptr
        : response_.requestContext->template tryState<Ext>();
  }

  template <class State, bool InPlace>
  State* tryState(ExtensionSlotHandle<State, InPlace> handle) const noexcept {
    return response_.requestContext == nullptr
        ? nullptr
        : response_.requestContext->tryState(handle);
  }

  template <class Ext>
  typename Ext::ConnState* tryConnectionState() const noexcept {
    const auto* connection = response_.requestContext == nullptr
        ? nullptr
        : response_.requestContext->getConnectionContext();
    return connection == nullptr ? nullptr
                                 : connection->template tryState<Ext>();
  }

  template <class State>
  State* tryConnectionState(
      ExtensionSlotHandle<State, false> handle) const noexcept {
    const auto* connection = response_.requestContext == nullptr
        ? nullptr
        : response_.requestContext->getConnectionContext();
    return connection == nullptr ? nullptr : connection->tryState(handle);
  }

 private:
  const ThriftServerResponseMessage& response_;
};

/**
 * Read/write access to an outbound response: every ThriftResponseView accessor
 * plus header mutation on the normal reply. Valid only for the duration of the
 * callback.
 */
class ThriftResponseMutator final : public ThriftResponseView {
 public:
  explicit ThriftResponseMutator(ThriftServerResponseMessage& response) noexcept
      : ThriftResponseView(response) {}

  // Set (or overwrite) a custom response header, on the same context the
  // service handler writes its own to. Dropped for a response with no
  // per-request context, and for a Rocket ERROR frame, which has no metadata to
  // carry headers on. See ThriftRequestMutator::setHeader for the noexcept
  // rationale.
  void setHeader(std::string key, std::string value) noexcept {
    if (response_.requestContext == nullptr) {
      return;
    }
    response_.requestContext->setResponseHeaderOwned(
        std::move(key), std::move(value));
  }
};

// === Concepts ===
//
// An extension declares the access it needs by parameter type: a const view for
// read-only, a mutator for read/write. Because the mutator derives from the
// view, a view-taking callback also accepts a mutator; the adapter resolves
// this by testing the view form first, so each extension is handed exactly the
// access its signature asks for. Declaring both forms is redundant — the view
// form wins and the mutator overload is never called.

template <typename H>
concept HasRequestViewCallback = requires(H& h, const ThriftRequestView& v) {
  { h.onRequest(v) } noexcept -> std::same_as<RequestVerdict>;
};

template <typename H>
concept HasRequestMutatorCallback = requires(H& h, ThriftRequestMutator& m) {
  { h.onRequest(m) } noexcept -> std::same_as<RequestVerdict>;
};

template <typename H>
concept ThriftExtensionHandler =
    HasRequestViewCallback<H> || HasRequestMutatorCallback<H>;

// Optional response-side callbacks. The response path is not a rejection point,
// so these return void.

template <typename H>
concept HasResponseViewCallback = requires(H& h, const ThriftResponseView& v) {
  { h.onResponse(v) } noexcept -> std::same_as<void>;
};

template <typename H>
concept HasResponseMutatorCallback = requires(H& h, ThriftResponseMutator& m) {
  { h.onResponse(m) } noexcept -> std::same_as<void>;
};

template <typename H>
concept HasResponseCallback =
    HasResponseViewCallback<H> || HasResponseMutatorCallback<H>;

/**
 * True iff H reads or writes request/response headers, by declaring
 *
 *   static constexpr bool kUsesHeaders = true;
 *
 * Headers live only on the per-request context. FastThriftServer::addModule
 * refuses a module carrying such an extension unless enableRequestHeaders is
 * set, so a misconfigured server fails at startup rather than handing the
 * extension silently empty headers.
 */
template <typename H>
concept UsesHeaders = requires {
  { H::kUsesHeaders } -> std::convertible_to<bool>;
} && H::kUsesHeaders;

/**
 * True iff H shares per-connection state with its peer extensions, by defining
 *
 *   using ConnState = SomeType;
 *
 * The adapter then resolves the connection's `ConnState` from the
 * ExtensionStateStore and passes it as H's first constructor argument, ahead of
 * the arguments given to addThriftExtension. Extensions naming the same type
 * share one object per connection; an extension that declares none is
 * constructed from its own arguments alone.
 *
 * The state is default-constructed — whichever extension names it first brings
 * it into being, so no one extension's arguments could construct it. A
 * ConnState that is not default-constructible is a compile error.
 */
template <typename H>
concept HasConnState = requires { typename H::ConnState; };

template <typename H>
concept HasRequestState = requires { typename H::RequestState; };

} // namespace apache::thrift::fast_thrift::thrift

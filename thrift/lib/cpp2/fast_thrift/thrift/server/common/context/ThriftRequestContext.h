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

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <folly/CancellationToken.h>
#include <folly/container/F14Map.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/Request.h>

#include <folly/CppAttributes.h>

#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/MethodMetadata.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ExtensionSlots.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ThriftConnContext.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

// Pre-resolved server-level method entry shared by every connection so
// ThriftServerRequestContextHandler performs a single F14ValueMap lookup per
// RPC (1 cache-line load returning method metadata, owned method name pointer,
// and composite routing entry with zero second map lookup and zero per-RPC
// std::string heap allocation).
struct ThriftServerResolvedMethod {
  const ThriftServerMethodMetadata* methodMetadata{nullptr};
  const void* compositeRoute{nullptr};
  const void* compositeRouteTable{nullptr};
  const std::string* methodNameOwned{nullptr};
};

class ThriftServerResolvedMethodTable {
 public:
  void reserve(std::size_t n) { routes_.reserve(n); }

  void add(
      std::string_view methodName,
      const ThriftServerMethodMetadata* methodMetadata,
      const void* compositeRoute,
      const void* compositeRouteTable) {
    if (routes_.contains(methodName)) {
      return;
    }
    const std::string& owned = keyStorage_.emplace_back(methodName);
    routes_.emplace(
        std::string_view{owned},
        ThriftServerResolvedMethod{
            .methodMetadata = methodMetadata,
            .compositeRoute = compositeRoute,
            .compositeRouteTable = compositeRouteTable,
            .methodNameOwned = &owned,
        });
  }

  FOLLY_ALWAYS_INLINE const ThriftServerResolvedMethod* find(
      std::string_view methodName) const noexcept {
    const auto it = routes_.find(methodName);
    return it == routes_.end() ? nullptr : &it->second;
  }

  bool empty() const noexcept { return routes_.empty(); }

 private:
  // std::deque keeps element addresses stable across pushes so string_view
  // keys and methodNameOwned pointers remain valid for the table's lifetime.
  std::deque<std::string> keyStorage_;
  folly::F14ValueMap<std::string_view, ThriftServerResolvedMethod> routes_;
};

// Per-request context. Lives for the duration of one in-flight RPC.
//
// Construction also creates the request's folly::RequestContext. The first
// pipeline handler that needs request state creates this object; subsequent
// handlers populate its fields as the request traverses the chain.
class ThriftRequestContext {
 public:
  struct Deleter {
    void operator()(ThriftRequestContext* context) const noexcept {
      auto* evb = context->eventBase_;
      if (evb == nullptr || context->thread_ == std::this_thread::get_id()) {
        destroy(context);
      } else {
        evb->runInEventBaseThread(
            [context, keepAlive = folly::getKeepAliveToken(evb)] {
              destroy(context);
            });
      }
    }
  };

  // Same type as RequestRpcMetadata.otherMetadata, so headers move in with no
  // copy. F14's default hasher/equal are transparent, enabling find() by
  // string_view without building a std::string.
  using HeaderMap = folly::F14NodeMap<std::string, std::string>;

  explicit ThriftRequestContext(folly::EventBase* eventBase = nullptr)
      : eventBase_(eventBase) {
    folly::LocalRequestContextScopeGuard guard;
    follyRequestContext_ = folly::RequestContext::saveContextLocal();
  }

  // Adopts a folly context its creator has already bound, so creating the
  // request context does not switch the thread's context in and back out.
  ThriftRequestContext(
      folly::EventBase* eventBase,
      folly::RequestContextHandle follyRequestContext) noexcept
      : follyRequestContext_(std::move(follyRequestContext)),
        eventBase_(eventBase) {}

  ~ThriftRequestContext() {
    if (!extensionSlots_.hasDestroyableState()) {
      return;
    }
    destroyOwnedExtensions();
  }

  // The local Folly pin and borrowed extension state must be destroyed on
  // their creating thread, including cleanup after the EventBase stops.
  bool canDestroyOnCurrentThread() const noexcept {
    return thread_ == std::this_thread::get_id();
  }

  ThriftRequestContext(const ThriftRequestContext&) = delete;
  ThriftRequestContext& operator=(const ThriftRequestContext&) = delete;
  // Extension storage hands out interior pointers, so a context stays where it
  // was built.
  ThriftRequestContext(ThriftRequestContext&&) = delete;
  ThriftRequestContext& operator=(ThriftRequestContext&&) = delete;

  void setConnectionContext(ThriftConnContextPtr ctx) noexcept {
    connContext_ = std::move(ctx);
  }

  ThriftConnContext* getConnectionContext() const noexcept {
    return connContext_.get();
  }

  const folly::RequestContextHandle& getFollyRequestContext() const noexcept {
    return follyRequestContext_;
  }

  void enableCancellation() {
    if (!cancellationSource_.canBeCancelled()) {
      cancellationSource_ = folly::CancellationSource{};
    }
  }

  bool isCancellationEnabled() const noexcept {
    return cancellationSource_.canBeCancelled();
  }

  folly::CancellationToken getCancellationToken() const noexcept {
    return cancellationSource_.getToken();
  }

  folly::CancellationSource getCancellationSource() const noexcept {
    return cancellationSource_;
  }

  // EventBase-only lifecycle transitions. The token itself may be observed
  // from any handler thread.
  bool requestCancellation() noexcept {
    if (!cancellationSource_.canBeCancelled()) {
      return false;
    }
    if (completionState_ == CompletionState::Completed) {
      return false;
    }
    if (completionState_ == CompletionState::Active) {
      completionState_ = CompletionState::CancellationRequested;
      // A callback may synchronously complete the request and destroy this
      // context. Keep the shared cancellation state alive independently until
      // notification has fully unwound.
      auto source = cancellationSource_;
      return !source.requestCancellation();
    }
    return false;
  }

  bool tryComplete() noexcept {
    if (completionState_ == CompletionState::Completed) {
      return false;
    }
    completionState_ = CompletionState::Completed;
    return true;
  }

  bool isCancellationRequested() const noexcept {
    return cancellationSource_.isCancellationRequested();
  }

  // Invoked method name (RequestRpcMetadata.name), stamped by
  // ThriftServerRequestContextHandler. Empty when the request carried no
  // method metadata.
  void setMethodName(std::string methodName) noexcept {
    methodName_ = std::move(methodName);
    hasExplicitMethodName_ = true;
  }

  const std::string& getMethodName() const noexcept {
    if (!hasExplicitMethodName_ && resolvedMethod_ != nullptr &&
        resolvedMethod_->methodNameOwned != nullptr) {
      return *resolvedMethod_->methodNameOwned;
    }
    return methodName_;
  }

  void setMethodMetadata(
      const ThriftServerMethodMetadata* FOLLY_NULLABLE metadata) noexcept {
    methodMetadata_ = metadata;
  }

  const ThriftServerMethodMetadata* FOLLY_NULLABLE
  getMethodMetadata() const noexcept {
    return methodMetadata_;
  }

  void setResolvedMethod(
      const ThriftServerResolvedMethod* FOLLY_NULLABLE resolved) noexcept {
    resolvedMethod_ = resolved;
    methodMetadata_ = resolved != nullptr ? resolved->methodMetadata : nullptr;
  }

  const void* FOLLY_NULLABLE
  getCompositeRoute(const void* routeTable) const noexcept {
    if (resolvedMethod_ != nullptr &&
        resolvedMethod_->compositeRouteTable == routeTable) {
      return resolvedMethod_->compositeRoute;
    }
    return nullptr;
  }

  // Inbound custom request headers (RequestRpcMetadata.otherMetadata), moved
  // into the request context when request headers are enabled. Empty otherwise.
  void setHeaders(HeaderMap headers) noexcept { headers_ = std::move(headers); }

  // Adds to (or overwrites) a single inbound header. Used by extensions
  // injecting a header for the service to read; the bulk setter above is the
  // one the headers handler uses to move the client's map in wholesale.
  void setHeader(std::string key, std::string value) {
    setHeaderOwned(std::move(key), std::move(value));
  }

  const HeaderMap& getHeaders() const noexcept { return headers_; }

  // Precomputes an F14 hash token for repeated lookups of a constant header
  // key.
  static folly::F14HashToken prehashHeaderKey(std::string_view key) noexcept {
    static const HeaderMap empty;
    return empty.prehash(key);
  }

  // Returns a pointer to the header value for `key`, or nullptr if absent.
  const std::string* getHeader(std::string_view key) const noexcept {
    auto it = headers_.find(key);
    return it == headers_.end() ? nullptr : &it->second;
  }

  const std::string* getHeader(
      const folly::F14HashToken& token, std::string_view key) const noexcept {
    auto it = headers_.find(token, key);
    return it == headers_.end() ? nullptr : &it->second;
  }

  // Custom headers to send back on this request's response, set by the service
  // handler. Kept separate from the inbound headers above: the two directions
  // are independent, and echoing what the client sent is never the intent.
  //
  // The map is the same type as ResponseRpcMetadata.otherMetadata, so it moves
  // onto the outgoing metadata with no copy or rehash.
  //
  // Only unary and stream initial responses carry metadata to put these on. A
  // request answered by a rocket ERROR frame, or by a setup rejection, has
  // nowhere on the wire for them and drops them.
  void setResponseHeader(std::string key, std::string value) {
    setResponseHeaderOwned(std::move(key), std::move(value));
  }

  HeaderMap& mutableResponseHeaders() noexcept { return writeHeaders_; }

  // Only reports what is still on the context. Once the response has been
  // handed its headers this reads empty, so it answers "what will this
  // response carry", not "what did it carry".
  const std::string* getResponseHeader(std::string_view key) const noexcept {
    auto it = writeHeaders_.find(key);
    return it == writeHeaders_.end() ? nullptr : &it->second;
  }

  bool hasResponseHeaders() const noexcept { return !writeHeaders_.empty(); }

  // Hands the accumulated headers to the response being built, leaving the
  // context with none. Called once per response, on the write path.
  HeaderMap extractResponseHeaders() noexcept {
    return std::exchange(writeHeaders_, {});
  }

  // Checksum algorithm the response must echo, captured from the inbound
  // request's checksum by ThriftServerChecksumHandler. NONE when the request
  // carried no checksum, so the response is left unchecksummed.
  void setChecksumAlgorithm(
      apache::thrift::ChecksumAlgorithm algorithm) noexcept {
    checksumAlgorithm_ = algorithm;
  }

  apache::thrift::ChecksumAlgorithm getChecksumAlgorithm() const noexcept {
    return checksumAlgorithm_;
  }

  void setResponseCompressionConfig(apache::thrift::CompressionConfig config) {
    if (responseCompressionConfig_) {
      *responseCompressionConfig_ = std::move(config);
    } else {
      responseCompressionConfig_ =
          std::make_unique<apache::thrift::CompressionConfig>(
              std::move(config));
    }
  }

  const apache::thrift::CompressionConfig* getResponseCompressionConfig()
      const noexcept {
    return responseCompressionConfig_.get();
  }

  // Builds this request's extension storage from the server's request-scope
  // layout. Called once, by whoever creates the context, before any handler
  // sees it.
  void installExtensions(const ExtensionLayout& layout) {
    extensionSlots_.install(layout);
  }

  const ExtensionSlots& extensionSlots() const noexcept {
    return extensionSlots_;
  }

  // Builds the request context and its extension slots in one allocation,
  // sized from `layout` before anything is constructed.
  static std::unique_ptr<ThriftRequestContext, Deleter> create(
      folly::EventBase& eventBase,
      folly::RequestContextHandle follyRequestContext,
      const ExtensionLayout& layout) {
    void* memory = ::operator new(allocationBytes(layout.storageBytes()));
    auto* context = ::new (memory)
        ThriftRequestContext(&eventBase, std::move(follyRequestContext));
    context->extensionSlots_.install(
        layout, static_cast<std::byte*>(memory) + storageOffset());
    return std::unique_ptr<ThriftRequestContext, Deleter>(context);
  }

  // A context built by `create` is larger than the class, so a
  // delete-expression frees without a size; `Deleter` frees with the exact one.
  static void operator delete(void* context) noexcept {
    ::operator delete(context);
  }

  template <class Ext>
  ExtensionSlotHandle<typename Ext::RequestState, InPlaceRequestState<Ext>>
  resolveSlot() const noexcept {
    return extensionSlots_
        .template resolve<typename Ext::RequestState, InPlaceRequestState<Ext>>(
            Ext::kId);
  }

  // `Ext`'s per-request state, or null when `Ext` is not installed on this
  // server. An extension that declares no `RequestState` does not compile here,
  // so asking for a scope an extension does not have is caught at build time
  // rather than read as absent.
  template <class Ext>
  typename Ext::RequestState* FOLLY_NULLABLE tryState() const noexcept {
    if constexpr (InPlaceRequestState<Ext>) {
      return extensionSlots_.find<typename Ext::RequestState>(Ext::kId);
    } else {
      return extensionSlots_.findPointer<typename Ext::RequestState>(Ext::kId);
    }
  }

  template <class State, bool InPlace>
  State* FOLLY_NULLABLE
  tryState(ExtensionSlotHandle<State, InPlace> handle) const noexcept {
    return extensionSlots_.find(handle);
  }

  // Publishes `Ext`'s state on this context. Non-owning: the extension keeps
  // it alive while the context can reach it, and clears the slot when it does
  // not.
  template <class Ext>
  void setState(typename Ext::RequestState* FOLLY_NULLABLE state) noexcept {
    extensionSlots_.set(Ext::kId, state);
  }

  template <class State>
  void setState(
      ExtensionSlotHandle<State, false> handle,
      State* FOLLY_NULLABLE state) noexcept {
    extensionSlots_.set(handle, state);
  }

  template <class Ext>
  void adoptState(typename Ext::RequestState* state) noexcept {
    static_assert(
        !InPlaceRequestState<Ext>,
        "request state held in place is emplaced, not adopted");
    extensionSlots_.adopt(Ext::kId, state);
  }

  template <class State>
  void adoptState(
      ExtensionSlotHandle<State, false> handle, State* state) noexcept {
    extensionSlots_.adopt(handle, state);
  }

  template <class Ext>
  void clearOwnedState() noexcept {
    extensionSlots_.clearOwned(Ext::kId);
  }

  template <class State, bool InPlace>
  void clearOwnedState(ExtensionSlotHandle<State, InPlace> handle) noexcept {
    extensionSlots_.clearOwned(handle);
  }

  // Constructs `Ext`'s state in this context, which owns and destroys it.
  // Unlike `setState`, the extension does not manage the state's lifetime.
  template <class Ext, class... Args>
  typename Ext::RequestState& emplaceState(Args&&... args) {
    if constexpr (InPlaceRequestState<Ext>) {
      return extensionSlots_
          .template emplaceInPlace<typename Ext::RequestState>(
              Ext::kId, std::forward<Args>(args)...);
    } else {
      return extensionSlots_.template emplaceOnHeap<typename Ext::RequestState>(
          Ext::kId, std::forward<Args>(args)...);
    }
  }

  template <class State, bool InPlace, class... Args>
  State& emplaceState(
      ExtensionSlotHandle<State, InPlace> handle, Args&&... args) {
    return extensionSlots_.emplace(handle, std::forward<Args>(args)...);
  }

 private:
  friend class ThriftRequestMutator;
  friend class ThriftResponseMutator;

  FOLLY_NOINLINE void destroyOwnedExtensions() noexcept {
    auto* const requestContext = follyRequestContext_.get();
    const bool needGuard = folly::RequestContext::try_get() != requestContext;
    std::optional<folly::BorrowedRequestContextScopeGuard> guard;
    if (needGuard) {
      guard.emplace(follyRequestContext_);
    }
    auto restoreIfChanged = [&]() noexcept {
      if (folly::RequestContext::try_get() != requestContext) [[unlikely]] {
        folly::RequestContext::setContext(follyRequestContext_.capture());
      }
    };
    extensionSlots_.clearAllOwned(restoreIfChanged);
    if (!needGuard) {
      restoreIfChanged();
    }
  }

  // Extension storage follows the context, aligned for any state held in place.
  static constexpr std::size_t storageOffset() noexcept {
    constexpr std::size_t kAlign = __STDCPP_DEFAULT_NEW_ALIGNMENT__;
    return (sizeof(ThriftRequestContext) + kAlign - 1) / kAlign * kAlign;
  }

  static constexpr std::size_t allocationBytes(std::size_t storage) noexcept {
    return storage == 0 ? sizeof(ThriftRequestContext)
                        : storageOffset() + storage;
  }

  static void destroy(ThriftRequestContext* context) noexcept {
    const std::size_t bytes =
        allocationBytes(context->extensionSlots_.borrowedStorageBytes());
    context->~ThriftRequestContext();
    ::operator delete(context, bytes);
  }

  void setHeaderOwned(std::string&& key, std::string&& value) {
    headers_[std::move(key)] = std::move(value);
  }

  void setResponseHeaderOwned(std::string&& key, std::string&& value) {
    writeHeaders_[std::move(key)] = std::move(value);
  }

  enum class CompletionState : uint8_t {
    Active,
    CancellationRequested,
    Completed,
  };

  // Declared before extension storage so request-owned extension state is
  // destroyed before the ambient data it may reference.
  folly::RequestContextHandle follyRequestContext_;
  folly::EventBase* eventBase_;
  const std::thread::id thread_ = std::this_thread::get_id();
  ThriftConnContextPtr connContext_;
  folly::CancellationSource cancellationSource_{
      folly::CancellationSource::invalid()};
  std::string methodName_;
  const ThriftServerMethodMetadata* methodMetadata_{nullptr};
  const ThriftServerResolvedMethod* resolvedMethod_{nullptr};
  HeaderMap headers_;
  HeaderMap writeHeaders_;
  apache::thrift::ChecksumAlgorithm checksumAlgorithm_{
      apache::thrift::ChecksumAlgorithm::NONE};
  CompletionState completionState_{CompletionState::Active};
  bool hasExplicitMethodName_{false};
  ExtensionSlots extensionSlots_;
  // Allocated lazily: most requests do not carry a per-request response
  // compression override, and storing CompressionConfig inline adds 72 bytes
  // plus destructor overhead to every request context.
  std::unique_ptr<apache::thrift::CompressionConfig> responseCompressionConfig_;
};

using ThriftRequestContextPtr =
    std::unique_ptr<ThriftRequestContext, ThriftRequestContext::Deleter>;

inline ThriftRequestContextPtr makeThriftRequestContext(folly::EventBase& evb) {
  return ThriftRequestContextPtr(new ThriftRequestContext(&evb));
}

inline ThriftRequestContextPtr makeThriftRequestContext(
    folly::EventBase& evb, folly::RequestContextHandle follyRequestContext) {
  return ThriftRequestContextPtr(
      new ThriftRequestContext(&evb, std::move(follyRequestContext)));
}

inline ThriftRequestContextPtr makeThriftRequestContext(
    folly::EventBase& evb,
    folly::RequestContextHandle follyRequestContext,
    const ExtensionLayout& layout) {
  return ThriftRequestContext::create(
      evb, std::move(follyRequestContext), layout);
}

static_assert(alignof(ThriftRequestContext) >= alignof(void*));

} // namespace apache::thrift::fast_thrift::thrift

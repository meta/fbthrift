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

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <folly/SocketAddress.h>
#include <folly/io/async/AsyncTransport.h>
#include <folly/io/async/AsyncTransportCertificate.h>
#include <folly/io/async/ssl/OpenSSLTransportCertificate.h>
#include <folly/io/async/ssl/OpenSSLUtils.h>

#include <folly/CppAttributes.h>

#include <thrift/lib/cpp2/fast_thrift/rocket/common/TypeErasedPtr.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ReadBackpressureArbiter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/CachedEkmExtension.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/context/ExtensionSlots.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

// Per-connection context. Lives for the duration of one accepted connection.
//
// Refcount is non-atomic (boost::thread_unsafe_counter), which avoids an
// atomic op every time the context is shared into a per-request handle. The
// invariant that makes this sound is that every increment and decrement
// happens on the connection's EventBase.
//
// That is not automatic once user handlers run on a CPU pool. It holds
// because the only reference outside the pipeline lives in
// ThriftRequestContext, which is owned by FastHandlerCallback, and the
// callback defers its own destruction to the EventBase. On completion,
// ownership moves into the response and writeResponse returns it to the
// EventBase before destruction. Moving a context never touches the refcount,
// so building a response off-EventBase stays safe.
//
// Handler code must therefore not copy a ThriftConnContextPtr to this object
// off the EventBase. getConnectionContext() hands back a raw pointer
// precisely so the safe usage is the obvious one.
class ThriftConnContext : public boost::intrusive_ref_counter<
                              ThriftConnContext,
                              boost::thread_unsafe_counter> {
 public:
  using PeerIdentitiesPtr = std::unique_ptr<void, void (*)(void*)>;

  ThriftConnContext() = default;

  ThriftConnContext(const ThriftConnContext&) = delete;
  ThriftConnContext& operator=(const ThriftConnContext&) = delete;
  ThriftConnContext(ThriftConnContext&&) = delete;
  ThriftConnContext& operator=(ThriftConnContext&&) = delete;

  // Peer address of the accepted socket. May be empty.
  const folly::SocketAddress& getPeerAddress() const noexcept {
    return peerAddress_;
  }

  // Negotiated TLS protocol ("TLS1.3", ...). Empty on plaintext.
  std::string_view getSecurityProtocol() const noexcept {
    return securityProtocol_;
  }

  // Peer's TLS leaf certificate, or null if none.
  const folly::AsyncTransportCertificate* getPeerCertificate() const noexcept {
    return peerCertificate_.get();
  }

  // Live certificate reads require the connection's EventBase and may throw.
  const folly::AsyncTransportCertificate* FOLLY_NULLABLE
  getTransportPeerCertificate() const {
    return transport_ ? transport_->getPeerCertificate() : nullptr;
  }

  // Borrowed cached X509, or null. Survives transport removal; valid until
  // setPeerCertificate() replaces it or this context is destroyed.
  const X509* FOLLY_NULLABLE getCachedPeerCertificate() const noexcept {
    return cachedPeerCertificate_.get();
  }

  // Reads the live transport on the connection's EventBase and may throw.
  // Empty when the transport or an OpenSSL certificate is absent.
  std::string getPeerCommonName() const {
    if (!transport_) {
      return "";
    }
    const auto* certificate =
        dynamic_cast<const folly::OpenSSLTransportCertificate*>(
            transport_->getPeerCertificate());
    if (certificate == nullptr) {
      return "";
    }
    return folly::ssl::OpenSSLUtils::getCommonName(
        certificate->getX509().get());
  }

  bool peerCertReceived() const noexcept { return peerCertificate_ != nullptr; }

  // The connection's transport. Non-owning, and valid only while the
  // connection is open — the transport outlives this context, but neither
  // outlives the connection, so nothing may retain it.
  //
  // EventBase-affine: only touch it from the connection's own EventBase, which
  // rules out a service that has been handed off to a CPU executor. Prefer the
  // snapshotted peer certificate above, which is safe from anywhere and, after
  // a StopTLS downgrade, is the only thing that still knows what the peer
  // proved — by then this reports a plaintext socket.
  const folly::AsyncTransport* getTransport() const noexcept {
    return transport_;
  }

  std::unique_ptr<folly::IOBuf> getCachedEkm(
      folly::StringPiece label, uint16_t length) const {
    const auto* cache = tryState<CachedEkmExtension>();
    if (cache != nullptr) {
      for (const auto& ekm : *cache) {
        if (ekm.label == label && ekm.length == length) {
          return ekm.buf != nullptr ? ekm.buf->clone() : nullptr;
        }
      }
    }
    return nullptr;
  }

  // Opaque per-connection slot. The deleter runs at connection close.
  //
  // There is one, so it has one owner. Anything shared between handlers, or
  // published from a handler to the service, belongs in the connection's
  // ExtensionStateStore instead — that is keyed by type and so cannot be
  // claimed twice.
  void setUserData(rocket::TypeErasedPtr userData) noexcept {
    userData_ = std::move(userData);
  }
  void* getUserData() const noexcept { return userData_.get(); }

  // Points this context at the peer's resolved identities, in the opaque form
  // the security layer hands them out in. Non-owning: the identities live on
  // the context that resolved them.
  void setPeerIdentities(void* FOLLY_NULLABLE identities) noexcept {
    peerIdentities_ = identities;
  }

  void adoptPeerIdentities(PeerIdentitiesPtr identities) noexcept {
    ownedPeerIdentities_.emplace(std::move(identities));
    peerIdentities_ = ownedPeerIdentities_->get();
  }

  bool hasResolvedPeerIdentities() const noexcept {
    return ownedPeerIdentities_.has_value();
  }

  // The peer's identities, or null when nothing resolved any. Opaque: only the
  // security layer knows the type behind it.
  void* FOLLY_NULLABLE getPeerIdentities() const noexcept {
    return peerIdentities_;
  }

  // What the client said about itself in its setup: its hostname, its agent,
  // and whatever else it chose to send. Client-supplied and unverified — good
  // for triage, not evidence.
  void setClientMetadata(apache::thrift::ClientMetadata metadata) noexcept {
    clientMetadata_ = std::move(metadata);
  }

  // Null when the client sent none.
  const apache::thrift::ClientMetadata* FOLLY_NULLABLE
  getClientMetadata() const noexcept {
    return clientMetadata_.has_value() ? &clientMetadata_.value() : nullptr;
  }

  // Builds this connection's extension storage from the server's conn-scope
  // layout. Called once, by whoever creates the context, before any handler
  // sees it.
  void installExtensions(const ExtensionLayout& layout) {
    if (layout.storageBytes() <= sizeof(extensionStorage_) &&
        layout.data().inPlaceMask() == 0) {
      extensionSlots_.install(layout, extensionStorage_);
    } else {
      extensionSlots_.install(layout);
    }
  }

  void setRequestExtensionLayout(const ExtensionLayout& layout) noexcept {
    requestExtensionLayout_ = &layout.data();
  }

  template <class Ext>
  ExtensionSlotHandle<typename Ext::ConnState, false> resolveConnSlot()
      const noexcept {
    return extensionSlots_.template resolve<typename Ext::ConnState, false>(
        Ext::kId);
  }

  template <class Ext>
  ExtensionSlotHandle<typename Ext::RequestState, InPlaceRequestState<Ext>>
  resolveRequestSlot() const noexcept {
    return requestExtensionLayout_ == nullptr
        ? ExtensionSlotHandle<
              typename Ext::RequestState,
              InPlaceRequestState<Ext>>{}
        : requestExtensionLayout_->template resolve<
              typename Ext::RequestState,
              InPlaceRequestState<Ext>>(Ext::kId);
  }

  const ExtensionSlots& extensionSlots() const noexcept {
    return extensionSlots_;
  }

  // `Ext`'s per-connection state, or null when `Ext` is not installed on this
  // server. An extension that declares no `ConnState` does not compile here, so
  // asking for a scope an extension does not have is caught at build time
  // rather than read as absent.
  template <class Ext>
  typename Ext::ConnState* FOLLY_NULLABLE tryState() const noexcept {
    return extensionSlots_.findPointer<typename Ext::ConnState>(Ext::kId);
  }

  template <class State>
  State* FOLLY_NULLABLE
  tryState(ExtensionSlotHandle<State, false> handle) const noexcept {
    return extensionSlots_.find(handle);
  }

  // Publishes borrowed `Ext` state on this context. The extension keeps it
  // alive while the context can reach it and clears the slot when it does not.
  template <class Ext>
  void setState(typename Ext::ConnState* FOLLY_NULLABLE state) noexcept {
    extensionSlots_.set(Ext::kId, state);
  }

  template <class State>
  void setState(
      ExtensionSlotHandle<State, false> handle,
      State* FOLLY_NULLABLE state) noexcept {
    extensionSlots_.set(handle, state);
  }

  ReadBackpressureArbiter& readBackpressureArbiter() noexcept {
    return readBackpressureArbiter_;
  }

  // Transfers ownership of `Ext` state to this connection context.
  template <class Ext>
  void adoptState(typename Ext::ConnState* state) noexcept {
    extensionSlots_.adopt(Ext::kId, state);
  }

  template <class State>
  void adoptState(
      ExtensionSlotHandle<State, false> handle, State* state) noexcept {
    extensionSlots_.adopt(handle, state);
  }

  void setPeerAddress(folly::SocketAddress addr) noexcept {
    peerAddress_ = std::move(addr);
  }
  void setSecurityProtocol(std::string proto) noexcept {
    securityProtocol_ = std::move(proto);
  }
  void setPeerCertificate(
      std::shared_ptr<const folly::AsyncTransportCertificate> cert) {
    auto cached =
        folly::OpenSSLTransportCertificate::tryExtractX509(cert.get());
    if (auto live = folly::OpenSSLTransportCertificate::tryExtractX509(
            getTransportPeerCertificate())) {
      cached = std::move(live);
    }
    cachedPeerCertificate_ = std::move(cached);
    peerCertificate_ = std::move(cert);
  }
  void setTransport(const folly::AsyncTransport* transport) noexcept {
    transport_ = transport;
  }

 private:
  folly::SocketAddress peerAddress_{};
  std::string securityProtocol_;
  std::shared_ptr<const folly::AsyncTransportCertificate> peerCertificate_;
  folly::ssl::X509UniquePtr cachedPeerCertificate_;
  const folly::AsyncTransport* transport_{nullptr};
  rocket::TypeErasedPtr userData_{};
  std::optional<apache::thrift::ClientMetadata> clientMetadata_;
  void* peerIdentities_{nullptr};
  std::optional<PeerIdentitiesPtr> ownedPeerIdentities_;
  // Slot storage for the usual handful of extensions. Declared before the
  // slots, which read it as they destroy owned state.
  void* extensionStorage_[5];
  ExtensionSlots extensionSlots_;
  const detail::ExtensionLayoutData* FOLLY_NULLABLE requestExtensionLayout_{
      nullptr};
  ReadBackpressureArbiter readBackpressureArbiter_;
};

// Owning handle to a ThriftConnContext. Name the context's owners through this
// alias rather than through the smart pointer type it stands for.
using ThriftConnContextPtr = boost::intrusive_ptr<ThriftConnContext>;

} // namespace apache::thrift::fast_thrift::thrift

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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EndpointAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/EndpointSource.h>

#include <folly/CppAttributes.h>
#include <folly/Utility.h>

#include <concepts>
#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <
    bool OwnHead = false,
    bool OwnTail = false,
    bool OwnAllocator = false,
    bool EnableBinding = false>
struct StaticPipelinePolicy {
  static constexpr bool uniformHandlers = false;
  static constexpr EventOrder eventOrder = EventOrder::TailToHead;
  using ExecutionDomainType = EvbExecutionDomain;
  using Resources = void;
  static constexpr bool ownHead = OwnHead;
  static constexpr bool ownTail = OwnTail;
  static constexpr bool ownAllocator = OwnAllocator;
  static constexpr bool enableBinding = EnableBinding;
};

template <typename Policy, ExecutionDomain D>
struct StaticPipelineDomainPolicy : Policy {
  using ExecutionDomainType = D;
};

template <typename Policy, ExecutionDomain D>
using StaticPipelinePolicyForDomain = std::conditional_t<
    std::same_as<typename Policy::ExecutionDomainType, D>,
    Policy,
    StaticPipelineDomainPolicy<Policy, D>>;

enum class StaticEndpointRole { Head, Tail, Allocator };

/**
 * RAII storage for a pipeline-owned endpoint or allocator, inside the pipeline
 * allocation. construct() builds the object in place from an EndpointSource
 * when the pipeline is built.
 *
 * The slot destroys the object in place only if construct() returned, so a
 * role that is set externally, or whose constructor threw, destroys nothing.
 */
template <typename T>
class OwnedEndpointSlot : folly::NonCopyableNonMovable {
 public:
  OwnedEndpointSlot() noexcept = default;
  ~OwnedEndpointSlot() {
    if (engaged_) {
      // construct() built a T in storage_, and nothing else destroys it.
      std::destroy_at(std::launder(reinterpret_cast<T*>(storage_)));
    }
  }

  // Construct the owned object in place from an owning source (src.ops != null)
  // and return its pointer. The slot destroys it with ~T, so the builder lets a
  // pipeline own only a destructible, non-abstract type.
  T* construct(const EndpointSource& src) {
    T* obj =
        static_cast<T*>(src.ops->constructInline(&storage_, src.args.get()));
    engaged_ = true;
    return obj;
  }

 private:
  alignas(T) std::byte storage_[sizeof(T)]{};
  bool engaged_{false};
};

template <typename T, bool Enabled, StaticEndpointRole Role>
struct OptionalOwnedEndpointSlot {};

template <typename T, StaticEndpointRole Role>
struct OptionalOwnedEndpointSlot<T, true, Role> : OwnedEndpointSlot<T> {};

template <bool Enabled>
struct StaticPipelineBindingStorage {};

template <>
struct StaticPipelineBindingStorage<true> {
  AdapterStorage readAdapter_;
  AdapterStorage writeAdapter_;
};

template <
    typename HeadHandler,
    typename TailHandler,
    typename Allocator,
    typename StateTuple,
    typename Policy>
struct StaticPipelineEndpointResources {
  using D = typename Policy::ExecutionDomainType;
  using ExecutionDomainType = D;

  StaticPipelineEndpointResources(
      D&& domain,
      const EndpointSource& headSource,
      const EndpointSource& tailSource,
      const EndpointSource& allocatorSource,
      StateTuple&& state)
      : domain_(std::move(domain)),
        headHandler_(static_cast<HeadHandler*>(headSource.external)),
        tailHandler_(static_cast<TailHandler*>(tailSource.external)),
        allocator_(static_cast<Allocator*>(allocatorSource.external)),
        stateStorage_(std::move(state)) {}

  // Optionally pipeline-owned endpoints/allocator, co-located in this
  // allocation. Declared before handlers_ so they are destroyed after all
  // handlers; the allocator slot is declared first so it is destroyed last.
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] OptionalOwnedEndpointSlot<
      Allocator,
      Policy::ownAllocator,
      StaticEndpointRole::Allocator> ownedAllocator_;
  D domain_;
  HeadHandler* headHandler_;
  TailHandler* tailHandler_;
  Allocator* allocator_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] StateTuple stateStorage_;
  // Endpoints outlive handler slots; adapters and their dependencies outlive
  // both. The allocator is destroyed last.
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]]
  StaticPipelineBindingStorage<Policy::enableBinding> bindings_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] OptionalOwnedEndpointSlot<
      TailHandler,
      Policy::ownTail,
      StaticEndpointRole::Tail> ownedTail_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] OptionalOwnedEndpointSlot<
      HeadHandler,
      Policy::ownHead,
      StaticEndpointRole::Head> ownedHead_;
};

struct NoSpecAllocator {};

/** Resources outlive adapters and handlers; the allocator is destroyed last. */
template <
    typename TaskState,
    ExecutionDomain Domain,
    typename Allocator = NoSpecAllocator>
struct SpecPipelineResources {
  using ExecutionDomainType = Domain;

  SpecPipelineResources(
      TaskState state, Domain domain, Allocator allocator = {})
      : allocator_(std::move(allocator)),
        executionDomain_(std::move(domain)),
        taskState_(std::move(state)) {}

  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] Allocator allocator_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] Domain executionDomain_;
  [[FOLLY_ATTR_NO_UNIQUE_ADDRESS]] TaskState taskState_;
  StaticPipelineBindingStorage<true> bindings_;
};

template <
    typename TaskState,
    ExecutionDomain Domain,
    typename Allocator,
    EventOrder Order>
struct SpecPipelinePolicy : StaticPipelinePolicy<false, false, false, true> {
  static constexpr bool uniformHandlers = true;
  static constexpr EventOrder eventOrder = Order;
  using Resources = SpecPipelineResources<TaskState, Domain, Allocator>;
  using ExecutionDomainType = typename Resources::ExecutionDomainType;
};

using NoStaticPipelineEndpoint = channel_pipeline::NoPipelineEndpoint;

struct NoStaticPipelineEndpointContext {
  template <typename Pipeline>
  explicit NoStaticPipelineEndpointContext(Pipeline*) noexcept {}
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

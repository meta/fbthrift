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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticContext.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticHandlerSpec.h>

#include <cstddef>
#include <tuple>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple,
    typename... Specs>
class StaticHandlerStorage;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple>
class StaticHandlerStorage<Pipeline, Domain, Index, StateTuple> {
 public:
  template <typename FactoryTuple>
  StaticHandlerStorage(Pipeline*, FactoryTuple&) noexcept {}
};

template <typename H, typename Context>
concept StaticHandlerLifecycle = HandlerLifecycle<H, Context>;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple,
    typename Spec>
using StaticHandlerSlot = StaticHandler<
    typename Spec::template Handler<
        StaticContext<Pipeline, Domain, Index, Spec::id, StateTuple>>,
    Spec::id,
    Pipeline,
    Domain,
    Index,
    StateTuple>;

template <
    typename Pipeline,
    typename Domain,
    std::size_t Index,
    typename StateTuple,
    typename Spec,
    typename... Rest>
class StaticHandlerStorage<Pipeline, Domain, Index, StateTuple, Spec, Rest...>
    : private StaticHandlerSlot<Pipeline, Domain, Index, StateTuple, Spec>,
      private StaticHandlerStorage<
          Pipeline,
          Domain,
          Index + 1,
          StateTuple,
          Rest...> {
  using Slot = StaticHandlerSlot<Pipeline, Domain, Index, StateTuple, Spec>;
  using H = typename Slot::Handler;
  using Context = typename Slot::Context;
  using Tail =
      StaticHandlerStorage<Pipeline, Domain, Index + 1, StateTuple, Rest...>;

  static_assert(StaticHandlerLifecycle<H, Context>);
  static_assert(
      StaticHandlerForDirection<Spec::direction, H, Context>,
      "static pipeline handler does not satisfy its declared direction");

 public:
  template <typename FactoryTuple>
  StaticHandlerStorage(Pipeline* pipeline, FactoryTuple& factories)
      : Slot(pipeline, std::move(std::get<Index>(factories))),
        Tail(pipeline, factories) {
    checkReadyCallbacks<H, Context>();
  }

  template <std::size_t Target>
  decltype(auto) get() noexcept {
    if constexpr (Target == Index) {
      return static_cast<Slot&>(*this);
    } else {
      return Tail::template get<Target>();
    }
  }

  template <std::size_t Target>
  decltype(auto) get() const noexcept {
    if constexpr (Target == Index) {
      return static_cast<const Slot&>(*this);
    } else {
      return Tail::template get<Target>();
    }
  }
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

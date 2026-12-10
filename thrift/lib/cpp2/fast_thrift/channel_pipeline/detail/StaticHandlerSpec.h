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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>

#include <tuple>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

enum class StaticHandlerDirection { Inbound, Outbound, Duplex, Automatic };

template <StaticHandlerDirection Direction, typename H, typename Context>
concept StaticHandlerForDirection =
    (Direction == StaticHandlerDirection::Inbound &&
     InboundHandler<H, Context>) ||
    (Direction == StaticHandlerDirection::Outbound &&
     OutboundHandler<H, Context>) ||
    (Direction == StaticHandlerDirection::Duplex &&
     DuplexHandler<H, Context>) ||
    (Direction == StaticHandlerDirection::Automatic &&
     (InboundHandler<H, Context> || OutboundHandler<H, Context> ||
      TypeEventSubscriber<H, Context>));

template <typename H, HandlerId Id, StaticHandlerDirection Direction>
struct StaticHandlerSpec {
  template <typename>
  using Handler = H;
  static constexpr HandlerId id = Id;
  static constexpr StaticHandlerDirection direction = Direction;
};

template <
    template <typename> typename H,
    HandlerId Id,
    StaticHandlerDirection Direction>
struct StaticHandlerTemplateSpec {
  template <typename Context>
  using Handler = H<Context>;
  static constexpr HandlerId id = Id;
  static constexpr StaticHandlerDirection direction = Direction;
};

template <
    typename H,
    HandlerId Id,
    StaticHandlerDirection Direction,
    typename... Args>
class StaticHandlerFactory {
 public:
  using Spec = StaticHandlerSpec<H, Id, Direction>;

  template <typename... Input>
    requires(sizeof...(Input) == sizeof...(Args))
  explicit StaticHandlerFactory(Input&&... args)
      : args_(std::forward<Input>(args)...) {}

  ~StaticHandlerFactory() = default;
  StaticHandlerFactory(StaticHandlerFactory&&) noexcept = default;
  StaticHandlerFactory& operator=(StaticHandlerFactory&&) noexcept = default;
  StaticHandlerFactory(const StaticHandlerFactory&) = delete;
  StaticHandlerFactory& operator=(const StaticHandlerFactory&) = delete;

  operator H() && {
    return std::apply(
        []<typename... StoredArgs>(StoredArgs&&... args) -> H {
          return H(std::forward<StoredArgs>(args)...);
        },
        std::move(args_));
  }

 private:
  std::tuple<Args...> args_;
};

template <
    template <typename> typename H,
    HandlerId Id,
    StaticHandlerDirection Direction,
    typename... Args>
class StaticHandlerTemplateFactory {
 public:
  using Spec = StaticHandlerTemplateSpec<H, Id, Direction>;

  template <typename... Input>
    requires(sizeof...(Input) == sizeof...(Args))
  explicit StaticHandlerTemplateFactory(Input&&... args)
      : args_(std::forward<Input>(args)...) {}

  ~StaticHandlerTemplateFactory() = default;
  StaticHandlerTemplateFactory(StaticHandlerTemplateFactory&&) noexcept =
      default;
  StaticHandlerTemplateFactory& operator=(
      StaticHandlerTemplateFactory&&) noexcept = default;
  StaticHandlerTemplateFactory(const StaticHandlerTemplateFactory&) = delete;
  StaticHandlerTemplateFactory& operator=(const StaticHandlerTemplateFactory&) =
      delete;

  template <typename Context>
  operator H<Context>() && {
    return std::apply(
        []<typename... StoredArgs>(StoredArgs&&... args) -> H<Context> {
          return H<Context>(std::forward<StoredArgs>(args)...);
        },
        std::move(args_));
  }

 private:
  std::tuple<Args...> args_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

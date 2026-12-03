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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>

#include <concepts>
#include <type_traits>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

template <typename EventSet, typename E>
inline constexpr bool kStaticEventSetContains = false;

template <PipelineEvent E, PipelineEvent... Evs>
inline constexpr bool kStaticEventSetContains<Events<Evs...>, E> =
    (std::same_as<E, Evs> || ...);

template <typename Pipeline, typename EventSet>
class StaticEventPublisherHandle;

template <typename Pipeline, PipelineEvent... Evs>
class StaticEventPublisherHandle<Pipeline, Events<Evs...>> {
 public:
  explicit StaticEventPublisherHandle(Pipeline& pipeline) noexcept
      : pipeline_(&pipeline) {}

  template <PipelineEvent E>
    requires(
        (std::same_as<E, Evs> || ...) && std::is_void_v<typename E::Payload>)
  void fire() const noexcept {
    pipeline_->template fireEvent<E>();
  }

  template <PipelineEvent E>
    requires(
        (std::same_as<E, Evs> || ...) && (!std::is_void_v<typename E::Payload>))
  void fire(const typename E::Payload& payload) const noexcept {
    pipeline_->template fireEvent<E>(payload);
  }

 private:
  Pipeline* pipeline_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

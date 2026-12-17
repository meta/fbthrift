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
#include <type_traits>
#include <utility>

#include <glog/logging.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Event.h>

namespace apache::thrift::fast_thrift::thrift {

/**
 * Owns the application pipeline and forwards Thrift requests to it.
 * Both pipelines must share an execution domain.
 */
class ThriftInlineAppPipelineAdapter {
 public:
  explicit ThriftInlineAppPipelineAdapter(
      channel_pipeline::PipelineOwner application) noexcept
      : application_(std::move(application)) {
    CHECK(application_);
  }

  using SubscribedEvents =
      channel_pipeline::Events<ThriftServerConnectionClosedEvent>;
  using PublishedEvents =
      channel_pipeline::Events<ThriftServerCloseConnectionEvent>;

  void resetPipeline() noexcept {
    pipeline_.reset();
    onClosed_ = {};
  }

  void close() noexcept {
    if (pipeline_) {
      pipeline_.bindEvents<PublishedEvents>()
          .fire<ThriftServerCloseConnectionEvent>(
              ThriftServerCloseConnectionEvent{});
    }
  }

  void setOnClosed(std::function<void()> onClosed) {
    onClosed_ = std::move(onClosed);
  }

  template <channel_pipeline::PipelineEvent E>
    requires std::same_as<E, ThriftServerConnectionClosedEvent>
  void on() noexcept {
    if (onClosed_) {
      onClosed_();
    }
  }

  void handlerAdded(auto& ctx) noexcept {
    pipeline_ = channel_pipeline::PipelineRef{*ctx.pipeline()};
  }
  void handlerRemoved() noexcept {
    resetPipeline();
    if (auto application = std::move(application_)) {
      application->deactivate();
    }
  }
  void onPipelineActive() noexcept { application_->activate(); }
  void onPipelineInactive() noexcept { application_->deactivate(); }
  void onWriteReady() noexcept {}

  template <typename Context>
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& message) noexcept {
    using Domain = std::remove_cvref_t<decltype(ctx.executionDomain())>;
    DCHECK(ctx.inRunningDomainThread())
        << "Forward the request in the Thrift pipeline's execution domain";
    DCHECK(application_->executionDomain<Domain>() == ctx.executionDomain())
        << "Thrift and application pipelines must share an execution domain";
    return application_->fireRead(std::move(message));
  }

  void onException(folly::exception_wrapper&& error) noexcept {
    application_->fireException(std::move(error));
    if (pipeline_) {
      pipeline_.deactivate();
    }
  }

 private:
  channel_pipeline::PipelineRef pipeline_;
  channel_pipeline::PipelineOwner application_;
  std::function<void()> onClosed_;
};

} // namespace apache::thrift::fast_thrift::thrift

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

#include <folly/Function.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/stream/handler/ProducerHeadAdapter.h>

namespace apache::thrift::fast_thrift::thrift::stream {

class ProducerPipeline {
 public:
  using ConfigFunc = folly::Function<ProducerPipeline(
      channel_pipeline::EvbExecutionDomain, StreamSink)>;

  // Returns a producer pipeline with `sink` at the head, then the handlers
  // that `compose` adds. Defined in ProducerPipelineBuild.h, so that code
  // which only holds, passes or runs a producer pipeline does not depend on
  // the static pipeline builder. A call without that header does not compile.
  template <typename Compose>
  static auto build(
      channel_pipeline::EvbExecutionDomain domain,
      StreamSink sink,
      Compose&& compose);

  ProducerPipeline(ProducerPipeline&&) noexcept = default;

  // Closes the pipeline that this object holds before it takes the other one.
  ProducerPipeline& operator=(ProducerPipeline&& other) noexcept {
    if (this != &other) {
      closePipeline();
      pipeline_ = std::move(other.pipeline_);
    }
    return *this;
  }

  // Closes the sub-pipeline now. Its handlerRemoved() hooks run in this call,
  // also inside a fused dispatch or while a guard holds the pipeline. Only the
  // free of its memory waits for that dispatch or guard to end.
  //
  // A moved-from object holds no pipeline, and its destructor does nothing.
  ~ProducerPipeline() { closePipeline(); }

  channel_pipeline::Result fireRead(
      channel_pipeline::TypeErasedBox&& msg) noexcept {
    return pipeline_->fireRead(std::move(msg));
  }

 private:
  explicit ProducerPipeline(channel_pipeline::PipelineOwner pipeline) noexcept
      : pipeline_(std::move(pipeline)) {}

  void closePipeline() noexcept {
    if (pipeline_) {
      pipeline_->close();
    }
  }

  channel_pipeline::PipelineOwner pipeline_;
};

} // namespace apache::thrift::fast_thrift::thrift::stream

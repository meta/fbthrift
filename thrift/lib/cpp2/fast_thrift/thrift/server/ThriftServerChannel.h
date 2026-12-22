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

#include <atomic>
#include <functional>
#include <memory>
#include <utility>
#include <folly/ExceptionWrapper.h>
#include <folly/Synchronized.h>
#include <thrift/lib/cpp2/async/AsyncProcessor.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/server/MetadataProtocol.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>
#include <thrift/lib/cpp2/server/Cpp2ConnContext.h>
#include <thrift/lib/cpp2/server/Cpp2Worker.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

namespace apache::thrift::fast_thrift::thrift {

/**
 * ThriftServerChannel - Server-side app adapter backed by fast_thrift
 * pipeline.
 *
 * This adapter translates the fast_thrift channel pipeline to Thrift's
 * AsyncProcessor API. Supports request-response and oneway RPCs.
 *
 * This class implements the ServerInboundAppAdapter concept to receive
 * requests from the pipeline via onRead().
 *
 * Usage:
 *   auto channel = std::make_unique<ThriftServerChannel>(processorFactory);
 *   // Build pipeline with channel as app handler
 *   channel->setPipeline(std::move(pipeline));
 */
class ThriftServerChannel {
 public:
  explicit ThriftServerChannel(
      std::shared_ptr<apache::thrift::AsyncProcessorFactory> processorFactory);

  // Fires the close callback, then closes the owned pipeline, if there is
  // one: its hooks run here, also while a guard holds it. Only the free of
  // its memory waits for that guard to end.
  ~ThriftServerChannel();

  ThriftServerChannel(const ThriftServerChannel&) = delete;
  ThriftServerChannel& operator=(const ThriftServerChannel&) = delete;
  ThriftServerChannel(ThriftServerChannel&&) = delete;
  ThriftServerChannel& operator=(ThriftServerChannel&&) = delete;

  // Set a callback invoked when the channel closes (connection error via
  // onException) or is destroyed. Used by FastThriftChannelServer to remove the
  // channel from its tracking set.
  void setCloseCallback(std::function<void()> cb);

  // Sets the pipeline and takes ownership of it. Call it before the channel
  // processes requests.
  //
  // If the channel already owns a pipeline, this call closes that pipeline
  // first: its hooks run here, also while a guard holds it.
  void setPipeline(channel_pipeline::PipelineOwner pipeline);

  template <
      channel_pipeline::PipelineRefTarget<channel_pipeline::EvbExecutionDomain>
          P,
      typename D>
  void setPipeline(std::unique_ptr<P, D> pipeline) {
    setPipeline(channel_pipeline::PipelineOwner(std::move(pipeline)));
  }

  // Sets the pipeline without taking ownership of it.
  //
  // If the channel owns a pipeline, this call closes and releases that
  // pipeline first: its hooks run here, also while a guard holds it.
  void setPipelineRef(channel_pipeline::PipelineRef pipeline);

  template <channel_pipeline::PipelineRefTarget<
      channel_pipeline::EvbExecutionDomain> P>
  void setPipelineRef(P& pipeline) {
    setPipelineRef(channel_pipeline::PipelineRef(pipeline));
  }

  // Set the worker context for Cpp2ConnContext initialization.
  // Must be called before processing requests to provide IOWorkerContext.
  void setWorker(std::shared_ptr<apache::thrift::Cpp2Worker> worker);

  // Set the per-connection metadata protocol. Pushed once by the SETUP
  // handler's onSetupComplete callback; embedders that don't wire SETUP
  // through leave the default (Binary).
  void setMetadataProtocol(
      apache::thrift::fast_thrift::rocket::server::MetadataProtocol
          p) noexcept {
    metadataProtocol_ = p;
  }

  // === TailEndpointHandler lifecycle ===
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
  void onWriteReady() noexcept {}

  // === TailEndpointHandler interface ===
  // Called by the pipeline when a request message arrives
  template <typename Context>
  channel_pipeline::Result onRead(
      Context&, channel_pipeline::TypeErasedBox&& msg) noexcept {
    return onRequest(std::move(msg));
  }

  // Called when an exception propagates through the pipeline
  void onException(folly::exception_wrapper&& e) noexcept;

 private:
  channel_pipeline::Result onRequest(
      channel_pipeline::TypeErasedBox&& msg) noexcept;

  // Send a Thrift RPC infrastructure error as an ERROR frame.
  void sendThriftError(
      uint32_t streamId,
      apache::thrift::ResponseRpcErrorCode errorCode,
      const std::string& errorMessage);

  // Closes the owned pipeline, if there is one, and releases it.
  void resetOwnedPipeline() noexcept;

  std::shared_ptr<apache::thrift::AsyncProcessorFactory> processorFactory_;
  std::unique_ptr<apache::thrift::AsyncProcessor> processor_;
  channel_pipeline::PipelineRef pipeline_;
  channel_pipeline::PipelineOwner ownedPipeline_;
  std::shared_ptr<apache::thrift::Cpp2Worker> worker_;
  apache::thrift::Cpp2ConnContext connContext_;

  // Guard flag shared with in-flight PipelineResponseChannelRequests to
  // detect when the pipeline has been destroyed.
  std::shared_ptr<std::atomic<bool>> pipelineAlive_ =
      std::make_shared<std::atomic<bool>>(false);
  folly::Synchronized<std::function<void()>> closeCallback_;

  apache::thrift::fast_thrift::rocket::server::MetadataProtocol
      metadataProtocol_{apache::thrift::fast_thrift::rocket::server::
                            MetadataProtocol::BINARY};
};

} // namespace apache::thrift::fast_thrift::thrift

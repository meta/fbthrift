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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>

#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::test {

HANDLER_TAG(counter);

// Small inline-eligible seam message.
struct Ping {
  int value{0};
};

// A static tail endpoint that propagates inbound past itself via ctx.fireRead —
// the point binding hooks. Standalone it has no downstream; bound, the read
// crosses into the peer.
class ForwardingStaticTail {
 public:
  template <typename Ctx>
  Result onRead(Ctx& ctx, TypeErasedBox&& msg) noexcept {
    ++onReadCount_;
    return ctx.fireRead(std::move(msg));
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  int onReadCount() const { return onReadCount_; }

 private:
  int onReadCount_{0};
};

// The outbound mirror: a static head endpoint that propagates past itself via
// ctx.fireWrite.
class ForwardingStaticHead {
 public:
  template <typename Ctx>
  Result onWrite(Ctx& ctx, TypeErasedBox&& msg) noexcept {
    ++onWriteCount_;
    return ctx.fireWrite(std::move(msg));
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  int onWriteCount() const { return onWriteCount_; }

 private:
  int onWriteCount_{0};
};

// A plain static endpoint for the end of the source that is not under test.
class PlainStaticHead {
 public:
  template <typename Ctx>
  Result onWrite(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

class PlainStaticTail {
 public:
  template <typename Ctx>
  Result onRead(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

// A duplex handler that forwards and counts, to prove handlers run identically
// whether or not a peer is bound.
class CountingDuplex {
 public:
  template <typename Ctx>
  Result onRead(Ctx& ctx, TypeErasedBox&& msg) noexcept {
    ++readCount_;
    return ctx.fireRead(std::move(msg));
  }
  template <typename Ctx>
  Result onWrite(Ctx& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Ctx>
  void onException(Ctx& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Ctx>
  void handlerAdded(Ctx&) noexcept {}
  template <typename Ctx>
  void handlerRemoved(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineActive(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineInactive(Ctx&) noexcept {}
  template <typename Ctx>
  void onReadReady(Ctx&) noexcept {}
  template <typename Ctx>
  void onWriteReady(Ctx&) noexcept {}

  int readCount() const { return readCount_; }

 private:
  int readCount_{0};
};

// Seam adapters that convert the message as it crosses, standing in for a real
// boundary transform. The composer supplies these; neither pipeline knows about
// the conversion.
struct PeerForwardingAdapter {
  PipelineRef peer;
  Result adaptRead(TypeErasedBox&& msg) noexcept {
    return peer.fireRead(std::move(msg));
  }
  Result adaptWrite(TypeErasedBox&& msg) noexcept {
    return peer.fireWrite(std::move(msg));
  }
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::test

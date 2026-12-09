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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>

#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>

#include <cstddef>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {

class StaticHeadHandler {
 public:
  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&&) noexcept {
    ++writes_;
    return Result::Success;
  }
  void onReadReady() noexcept { ++readReadies_; }
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
  std::size_t writeCount() const noexcept { return writes_; }
  std::size_t readReadyCount() const noexcept { return readReadies_; }

 private:
  std::size_t writes_{0};
  std::size_t readReadies_{0};
};

class StaticTailHandler {
 public:
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    ++reads_;
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept { ++exceptions_; }
  void onWriteReady() noexcept { ++writeReadies_; }
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
  std::size_t readCount() const noexcept { return reads_; }
  std::size_t exceptionCount() const noexcept { return exceptions_; }
  std::size_t writeReadyCount() const noexcept { return writeReadies_; }

 private:
  std::size_t reads_{0};
  std::size_t exceptions_{0};
  std::size_t writeReadies_{0};
};

class EvbHeadHandler : public StaticHeadHandler {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
};

class EvbTailHandler : public StaticTailHandler {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
};

HANDLER_TAG(first_static);
HANDLER_TAG(second_static);
HANDLER_TAG(state_static);
HANDLER_TAG(first_erased_static);
HANDLER_TAG(second_erased_static);

class TraceHandler {
 public:
  TraceHandler(std::vector<std::string>* trace, std::string name)
      : trace_(trace), name_(std::move(name)) {}
  TraceHandler(const TraceHandler&) = delete;
  TraceHandler& operator=(const TraceHandler&) = delete;
  TraceHandler& operator=(TraceHandler&&) = delete;
  TraceHandler(TraceHandler&&) = delete;

  template <typename Context>
  void handlerAdded(Context&) noexcept {
    trace_->push_back(name_ + ".added");
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {
    trace_->push_back(name_ + ".removed");
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {
    trace_->push_back(name_ + ".active");
  }
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {
    trace_->push_back(name_ + ".inactive");
  }
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    trace_->push_back(name_ + ".read");
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    trace_->push_back(name_ + ".write");
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    trace_->push_back(name_ + ".exception");
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context&) noexcept {}

 private:
  std::vector<std::string>* trace_;
  std::string name_;
};

// Shared teardown log so tests can assert the relative destruction order of
// handlers and owned endpoints/allocator.
inline std::vector<std::string>& staticTeardownLog() {
  static std::vector<std::string> log;
  return log;
}

// Owned head endpoint with observable lifetime and constructor-argument
// capture. Non-movable to prove the pipeline constructs it in place (never
// moves it).
class OwnedStaticHead {
 public:
  OwnedStaticHead() noexcept { onConstructed(); }
  OwnedStaticHead(int id, std::string name) noexcept
      : id_(id), name_(std::move(name)) {
    onConstructed();
  }
  explicit OwnedStaticHead(std::unique_ptr<int> token) noexcept : id_(*token) {
    onConstructed();
  }
  OwnedStaticHead(const OwnedStaticHead&) = delete;
  OwnedStaticHead& operator=(const OwnedStaticHead&) = delete;
  OwnedStaticHead(OwnedStaticHead&&) = delete;
  OwnedStaticHead& operator=(OwnedStaticHead&&) = delete;
  ~OwnedStaticHead() {
    ++destructions;
    staticTeardownLog().emplace_back("head");
  }

  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  int id() const noexcept { return id_; }
  const std::string& name() const noexcept { return name_; }

  static void reset() noexcept {
    constructions = 0;
    destructions = 0;
    lastConstructed = nullptr;
  }
  static inline std::size_t constructions{0};
  static inline std::size_t destructions{0};
  static inline OwnedStaticHead* lastConstructed{nullptr};

 private:
  void onConstructed() noexcept {
    ++constructions;
    lastConstructed = this;
  }
  int id_{0};
  std::string name_;
};

// Owned allocator; counts heap allocations so tests can prove it is co-located
// in the single pipeline allocation rather than separately heap-allocated.
class OwnedStaticAllocator {
 public:
  OwnedStaticAllocator() noexcept = default;
  OwnedStaticAllocator(const OwnedStaticAllocator&) = delete;
  OwnedStaticAllocator& operator=(const OwnedStaticAllocator&) = delete;
  OwnedStaticAllocator(OwnedStaticAllocator&&) = delete;
  OwnedStaticAllocator& operator=(OwnedStaticAllocator&&) = delete;
  ~OwnedStaticAllocator() {
    ++destructions;
    staticTeardownLog().emplace_back("allocator");
  }

  BytesPtr allocate(size_t size) { return folly::IOBuf::create(size); }
  BytesPtr copyBuffer(const void* data, size_t size) {
    return folly::IOBuf::copyBuffer(data, size);
  }

  static void* operator new(std::size_t size) {
    ++heapAllocations;
    return ::operator new(size);
  }
  static void operator delete(void* ptr) noexcept { ::operator delete(ptr); }

  static void reset() noexcept {
    heapAllocations = 0;
    destructions = 0;
  }
  static inline std::size_t heapAllocations{0};
  static inline std::size_t destructions{0};
};

struct PipelineState {
  int reads{0};
};

template <typename Context>
class StatefulHandler {
 public:
  void handlerAdded(Context&) noexcept {}
  void handlerRemoved(Context&) noexcept {}
  void onPipelineActive(Context&) noexcept {}
  void onPipelineInactive(Context&) noexcept {}
  void onReadReady(Context&) noexcept {}
  void onWriteReady(Context&) noexcept {}
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ++ctx.template state<PipelineState>().reads;
    return ctx.fireRead(std::move(msg));
  }
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
};

// Waits for write-ready before it forwards a write, so it arms before the head
// and every handler below it. It records its name when it wakes.
class AwaitBeforeForwardHandler {
 public:
  explicit AwaitBeforeForwardHandler(
      std::vector<std::string>* readiness, std::string name = "handler")
      : readiness_(readiness), name_(std::move(name)) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->push_back(name_);
    ctx.cancelAwaitWriteReady();
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

struct ValueEvent : EventTag<int> {};

template <typename>
using SegmentTraceHandler = TraceHandler;

} // namespace apache::thrift::fast_thrift::channel_pipeline::test

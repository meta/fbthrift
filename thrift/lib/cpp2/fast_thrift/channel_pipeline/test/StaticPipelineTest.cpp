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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <deque>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

static_assert(!std::is_default_constructible_v<detail::ErasedStaticHandler>);

class PrivateEventBaseDomain {
 public:
  explicit PrivateEventBaseDomain(folly::EventBase& eventBase) noexcept
      : domain_(eventBase) {}

  bool operator==(const PrivateEventBaseDomain&) const noexcept = default;

  bool inRunningDomainThread() const noexcept {
    return domain_.inRunningDomainThread();
  }

  template <typename Function>
  void post(Function&& function) {
    domain_.post(std::forward<Function>(function));
  }

 private:
  EvbExecutionDomain domain_;
};

static_assert(ExecutionDomain<PrivateEventBaseDomain>);
static_assert(!std::same_as<PrivateEventBaseDomain, EvbExecutionDomain>);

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

// A head handler that records "head" when it gets read-ready, so that a test
// can see when the pass notifies the head.
class ReadReadyRecordingStaticHead : public StaticHeadHandler {
 public:
  explicit ReadReadyRecordingStaticHead(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  void onReadReady() noexcept { readiness_->emplace_back("head"); }

 private:
  std::vector<std::string>* readiness_;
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

// A tail handler that records "tail" when it gets write-ready, so that a test
// can see when the pass notifies the tail.
class WriteReadyRecordingStaticTail : public StaticTailHandler {
 public:
  explicit WriteReadyRecordingStaticTail(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  void onWriteReady() noexcept { readiness_->emplace_back("tail"); }

 private:
  std::vector<std::string>* readiness_;
};

struct BaseOnlyDomain {
  bool inRunningDomainThread() const noexcept;
  void post(folly::Func);
  bool operator==(const BaseOnlyDomain&) const noexcept;
};

struct GenericDomainHandler {
  template <typename Ctx>
  void handlerAdded(Ctx&) noexcept {}
  template <typename Ctx>
  void handlerRemoved(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineActive(Ctx&) noexcept {}
  template <typename Ctx>
  void onPipelineInactive(Ctx&) noexcept {}
  template <typename Ctx>
  Result onRead(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  template <typename Ctx>
  Result onWrite(Ctx&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  template <typename Ctx>
  void onReadReady(Ctx&) noexcept {}
  template <typename Ctx>
  void onWriteReady(Ctx&) noexcept {}
  template <typename Ctx>
  void onException(Ctx&, folly::exception_wrapper&&) noexcept {}
};

struct EvbDomainHandler : GenericDomainHandler {
  using ExecutionDomainType = EvbExecutionDomain;
};

struct DomainProbePipeline;

template <ExecutionDomain D>
using ProbeContext = detail::StaticContext<DomainProbePipeline, D, 0, 0>;

template <ExecutionDomain D, typename StateTuple = std::tuple<>>
using GateBuilder =
    decltype(StaticPipelineBuilder<
             StaticHeadHandler,
             StaticTailHandler,
             SimpleBufferAllocator,
             StateTuple>::forExecutionDomain(std::declval<D>()));

struct GenericHandlerOverride {
  using Tags = std::tuple<HandlerTag<1>>;

  template <typename Builder>
  static auto add(Builder&& builder, HandlerTag<1> tag) {
    return std::forward<Builder>(builder)
        .template addNextDuplex<GenericDomainHandler>(tag);
  }
};

template <typename D>
concept CanOverrideEvbHandler =
    ExecutionDomain<D> && requires(GateBuilder<D>&& builder) {
      std::move(builder)
          .template withHandlerOverrides<GenericHandlerOverride>()
          .template addNextDuplex<EvbDomainHandler>(HandlerTag<1>{});
    };

template <typename H>
concept CanMakeErasedHandler = requires {
  detail::ErasedStaticHandler::make<H>(0);
  detail::makeErasedStaticHandler<H>(0);
};

template <typename>
using EvbSegmentHandler = EvbDomainHandler;
template <typename>
using GenericSegmentHandler = GenericDomainHandler;
using EvbSegmentEntry = detail::StaticSegmentEntry<EvbSegmentHandler>;
using GenericSegmentEntry = detail::StaticSegmentEntry<GenericSegmentHandler>;

class EvbDomainSegment
    : public detail::TypedStaticSegment<GenericSegmentEntry> {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
  using Base = detail::TypedStaticSegment<GenericSegmentEntry>;
  using Base::Base;
};

template <typename Segment, typename Entry>
concept CanMakeErasedSegment = requires(
    const std::tuple<Entry>& entries,
    const std::shared_ptr<const std::array<HandlerId, 1>>& ids) {
  detail::ErasedStaticSegment::make<Segment>(entries, ids);
};

template <typename Entry>
concept CanBuildSegmentFactory =
    requires(const StaticSegmentFactory<Entry>& factory) { factory.build(); };

template <template <typename> typename H>
concept CanAddSegmentHandler = requires(StaticSegmentBuilder<>&& builder) {
  std::move(builder).template addHandler<H>(0);
};

template <typename Entry>
concept CanFinishSegmentBuilder =
    requires(StaticSegmentBuilder<Entry>&& builder) {
      std::move(builder).seal();
      std::move(builder).build();
    };

class EvbHeadHandler : public StaticHeadHandler {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
};

class EvbTailHandler : public StaticTailHandler {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
};

template <ExecutionDomain D, typename Head, typename Tail>
using EndpointOnlyPipeline = detail::StaticPipelineImpl<
    Head,
    Tail,
    SimpleBufferAllocator,
    std::tuple<>,
    detail::NoErasedStaticHandlers,
    detail::StaticPipelinePolicyForDomain<detail::StaticPipelinePolicy<>, D>>;

template <typename D, typename Head, typename Tail>
concept CanConstructEndpoints = ExecutionDomain<D> &&
    requires(D&& domain,
             detail::EndpointSource headSource,
             detail::EndpointSource tailSource,
             detail::EndpointSource allocatorSource,
             std::tuple<>& factories,
             std::vector<detail::ErasedStaticHandler>&& handlers,
             std::vector<detail::ErasedStaticSegment>&& segments) {
      new EndpointOnlyPipeline<D, Head, Tail>(
          std::move(domain),
          std::move(headSource),
          std::move(tailSource),
          std::move(allocatorSource),
          std::tuple<>{},
          factories,
          std::move(handlers),
          std::move(segments));
    };

static_assert(ExecutionDomain<BaseOnlyDomain>);
static_assert(!std::same_as<BaseOnlyDomain, EvbExecutionDomain>);
static_assert(
    HandlerLifecycle<GenericDomainHandler, ProbeContext<BaseOnlyDomain>>);
static_assert(
    HandlerLifecycle<GenericDomainHandler, ProbeContext<EvbExecutionDomain>>);
static_assert(
    HandlerLifecycle<GenericDomainHandler, detail::StaticHandlerContext>);
static_assert(
    HandlerLifecycle<EvbDomainHandler, ProbeContext<EvbExecutionDomain>>);
static_assert(
    !HandlerLifecycle<EvbDomainHandler, ProbeContext<BaseOnlyDomain>>);
static_assert(
    !HandlerLifecycle<EvbDomainHandler, detail::StaticHandlerContext>);
static_assert(detail::StaticHandlerForDirection<
              detail::StaticHandlerDirection::Duplex,
              EvbDomainHandler,
              ProbeContext<EvbExecutionDomain>>);
static_assert(!detail::StaticHandlerForDirection<
              detail::StaticHandlerDirection::Duplex,
              EvbDomainHandler,
              ProbeContext<BaseOnlyDomain>>);
static_assert(CanOverrideEvbHandler<BaseOnlyDomain>);
static_assert(CanMakeErasedHandler<GenericDomainHandler>);
static_assert(!CanMakeErasedHandler<EvbDomainHandler>);
static_assert(CanMakeErasedSegment<
              detail::TypedStaticSegment<GenericSegmentEntry>,
              GenericSegmentEntry>);
static_assert(!CanMakeErasedSegment<
              detail::TypedStaticSegment<EvbSegmentEntry>,
              EvbSegmentEntry>);
static_assert(std::is_constructible_v<
              EvbDomainSegment,
              const std::tuple<GenericSegmentEntry>&,
              const std::shared_ptr<const std::array<HandlerId, 1>>&>);
static_assert(!CanMakeErasedSegment<EvbDomainSegment, GenericSegmentEntry>);
static_assert(CanBuildSegmentFactory<GenericSegmentEntry>);
static_assert(!CanBuildSegmentFactory<EvbSegmentEntry>);
static_assert(CanAddSegmentHandler<GenericSegmentHandler>);
static_assert(!CanAddSegmentHandler<EvbSegmentHandler>);
static_assert(CanFinishSegmentBuilder<GenericSegmentEntry>);
static_assert(!CanFinishSegmentBuilder<EvbSegmentEntry>);
static_assert(CanConstructEndpoints<
              BaseOnlyDomain,
              StaticHeadHandler,
              StaticTailHandler>);
static_assert(
    !HeadEndpointHandler<EvbHeadHandler, detail::StaticHandlerContext>);
static_assert(
    !TailEndpointHandler<EvbTailHandler, detail::StaticHandlerContext>);
static_assert(
    CanConstructEndpoints<EvbExecutionDomain, EvbHeadHandler, EvbTailHandler>);
static_assert(
    !CanConstructEndpoints<BaseOnlyDomain, EvbHeadHandler, StaticTailHandler>);
static_assert(
    !CanConstructEndpoints<BaseOnlyDomain, StaticHeadHandler, EvbTailHandler>);
// A tail handler with a private destructor, owned by the caller through a
// custom deleter. Proves the pipeline never requires `~T` for an endpoint that
// is only set externally (regression test for OwnedEndpointSlot odr-using ~T).
class PrivateDestructorStaticTail : public StaticTailHandler {
 public:
  static auto create() {
    return std::unique_ptr<
        PrivateDestructorStaticTail,
        void (*)(PrivateDestructorStaticTail*)>(
        new PrivateDestructorStaticTail(),
        [](PrivateDestructorStaticTail* tail) { delete tail; });
  }

 private:
  ~PrivateDestructorStaticTail() = default;
};

HANDLER_TAG(first_static);
HANDLER_TAG(second_static);
HANDLER_TAG(state_static);
HANDLER_TAG(ready_static);
HANDLER_TAG(publisher_static);
HANDLER_TAG(subscriber_static);
HANDLER_TAG(first_erased_static);
HANDLER_TAG(second_erased_static);
HANDLER_TAG(third_erased_static);
HANDLER_TAG(read_ready_canceller_static);
HANDLER_TAG(read_ready_target_static);
HANDLER_TAG(read_ready_reentrant_static);
HANDLER_TAG(reentrant_close_static);
HANDLER_TAG(await_before_forward_static);
HANDLER_TAG(inserted_static);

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

class EvbTraceHandler : public TraceHandler {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
  using TraceHandler::TraceHandler;
};

// Shared teardown log so tests can assert the relative destruction order of
// handlers and owned endpoints/allocator.
inline std::vector<std::string>& staticTeardownLog() {
  static std::vector<std::string> log;
  return log;
}

// Inbound handler that records its destruction, to prove an owned allocator is
// destroyed after all handlers.
class StaticTeardownHandler {
 public:
  StaticTeardownHandler() = default;
  StaticTeardownHandler(const StaticTeardownHandler&) = delete;
  StaticTeardownHandler& operator=(const StaticTeardownHandler&) = delete;
  StaticTeardownHandler(StaticTeardownHandler&&) = delete;
  StaticTeardownHandler& operator=(StaticTeardownHandler&&) = delete;
  ~StaticTeardownHandler() { staticTeardownLog().emplace_back("handler"); }

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
};

// An inbound-only handler: it has no onWriteReady(), and it asks for it on
// each read. It has onPipelineInactive() because a segment calls both
// lifecycle callbacks on each handler.
class InboundAwaitingWriteReady {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
};

// An outbound-only handler: it has no onReadReady(), and it asks for it on
// each write. It has onPipelineActive() because a segment calls both
// lifecycle callbacks on each handler.
class OutboundAwaitingReadReady {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
};

// An inbound-only handler that answers each read with a write, as in a
// request-response pipeline. It has onWriteReady(), and it waits for it when
// its write gets Backpressure. It has onPipelineInactive() because a segment
// calls both lifecycle callbacks on each handler.
class InboundResponder {
 public:
  explicit InboundResponder(std::vector<std::string>* events)
      : events_(events) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    const Result written = ctx.fireWrite(std::move(msg));
    if (written == Result::Backpressure) {
      events_->emplace_back("write backpressure");
      ctx.awaitWriteReady();
      return Result::Success;
    }
    return written;
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    events_->emplace_back("write ready");
    ctx.cancelAwaitWriteReady();
  }

 private:
  std::vector<std::string>* events_;
};

// The mirror of InboundResponder: an outbound-only handler that answers each
// write with a read. It has onReadReady(), and it waits for it when its read
// gets Backpressure. It has onPipelineActive() because a segment calls both
// lifecycle callbacks on each handler.
class OutboundResponder {
 public:
  explicit OutboundResponder(std::vector<std::string>* events)
      : events_(events) {}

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
    const Result read = ctx.fireRead(std::move(msg));
    if (read == Result::Backpressure) {
      events_->emplace_back("read backpressure");
      ctx.awaitReadReady();
      return Result::Success;
    }
    return read;
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    events_->emplace_back("read ready");
    ctx.cancelAwaitReadReady();
  }

 private:
  std::vector<std::string>* events_;
};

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

// Owned tail endpoint with observable lifetime.
class OwnedStaticTail {
 public:
  OwnedStaticTail() noexcept { ++constructions; }
  OwnedStaticTail(const OwnedStaticTail&) = delete;
  OwnedStaticTail& operator=(const OwnedStaticTail&) = delete;
  OwnedStaticTail(OwnedStaticTail&&) = delete;
  OwnedStaticTail& operator=(OwnedStaticTail&&) = delete;
  ~OwnedStaticTail() {
    ++destructions;
    staticTeardownLog().emplace_back("tail");
  }

  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  static void reset() noexcept {
    constructions = 0;
    destructions = 0;
  }
  static inline std::size_t constructions{0};
  static inline std::size_t destructions{0};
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

class DestructionCountingHandler {
 public:
  explicit DestructionCountingHandler(int* destructions)
      : destructions_(destructions) {}
  ~DestructionCountingHandler() { ++*destructions_; }
  DestructionCountingHandler(const DestructionCountingHandler&) = delete;
  DestructionCountingHandler& operator=(const DestructionCountingHandler&) =
      delete;
  DestructionCountingHandler(DestructionCountingHandler&&) = delete;
  DestructionCountingHandler& operator=(DestructionCountingHandler&&) = delete;

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}

 private:
  int* destructions_;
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

class ReadyHandler {
 public:
  explicit ReadyHandler(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&&) noexcept {
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ++*calls_;
    ctx.cancelAwaitWriteReady();
  }

 private:
  int* calls_;
};

// Head whose every write leaves it blocked until its next onWriteReady(). With
// staysBlocked set, it stays blocked through that call and becomes ready in
// the call after it.
class BlockingStaticHead {
 public:
  explicit BlockingStaticHead(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&&) noexcept {
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->emplace_back("head");
    if (!std::exchange(staysBlocked, false)) {
      ctx.cancelAwaitWriteReady();
    }
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  bool staysBlocked{false};

 private:
  std::vector<std::string>* readiness_;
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

// Holds every write and answers Backpressure until its first onWriteReady(),
// which forwards what it holds.
class BlockedUntilReadyHandler {
 public:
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
    if (!blocked_) {
      return ctx.fireWrite(std::move(msg));
    }
    held_.push_back(std::move(msg));
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    blocked_ = false;
    ctx.cancelAwaitWriteReady();
    for (TypeErasedBox& msg : held_) {
      (void)ctx.fireWrite(std::move(msg));
    }
    held_.clear();
  }

 private:
  bool blocked_{true};
  std::vector<TypeErasedBox> held_;
};

// Waits for write-ready before it forwards a write. When it wakes, it writes
// one more message and records the result of that write.
class WriteOnReadyHandler {
 public:
  explicit WriteOnReadyHandler(std::vector<Result>* results)
      : results_(results) {}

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
    ctx.cancelAwaitWriteReady();
    const Result result = ctx.fireWrite(erase_and_box(folly::IOBuf::create(0)));
    results_->push_back(result);
    if (result == Result::Backpressure) {
      ctx.awaitWriteReady();
    }
  }

 private:
  std::vector<Result>* results_;
};

// Waits for read-ready before it forwards a read, so it arms before every
// handler above it. It records its name when it wakes.
class AwaitBeforeForwardReader {
 public:
  AwaitBeforeForwardReader(
      std::vector<std::string>* readiness, std::string name)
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
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    readiness_->push_back(name_);
    ctx.cancelAwaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Holds every read and answers Backpressure until its first onReadReady(),
// which forwards what it holds.
class BlockedUntilReadReadyHandler {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    if (!blocked_) {
      return ctx.fireRead(std::move(msg));
    }
    held_.push_back(std::move(msg));
    ctx.awaitReadReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    blocked_ = false;
    ctx.cancelAwaitReadReady();
    for (TypeErasedBox& msg : held_) {
      (void)ctx.fireRead(std::move(msg));
    }
    held_.clear();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  bool blocked_{true};
  std::vector<TypeErasedBox> held_;
};

// Waits for read-ready before it forwards a read. When it wakes, it reads one
// more message and records the result of that read.
class ReadOnReadyHandler {
 public:
  explicit ReadOnReadyHandler(std::vector<Result>* results)
      : results_(results) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.cancelAwaitReadReady();
    const Result result = ctx.fireRead(TypeErasedBox{2});
    results_->push_back(result);
    if (result == Result::Backpressure) {
      ctx.awaitReadReady();
    }
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<Result>* results_;
};

// Waits for write-ready before it forwards a write, and stays armed when it
// wakes, as a handler that is still blocked does. It records its name when it
// wakes.
class StaysArmedHandler {
 public:
  StaysArmedHandler(std::vector<std::string>* readiness, std::string name)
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
  void onWriteReady(Context&) noexcept {
    readiness_->push_back(name_);
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Waits for write-ready before it forwards a write. When it wakes, it asks for
// one more write-ready pass and cancels. It records its name when it wakes.
class NestedWriteReadyHandler {
 public:
  NestedWriteReadyHandler(std::vector<std::string>* readiness, std::string name)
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
    ctx.pipeline()->onWriteReady();
    ctx.cancelAwaitWriteReady();
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Waits for write-ready before it forwards a write. It stays armed when it
// first wakes and cancels when it wakes again. It records its name each time.
class ArmedForOnePassHandler {
 public:
  ArmedForOnePassHandler(std::vector<std::string>* readiness, std::string name)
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
    if (std::exchange(wokenBefore_, true)) {
      ctx.cancelAwaitWriteReady();
    }
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
  bool wokenBefore_{false};
};

// Waits for write-ready before it forwards a write. When it wakes, it cancels
// and arms again, as a handler that is still blocked after its callback does.
// It counts its wakes, and after 3 it stops arming again, so that a pass that
// wakes it again cannot loop forever.
class ArmsAgainWhenWokenHandler {
 public:
  explicit ArmsAgainWhenWokenHandler(std::size_t* wakes) : wakes_(wakes) {}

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
    ctx.cancelAwaitWriteReady();
    if (++*wakes_ < 3) {
      ctx.awaitWriteReady();
    }
  }

 private:
  std::size_t* wakes_;
};

// When it wakes, it stops waiting and makes the handler with
// second_static_tag wait for write-ready. It records its name when it wakes.
class ArmsTheHandlerAboveHandler {
 public:
  explicit ArmsTheHandlerAboveHandler(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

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
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->emplace_back("below");
    ctx.cancelAwaitWriteReady();
    ctx.pipeline()->context(second_static_tag)->awaitWriteReady();
  }

 private:
  std::vector<std::string>* readiness_;
};

// Queues every write and waits for write-ready. When it wakes, it writes the
// queued messages until a write returns Backpressure, and records each result.
class QueuedWriterHandler {
 public:
  explicit QueuedWriterHandler(std::vector<Result>* results)
      : results_(results) {}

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
    queued_.push_back(std::move(msg));
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.cancelAwaitWriteReady();
    while (!queued_.empty()) {
      const Result result = ctx.fireWrite(std::move(queued_.front()));
      queued_.pop_front();
      results_->push_back(result);
      if (result == Result::Backpressure) {
        ctx.awaitWriteReady();
        break;
      }
    }
  }

 private:
  std::vector<Result>* results_;
  std::deque<TypeErasedBox> queued_;
};

// Waits for write-ready before it forwards a write, and closes the pipeline
// when it wakes.
class ClosesOnWriteReadyHandler {
 public:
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
    ctx.pipeline()->close();
  }
};

// Waits for write-ready before it forwards a write. When it wakes, it cancels,
// asks for one more write-ready pass and writes one more message.
class NestedWriteReadyThenWriteHandler {
 public:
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
    ctx.cancelAwaitWriteReady();
    ctx.pipeline()->onWriteReady();
    (void)ctx.fireWrite(erase_and_box(folly::IOBuf::create(0)));
  }
};

// Waits for read-ready before it forwards a read, and stays armed when it
// wakes, as a handler that is still blocked does. It records its name when it
// wakes.
class StaysArmedReader {
 public:
  StaysArmedReader(std::vector<std::string>* readiness, std::string name)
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
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {
    readiness_->push_back(name_);
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Waits for read-ready before it forwards a read. When it wakes, it cancels and
// arms again, as a handler that is still blocked after its callback does. It
// counts its wakes, and after 3 it stops arming again, so that a pass that
// wakes it again cannot loop forever.
class ArmsAgainWhenWokenReader {
 public:
  explicit ArmsAgainWhenWokenReader(std::size_t* wakes) : wakes_(wakes) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.cancelAwaitReadReady();
    if (++*wakes_ < 3) {
      ctx.awaitReadReady();
    }
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::size_t* wakes_;
};

// When it wakes, it stops waiting and makes the handler with first_static_tag
// wait for read-ready. It records its name when it wakes.
class ArmsTheReaderBelowHandler {
 public:
  explicit ArmsTheReaderBelowHandler(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    readiness_->emplace_back("above");
    ctx.cancelAwaitReadReady();
    ctx.pipeline()->context(first_static_tag)->awaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<std::string>* readiness_;
};

// Waits for read-ready before it forwards a read, and closes the pipeline when
// it wakes.
class ClosesOnReadReadyReader {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.pipeline()->close();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
};

// Queues every read and waits for read-ready. When it wakes, it reads the
// queued messages on until a read returns Backpressure, and records each
// result.
class QueuedReaderHandler {
 public:
  explicit QueuedReaderHandler(std::vector<Result>* results)
      : results_(results) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    queued_.push_back(std::move(msg));
    ctx.awaitReadReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.cancelAwaitReadReady();
    while (!queued_.empty()) {
      const Result result = ctx.fireRead(std::move(queued_.front()));
      queued_.pop_front();
      results_->push_back(result);
      if (result == Result::Backpressure) {
        ctx.awaitReadReady();
        break;
      }
    }
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<Result>* results_;
  std::deque<TypeErasedBox> queued_;
};

struct ValueEvent : EventTag<int> {};

class PublisherHandler {
 public:
  using PublishedEvents = Events<ValueEvent>;

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    PublishedEvents::template fire<ValueEvent>(ctx, msg.template get<int>());
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
};

class SubscriberHandler {
 public:
  using SubscribedEvents = Events<ValueEvent>;

  explicit SubscriberHandler(int* value) : value_(value) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <PipelineEvent E, typename Context>
  void on(Context&, const typename E::Payload& value) noexcept {
    static_assert(std::same_as<E, ValueEvent>);
    *value_ = value;
  }

 private:
  int* value_;
};

class IndexRecordingHandler {
 public:
  explicit IndexRecordingHandler(std::size_t* index) : index_(index) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    *index_ = ctx.handlerIndex();
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context&) noexcept {}

 private:
  std::size_t* index_;
};

class IndexRecordingTail {
 public:
  explicit IndexRecordingTail(std::size_t* index) : index_(index) {}

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&&) noexcept {
    *index_ = ctx.handlerIndex();
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

 private:
  std::size_t* index_;
};

class DeactivateOnReadHandler {
 public:
  explicit DeactivateOnReadHandler(std::vector<std::string>* trace)
      : trace_(trace) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {
    trace_->emplace_back("typed.inactive");
  }
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&&) noexcept {
    trace_->emplace_back("typed.read");
    ctx.deactivate();
    return Result::Success;
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}

 private:
  std::vector<std::string>* trace_;
};

class OrderedSubscriber {
 public:
  using SubscribedEvents = Events<ValueEvent>;

  OrderedSubscriber(std::vector<int>* order, int id) : order_(order), id_(id) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <PipelineEvent E, typename Context>
  void on(Context&, const typename E::Payload&) noexcept {
    order_->push_back(id_);
  }

 private:
  std::vector<int>* order_;
  int id_;
};

class OrderedPublisher : public OrderedSubscriber {
 public:
  using OrderedSubscriber::OrderedSubscriber;
  using PublishedEvents = Events<ValueEvent>;

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    PublishedEvents::fire<ValueEvent>(ctx, 23);
    return ctx.fireRead(std::move(msg));
  }
};

class ReadReadyCanceller {
 public:
  explicit ReadReadyCanceller(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    ctx.awaitReadReady();
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ++*calls_;
    ctx.pipeline()
        ->context(read_ready_target_static_tag)
        ->cancelAwaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* calls_;
};

class ReadReadyTarget {
 public:
  explicit ReadReadyTarget(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    ctx.awaitReadReady();
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {
    ++*calls_;
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* calls_;
};

class ReentrantReadReadyHandler {
 public:
  explicit ReentrantReadReadyHandler(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    ctx.awaitReadReady();
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ++*calls_;
    if (*calls_ == 1) {
      ctx.pipeline()->onReadReady();
    }
    ctx.cancelAwaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* calls_;
};

class ReentrantCloseHandler {
 public:
  ReentrantCloseHandler(int* inactiveCalls, int* removedCalls)
      : inactiveCalls_(inactiveCalls), removedCalls_(removedCalls) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context& ctx) noexcept {
    ++*removedCalls_;
    ctx.close();
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context& ctx) noexcept {
    ++*inactiveCalls_;
    ctx.close();
  }
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* inactiveCalls_;
  int* removedCalls_;
};

TEST(StaticPipelineTest, RoutesAndOwnsNonMovableHandlers) {
  folly::EventBase eventBase;
  EvbHeadHandler head;
  EvbTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline =
      StaticPipelineBuilder<EvbHeadHandler, EvbTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<EvbTraceHandler>(first_static_tag, &trace, "first")
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
          .build();

  static_assert(
      !std::is_polymorphic_v<std::remove_reference_t<decltype(*pipeline)>>);
  EXPECT_EQ(pipeline->handlerCount(), 2);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  pipeline->sendException(first_static_tag, {});
  EXPECT_EQ(tail.exceptionCount(), 1);
  pipeline->sendException(fnv1a_hash("missing"), {});
  EXPECT_EQ(tail.exceptionCount(), 1);
  pipeline->close();

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "first.added",
          "second.added",
          "first.active",
          "second.active",
          "first.read",
          "second.read",
          "second.write",
          "first.write",
          "first.exception",
          "second.exception",
          "second.inactive",
          "first.inactive",
          "second.removed",
          "first.removed"}));
  EXPECT_EQ(tail.readCount(), 1);
  EXPECT_EQ(head.writeCount(), 1);
}

TEST(StaticPipelineTest, DestructionDeactivatesActiveHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  {
    auto pipeline =
        StaticPipelineBuilder<
            StaticHeadHandler,
            StaticTailHandler,
            TestAllocator>()
            .setExecutionDomain(EvbExecutionDomain(eventBase))
            .setHead(&head)
            .setTail(&tail)
            .setAllocator(&allocator)
            .addNextDuplex<TraceHandler>(first_static_tag, &trace, "handler")
            .build();
    pipeline->activate();
  }

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "handler.added",
          "handler.active",
          "handler.inactive",
          "handler.removed"}));
}

TEST(StaticPipelineTest, ReentrantCloseRemovesHandlersOnce) {
  enum class Teardown { Close, DestroyActive, DeferActive, DeferInactive };
  for (const auto teardown :
       {Teardown::Close,
        Teardown::DestroyActive,
        Teardown::DeferActive,
        Teardown::DeferInactive}) {
    SCOPED_TRACE(static_cast<int>(teardown));
    folly::EventBase eventBase;
    StaticHeadHandler head;
    StaticTailHandler tail;
    TestAllocator allocator;
    int inactiveCalls = 0;
    int removedCalls = 0;

    auto pipeline =
        StaticPipelineBuilder<
            StaticHeadHandler,
            StaticTailHandler,
            TestAllocator>()
            .setExecutionDomain(EvbExecutionDomain(eventBase))
            .setHead(&head)
            .setTail(&tail)
            .setAllocator(&allocator)
            .addNextInbound<ReentrantCloseHandler>(
                reentrant_close_static_tag, &inactiveCalls, &removedCalls)
            .build();

    const bool active = teardown != Teardown::DeferInactive;
    if (active) {
      pipeline->activate();
    }
    if (teardown == Teardown::Close) {
      pipeline->close();
    } else if (teardown == Teardown::DestroyActive) {
      pipeline.reset();
    } else {
      using Pipeline = std::remove_reference_t<decltype(*pipeline)>;
      Pipeline::Guard guard(pipeline.get());
      pipeline.reset();
      EXPECT_EQ(inactiveCalls, 0);
      EXPECT_EQ(removedCalls, 0);
    }

    EXPECT_EQ(inactiveCalls, active ? 1 : 0);
    EXPECT_EQ(removedCalls, 1);
  }
}

TEST(StaticPipelineTest, ReadReadyCallbackCanCancelNextHandler) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int cancellerCalls = 0;
  int targetCalls = 0;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<ReadReadyTarget>(
                          read_ready_target_static_tag, &targetCalls)
                      .addNextInbound<ReadReadyCanceller>(
                          read_ready_canceller_static_tag, &cancellerCalls)
                      .build();

  pipeline->onReadReady();

  EXPECT_EQ(cancellerCalls, 1);
  EXPECT_EQ(targetCalls, 0);
}

TEST(StaticPipelineTest, DefersReentrantReadReadyDispatch) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int calls = 0;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<ReentrantReadReadyHandler>(
                          read_ready_reentrant_static_tag, &calls)
                      .build();

  pipeline->onReadReady();

  EXPECT_EQ(calls, 1);
  EXPECT_FALSE(pipeline->hasPendingReadReady());
}

TEST(StaticPipelineTest, ReadReadyWakesHandlersFromTailToHead) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<AwaitBeforeForwardReader>(
          first_erased_static_tag.id, &readiness, "erased"));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<AwaitBeforeForwardReader>(
                          first_static_tag, &readiness, "first")
                      .addStaticHandlers(std::move(erasedHandlers))
                      .addNextInbound<AwaitBeforeForwardReader>(
                          second_static_tag, &readiness, "last")
                      .build();

  // The read reaches the handlers from the head toward the tail, so they arm
  // in the order first, erased, last.
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  EXPECT_THAT(readiness, ElementsAre("last", "erased", "first"));
}

TEST(StaticPipelineTest, FreedHandlerLetsHandlerBelowReadInSamePass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<ReadOnReadyHandler>(first_static_tag, &results)
          .addNextInbound<BlockedUntilReadReadyHandler>(second_static_tag)
          .build();

  // The reader below arms before the blocked handler does.
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Backpressure));
  pipeline->onReadReady();

  EXPECT_THAT(
      std::tuple(results, tail.readCount(), pipeline->hasPendingReadReady()),
      Eq(std::tuple(std::vector{Result::Success}, std::size_t{2}, false)));
}

TEST(StaticPipelineTest, ReaderArmedBehindThePassWakesInTheNextPass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<QueuedReaderHandler>(first_static_tag, &results)
          .addNextInbound<BlockedUntilReadReadyHandler>(second_static_tag)
          .build();
  // The reader below queues two messages. The handler above does not wait when
  // the pass starts.
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Backpressure));
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{2}), Eq(Result::Backpressure));

  // The reader wakes and reads into the handler above, which holds the message
  // and starts to wait behind the pass. The pass does not wake it again and
  // notifies the head.
  pipeline->onReadReady();
  const auto afterPass = std::tuple(
      results,
      tail.readCount(),
      pipeline->hasPendingReadReady(),
      head.readReadyCount());
  // The next pass wakes the handler above and then the reader.
  pipeline->onReadReady();

  EXPECT_THAT(
      std::tuple(
          afterPass,
          results,
          tail.readCount(),
          pipeline->hasPendingReadReady(),
          head.readReadyCount()),
      Eq(std::tuple(
          std::tuple(
              std::vector{Result::Backpressure},
              std::size_t{0},
              true,
              std::size_t{1}),
          std::vector{Result::Backpressure, Result::Success},
          std::size_t{2},
          false,
          std::size_t{2})));
}

TEST(StaticPipelineTest, ReaderThatArmsAgainInItsCallbackWakesOncePerPass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::size_t wakes = 0;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<ArmsAgainWhenWokenReader>(first_static_tag, &wakes)
          .build();

  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  EXPECT_THAT(
      std::tuple(wakes, head.readReadyCount(), pipeline->hasPendingReadReady()),
      Eq(std::tuple(std::size_t{1}, std::size_t{1}, true)));
}

TEST(StaticPipelineTest, ReaderArmedBelowThePassWakesInIt) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  ReadReadyRecordingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      ReadReadyRecordingStaticHead,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<AwaitBeforeForwardReader>(
                          first_static_tag, &readiness, "below")
                      .addNextInbound<ArmsTheReaderBelowHandler>(
                          second_static_tag, &readiness)
                      .build();
  pipeline->context(second_static_tag)->awaitReadReady();

  // The handler above makes the handler below wait during the pass, and the
  // pass wakes it before the head.
  pipeline->onReadReady();

  EXPECT_THAT(readiness, ElementsAre("above", "below", "head"));
}

TEST(StaticPipelineTest, ReadReadyCallbackThatClosesPipelineSkipsHead) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<ClosesOnReadReadyReader>(first_static_tag)
                      .build();
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  // After close the head endpoint may be gone, so the pass must not call it.
  EXPECT_THAT(head.readReadyCount(), Eq(std::size_t{0}));
}

TEST(StaticPipelineTest, ReadReadyWakesHandlerBelowOneThatStaysArmed) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<AwaitBeforeForwardReader>(
                          first_static_tag, &readiness, "below")
                      .addNextInbound<StaysArmedReader>(
                          second_static_tag, &readiness, "above")
                      .build();

  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  // The handler above stays armed, and the handler below and the head still
  // wake in the same pass.
  EXPECT_THAT(
      std::tuple(readiness, head.readReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"above", "below"}, std::size_t{1})));
}

TEST(StaticPipelineTest, ErasedHandlersDestroyOwnersExactlyOnce) {
  int destructions = 0;
  {
    std::vector<detail::ErasedStaticHandler> handlers;
    handlers.reserve(1);
    handlers.push_back(
        detail::makeErasedStaticHandler<DestructionCountingHandler>(
            first_erased_static_tag.id, &destructions));
    handlers.push_back(
        detail::makeErasedStaticHandler<DestructionCountingHandler>(
            second_erased_static_tag.id, &destructions));
    EXPECT_EQ(destructions, 0);

    auto replacement =
        detail::makeErasedStaticHandler<DestructionCountingHandler>(
            first_static_tag.id, &destructions);
    handlers.front() = std::move(replacement);
    EXPECT_EQ(destructions, 1);
  }
  EXPECT_EQ(destructions, 3);
}

TEST(StaticPipelineTest, SplicesErasedHandlersInOrder) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased-first"));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, &trace, "erased-second"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextDuplex<TraceHandler>(
              second_static_tag, &trace, "typed-second")
          .build();

  EXPECT_EQ(pipeline->handlerCount(), 4);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  pipeline->close();

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "typed-first.added",     "erased-first.added",
          "erased-second.added",   "typed-second.added",
          "typed-first.active",    "erased-first.active",
          "erased-second.active",  "typed-second.active",
          "typed-first.read",      "erased-first.read",
          "erased-second.read",    "typed-second.read",
          "typed-second.write",    "erased-second.write",
          "erased-first.write",    "typed-first.write",
          "typed-second.inactive", "erased-second.inactive",
          "erased-first.inactive", "typed-first.inactive",
          "typed-second.removed",  "erased-second.removed",
          "erased-first.removed",  "typed-first.removed"}));
}

template <typename>
using SegmentTraceHandler = TraceHandler;

TEST(StaticPipelineTest, SplicesTypedSegmentAsLogicalHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              first_erased_static_tag.id, &trace, "segment-first")
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              second_erased_static_tag.id, &trace, "segment-second")
          .build());

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticSegments(std::move(segments))
          .addNextDuplex<TraceHandler>(
              second_static_tag, &trace, "typed-second")
          .build();

  static_assert(sizeof(detail::StaticSegmentContext<void, 0>) == sizeof(void*));
  EXPECT_EQ(pipeline->handlerCount(), 4);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(
      pipeline->sendRead(second_erased_static_tag, TypeErasedBox{1}),
      Result::Success);
  pipeline->close();

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "typed-first.added",      "segment-first.added",
          "segment-second.added",   "typed-second.added",
          "typed-first.active",     "segment-first.active",
          "segment-second.active",  "typed-second.active",
          "typed-first.read",       "segment-first.read",
          "segment-second.read",    "typed-second.read",
          "typed-second.write",     "segment-second.write",
          "segment-first.write",    "typed-first.write",
          "segment-second.read",    "typed-second.read",
          "typed-second.inactive",  "segment-second.inactive",
          "segment-first.inactive", "typed-first.inactive",
          "typed-second.removed",   "segment-second.removed",
          "segment-first.removed",  "typed-first.removed"}));
}

TEST(StaticPipelineTest, SplicesErasedHandlerAsSingletonSegment) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              first_erased_static_tag.id, &trace, "typed-segment")
          .build());
  segments.push_back(makeErasedStaticHandlerSegment(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, &trace, "erased-handler")));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "before")
          .addStaticSegments(std::move(segments))
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "after")
          .build();

  EXPECT_EQ(pipeline->handlerCount(), 4);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  pipeline->fireException(
      folly::make_exception_wrapper<std::runtime_error>("test exception"));
  pipeline->close();

  EXPECT_EQ(tail.exceptionCount(), 1);
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "before.added",
          "typed-segment.added",
          "erased-handler.added",
          "after.added",
          "before.active",
          "typed-segment.active",
          "erased-handler.active",
          "after.active",
          "before.read",
          "typed-segment.read",
          "erased-handler.read",
          "after.read",
          "after.write",
          "erased-handler.write",
          "typed-segment.write",
          "before.write",
          "before.exception",
          "typed-segment.exception",
          "erased-handler.exception",
          "after.exception",
          "after.inactive",
          "erased-handler.inactive",
          "typed-segment.inactive",
          "before.inactive",
          "after.removed",
          "erased-handler.removed",
          "typed-segment.removed",
          "before.removed"}));
}

TEST(StaticPipelineTest, TargetsHandlersWithoutCrossingSplice) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased-first"));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, &trace, "erased-second"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextDuplex<TraceHandler>(
              second_static_tag, &trace, "typed-second")
          .build();

  trace.clear();
  EXPECT_EQ(
      pipeline->sendRead(second_static_tag, TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(trace, (std::vector<std::string>{"typed-second.read"}));

  trace.clear();
  EXPECT_EQ(
      pipeline->sendWrite(
          first_static_tag, erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(trace, (std::vector<std::string>{"typed-first.write"}));

  trace.clear();
  pipeline->sendException(second_static_tag, {});
  EXPECT_EQ(trace, (std::vector<std::string>{"typed-second.exception"}));

  trace.clear();
  EXPECT_EQ(
      pipeline->sendRead(first_erased_static_tag, TypeErasedBox{1}),
      Result::Success);
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "erased-first.read", "erased-second.read", "typed-second.read"}));

  trace.clear();
  EXPECT_EQ(
      pipeline->sendWrite(
          second_erased_static_tag, erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "erased-second.write", "erased-first.write", "typed-first.write"}));

  trace.clear();
  pipeline->sendException(first_erased_static_tag, {});
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "erased-first.exception",
          "erased-second.exception",
          "typed-second.exception"}));
}

TEST(StaticPipelineTest, ReportsLogicalHandlerIndicesAcrossSplice) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  std::size_t tailIndex = 0;
  IndexRecordingTail tail(&tailIndex);
  TestAllocator allocator;
  std::size_t firstIndex = 0;
  std::size_t erasedIndex = 0;
  std::size_t secondIndex = 0;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<IndexRecordingHandler>(
          first_erased_static_tag.id, &erasedIndex));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          IndexRecordingTail,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<IndexRecordingHandler>(first_static_tag, &firstIndex)
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextDuplex<IndexRecordingHandler>(second_static_tag, &secondIndex)
          .build();

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(firstIndex, 0);
  EXPECT_EQ(erasedIndex, 1);
  EXPECT_EQ(secondIndex, 2);
  EXPECT_EQ(tailIndex, 3);
}

TEST(StaticPipelineTest, TypedDeactivateDoesNotCrossSplice) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<DeactivateOnReadHandler>(first_static_tag, &trace)
          .addStaticHandlers(std::move(erasedHandlers))
          .build();

  pipeline->activate();
  trace.clear();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(trace, (std::vector<std::string>{"typed.read", "typed.inactive"}));
}

TEST(StaticPipelineTest, EventsHonorOrderAcrossErasedHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<int> order;
  order.reserve(4);
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<OrderedPublisher>(
          first_erased_static_tag.id, &order, 2));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<OrderedSubscriber>(
          second_erased_static_tag.id, &order, 3));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<OrderedSubscriber>(first_static_tag, &order, 1)
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextInbound<OrderedSubscriber>(second_static_tag, &order, 4)
          .build();

  auto publisher = PipelineRef(*pipeline).bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  EXPECT_THAT(order, ElementsAre(4, 3, 2, 1));

  order.clear();
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{}), Result::Success);
  EXPECT_THAT(order, ElementsAre(4, 3, 2, 1));
}

TEST(StaticPipelineTest, RejectsDuplicateHandlerIds) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  std::vector<detail::ErasedStaticHandler> duplicateTypedId;
  duplicateTypedId.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_static_tag.id, &trace, "erased"));
  EXPECT_THROW(
      (StaticPipelineBuilder<
           StaticHeadHandler,
           StaticTailHandler,
           TestAllocator>()
           .setExecutionDomain(EvbExecutionDomain(eventBase))
           .setHead(&head)
           .setTail(&tail)
           .setAllocator(&allocator)
           .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed")
           .addStaticHandlers(std::move(duplicateTypedId))
           .build()),
      std::invalid_argument);

  std::vector<detail::ErasedStaticHandler> duplicateErasedIds;
  duplicateErasedIds.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "first"));
  duplicateErasedIds.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "second"));
  auto builder = StaticPipelineBuilder<
      StaticHeadHandler,
      StaticTailHandler,
      TestAllocator>();
  builder.setExecutionDomain(EvbExecutionDomain(eventBase))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator);
  EXPECT_THROW(
      std::move(builder)
          .addStaticHandlers(std::move(duplicateErasedIds))
          .build(),
      std::invalid_argument);
}

TEST(StaticPipelineTest, RejectsMoreThan63Handlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  auto builderWithOneTypedHandler = [&] {
    return StaticPipelineBuilder<
               StaticHeadHandler,
               StaticTailHandler,
               TestAllocator>()
        .setExecutionDomain(EvbExecutionDomain(eventBase))
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator)
        .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed");
  };
  auto buildWithErasedHandlers = [&](std::size_t count) {
    std::vector<detail::ErasedStaticHandler> erasedHandlers;
    erasedHandlers.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      erasedHandlers.push_back(
          detail::makeErasedStaticHandler<TraceHandler>(
              static_cast<HandlerId>(i + 1), &trace, "erased"));
    }
    return builderWithOneTypedHandler()
        .addStaticHandlers(std::move(erasedHandlers))
        .build();
  };
  auto buildWithTwoHandlerSegments = [&](std::size_t count) {
    std::vector<detail::ErasedStaticSegment> segments;
    segments.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      segments.push_back(
          StaticSegmentBuilder<>()
              .addHandler<SegmentTraceHandler>(
                  static_cast<HandlerId>(2 * i + 1), &trace, "segment")
              .addHandler<SegmentTraceHandler>(
                  static_cast<HandlerId>(2 * i + 2), &trace, "segment")
              .build());
    }
    return builderWithOneTypedHandler()
        .addStaticSegments(std::move(segments))
        .build();
  };

  EXPECT_THAT(buildWithErasedHandlers(62)->handlerCount(), Eq(63));
  EXPECT_THAT(
      [&] { buildWithErasedHandlers(63); }, Throws<std::length_error>());
  EXPECT_THAT(buildWithTwoHandlerSegments(31)->handlerCount(), Eq(63));
  EXPECT_THAT(
      [&] { buildWithTwoHandlerSegments(32); }, Throws<std::length_error>());
}

template <typename>
using SegmentInboundAwaitingWriteReady = InboundAwaitingWriteReady;
template <typename>
using SegmentOutboundAwaitingReadReady = OutboundAwaitingReadReady;
template <typename>
using SegmentInboundResponder = InboundResponder;
template <typename>
using SegmentOutboundResponder = OutboundResponder;

// Calls use(builder, erased, segment) and returns its result. Every pipeline
// that builder() starts shares one EventBase, Head, Tail and allocator, which
// live until use returns.
//
// erased(args...) returns Handler, made from args, as an erased handler.
// segment(args...) returns SegmentHandler, made from args, inside a segment.
template <
    typename Handler,
    template <typename> class SegmentHandler,
    typename Head = StaticHeadHandler,
    typename Tail = StaticTailHandler,
    typename Use>
auto withStaticForms(Use use) {
  folly::EventBase eventBase;
  Head head;
  Tail tail;
  TestAllocator allocator;

  const auto builder = [&] {
    return StaticPipelineBuilder<Head, Tail, TestAllocator>()
        .setExecutionDomain(EvbExecutionDomain(eventBase))
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator);
  };
  const auto erased = [](auto... args) {
    std::vector<detail::ErasedStaticHandler> erasedHandlers;
    erasedHandlers.push_back(
        detail::makeErasedStaticHandler<Handler>(
            first_erased_static_tag.id, args...));
    return erasedHandlers;
  };
  const auto segment = [](auto... args) {
    std::vector<detail::ErasedStaticSegment> segments;
    segments.push_back(
        StaticSegmentBuilder<>()
            .addHandler<SegmentHandler>(second_erased_static_tag.id, args...)
            .build());
    return segments;
  };

  return use(builder, erased, segment);
}

// Sends one read through Handler as a typed and an erased handler in one
// pipeline, and through SegmentHandler inside a segment in another. Returns
// each result and whether each pipeline then waits for write ready.
template <typename Handler, template <typename> class SegmentHandler>
std::tuple<Result, bool, Result, bool> readThroughStaticForms() {
  return withStaticForms<Handler, SegmentHandler>(
      [](auto builder, auto erased, auto segment) {
        const auto typedAndErased =
            builder()
                .template addNextInbound<Handler>(first_static_tag)
                .addStaticHandlers(erased())
                .build();
        const auto segmented = builder().addStaticSegments(segment()).build();

        // Braced initialization evaluates the calls from left to right.
        return std::tuple{
            typedAndErased->fireRead(TypeErasedBox{1}),
            typedAndErased->hasPendingWriteReady(),
            segmented->fireRead(TypeErasedBox{1}),
            segmented->hasPendingWriteReady()};
      });
}

// The same as readThroughStaticForms() for the write side: sends one write and
// returns whether each pipeline then waits for read ready.
template <typename Handler, template <typename> class SegmentHandler>
std::tuple<Result, bool, Result, bool> writeThroughStaticForms() {
  return withStaticForms<Handler, SegmentHandler>(
      [](auto builder, auto erased, auto segment) {
        const auto typedAndErased =
            builder()
                .template addNextOutbound<Handler>(first_static_tag)
                .addStaticHandlers(erased())
                .build();
        const auto segmented = builder().addStaticSegments(segment()).build();

        // Braced initialization evaluates the calls from left to right.
        return std::tuple{
            typedAndErased->fireWrite(erase_and_box(folly::IOBuf::create(0))),
            typedAndErased->hasPendingReadReady(),
            segmented->fireWrite(erase_and_box(folly::IOBuf::create(0))),
            segmented->hasPendingReadReady()};
      });
}

// A handler without onWriteReady() cannot wait for it, as a typed handler, as
// an erased one or inside a segment.
TEST(StaticPipelineTest, HandlerWithoutWriteReadyCallbackCannotAwaitIt) {
  EXPECT_THAT(
      (readThroughStaticForms<
          InboundAwaitingWriteReady,
          SegmentInboundAwaitingWriteReady>()),
      Eq(std::tuple{Result::Success, false, Result::Success, false}));
}

// A handler without onReadReady() cannot wait for it, as a typed handler, as
// an erased one or inside a segment.
TEST(StaticPipelineTest, HandlerWithoutReadReadyCallbackCannotAwaitIt) {
  EXPECT_THAT(
      (writeThroughStaticForms<
          OutboundAwaitingReadReady,
          SegmentOutboundAwaitingReadReady>()),
      Eq(std::tuple{Result::Success, false, Result::Success, false}));
}

// A head endpoint that takes every write and answers Backpressure.
class BackpressureStaticHead : public StaticHeadHandler {
 public:
  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&&) noexcept {
    return Result::Backpressure;
  }
};

// A tail endpoint that takes every read and answers Backpressure.
class BackpressureStaticTail : public StaticTailHandler {
 public:
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    return Result::Backpressure;
  }
};

// Builds three pipelines: one with the typed handler that addTyped adds, one
// with Handler as an erased handler, and one with SegmentHandler inside a
// segment. Calls send and then wake on each pipeline, and returns the events
// that each handler records.
template <
    typename Head,
    typename Tail,
    typename Handler,
    template <typename> class SegmentHandler,
    typename AddTyped,
    typename Send,
    typename Wake>
std::array<std::vector<std::string>, 3> sendAndWakeInStaticForms(
    AddTyped addTyped, Send send, Wake wake) {
  return withStaticForms<Handler, SegmentHandler, Head, Tail>(
      [&](auto builder, auto erased, auto segment) {
        const auto sendAndWake = [&](auto pipeline) {
          send(*pipeline);
          wake(*pipeline);
        };
        std::array<std::vector<std::string>, 3> events;

        sendAndWake(addTyped(builder(), &events[0]).build());
        sendAndWake(builder().addStaticHandlers(erased(&events[1])).build());
        sendAndWake(builder().addStaticSegments(segment(&events[2])).build());
        return events;
      });
}

// The head endpoint takes the write and answers Backpressure, so the handler
// waits. The write-ready pass that the transport starts when it frees wakes it.
// This holds for a typed handler, an erased one and one inside a segment.
TEST(StaticPipelineTest, InboundOnlyHandlerWaitsForWriteReady) {
  const std::vector<std::string> waitAndWake{
      "write backpressure", "write ready"};

  EXPECT_THAT(
      (sendAndWakeInStaticForms<
          BackpressureStaticHead,
          StaticTailHandler,
          InboundResponder,
          SegmentInboundResponder>(
          [](auto builder, std::vector<std::string>* events) {
            return std::move(builder).template addNextInbound<InboundResponder>(
                first_static_tag, events);
          },
          [](auto& pipeline) {
            EXPECT_THAT(
                pipeline.fireRead(TypeErasedBox{1}), Eq(Result::Success));
          },
          [](auto& pipeline) { pipeline.onWriteReady(); })),
      ElementsAre(waitAndWake, waitAndWake, waitAndWake));
}

// The tail endpoint takes the read and answers Backpressure, so the handler
// waits until a read-ready pass. This holds for a typed handler, an erased one
// and one inside a segment.
TEST(StaticPipelineTest, OutboundOnlyHandlerWaitsForReadReady) {
  const std::vector<std::string> waitAndWake{"read backpressure", "read ready"};

  EXPECT_THAT(
      (sendAndWakeInStaticForms<
          StaticHeadHandler,
          BackpressureStaticTail,
          OutboundResponder,
          SegmentOutboundResponder>(
          [](auto builder, std::vector<std::string>* events) {
            return std::move(builder)
                .template addNextOutbound<OutboundResponder>(
                    first_static_tag, events);
          },
          [](auto& pipeline) {
            EXPECT_THAT(
                pipeline.fireWrite(erase_and_box(folly::IOBuf::create(0))),
                Eq(Result::Success));
          },
          [](auto& pipeline) { pipeline.onReadReady(); })),
      ElementsAre(waitAndWake, waitAndWake, waitAndWake));
}

// A head that waits on every write but has no onWriteReady().
class ArmingHeadWithoutWriteReady : public StaticHeadHandler {
 public:
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&&) noexcept {
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
};

TEST(StaticPipelineTest, HeadWithoutWriteReadyCallbackCannotAwaitIt) {
  folly::EventBase eventBase;
  ArmingHeadWithoutWriteReady head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      ArmingHeadWithoutWriteReady,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(pipeline->hasPendingWriteReady(), tail.writeReadyCount()),
      Eq(std::tuple(false, std::size_t{1})));
}

template <typename>
using SegmentWriter = AwaitBeforeForwardHandler;

// A segment handler waits at its place in the pipeline, after the typed
// handlers and the segments before it.
TEST(StaticPipelineTest, WriteReadyWakesSegmentHandlersFromHeadToTail) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentWriter>(
              first_erased_static_tag.id, &readiness, "segment1-a")
          .addHandler<SegmentWriter>(
              second_erased_static_tag.id, &readiness, "segment1-b")
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentWriter>(
              third_erased_static_tag.id, &readiness, "segment2")
          .build());

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          first_static_tag, &readiness, "first")
                      .addStaticSegments(std::move(segments))
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "last")
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  EXPECT_THAT(
      readiness,
      ElementsAre("first", "segment1-a", "segment1-b", "segment2", "last"));
}

template <typename>
using SegmentReader = AwaitBeforeForwardReader;

// Inside a static segment, an outbound handler can wait for write ready, and an
// inbound handler can wait for read ready.
TEST(StaticPipelineTest, SegmentHandlersAwaitReady) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentWriter>(
              first_erased_static_tag.id, &readiness, "writer")
          .addHandler<SegmentReader>(
              second_erased_static_tag.id, &readiness, "reader")
          .build());
  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addStaticSegments(std::move(segments))
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onWriteReady();
  pipeline->onReadReady();

  EXPECT_THAT(readiness, ElementsAre("writer", "reader"));
}

TEST(StaticPipelineTest, StaticHandlersDispatchReadyAndEvents) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int readyCalls = 0;
  int eventValue = 0;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<ReadyHandler>(
          ready_static_tag.id, &readyCalls));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<SubscriberHandler>(
          subscriber_static_tag.id, &eventValue));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<PublisherHandler>(publisher_static_tag)
                      .addStaticHandlers(std::move(erasedHandlers))
                      .build();

  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  EXPECT_TRUE(pipeline->hasPendingWriteReady());
  pipeline->onWriteReady();
  EXPECT_EQ(readyCalls, 1);
  EXPECT_FALSE(pipeline->hasPendingWriteReady());

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(eventValue, 17);

  auto publisher = pipeline->bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  EXPECT_EQ(eventValue, 23);
}

TEST(StaticPipelineTest, ExposesTypedState) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto builder = StaticPipelineBuilder<
                     StaticHeadHandler,
                     StaticTailHandler,
                     TestAllocator>()
                     .setExecutionDomain(EvbExecutionDomain(eventBase))
                     .setHead(&head)
                     .setTail(&tail)
                     .setAllocator(&allocator)
                     .addState<PipelineState>();
  auto pipeline =
      std::move(builder)
          .template addNextDuplexTemplate<StatefulHandler>(state_static_tag)
          .build();

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{2}), Result::Success);
  EXPECT_EQ(tail.readCount(), 2);
  EXPECT_EQ(pipeline->state<PipelineState>().reads, 2);
}

TEST(StaticPipelineTest, DispatchesReadyAndTypedEvents) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int readyCalls = 0;
  int eventValue = 0;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<ReadyHandler>(ready_static_tag, &readyCalls)
          .addNextInbound<PublisherHandler>(publisher_static_tag)
          .addNextInbound<SubscriberHandler>(subscriber_static_tag, &eventValue)
          .build();

  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  EXPECT_TRUE(pipeline->hasPendingWriteReady());
  pipeline->onWriteReady();
  EXPECT_EQ(readyCalls, 1);
  EXPECT_FALSE(pipeline->hasPendingWriteReady());

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(eventValue, 17);

  auto publisher = pipeline->bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  EXPECT_EQ(eventValue, 23);
}

TEST(StaticPipelineTest, HeadReceivesWriteReadyBeforeHandlers) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      BlockingStaticHead,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          await_before_forward_static_tag, &readiness)
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("head", "handler"));
}

TEST(StaticPipelineTest, HandlersWaitWhileHeadStaysBlocked) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  head.staysBlocked = true;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      BlockingStaticHead,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          await_before_forward_static_tag, &readiness)
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("head", "head", "handler"));
}

TEST(StaticPipelineTest, WriteReadyWakesHandlersFromHeadToTail) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<AwaitBeforeForwardHandler>(
          first_erased_static_tag.id, &readiness, "erased"));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          first_static_tag, &readiness, "first")
                      .addStaticHandlers(std::move(erasedHandlers))
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "last")
                      .build();

  // The write reaches the handlers from the tail toward the head, so they arm
  // in the order last, erased, first.
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("first", "erased", "last"));
}

TEST(StaticPipelineTest, FreedHandlerLetsHandlerAboveWriteInSamePass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<BlockedUntilReadyHandler>(first_static_tag)
          .addNextOutbound<WriteOnReadyHandler>(second_static_tag, &results)
          .build();

  // The writer above arms before the blocked handler does.
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(results, head.writeCount(), pipeline->hasPendingWriteReady()),
      Eq(std::tuple(std::vector{Result::Success}, std::size_t{2}, false)));
}

TEST(StaticPipelineTest, HandlerArmedBehindThePassWakesInTheNextPass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<BlockedUntilReadyHandler>(first_static_tag)
          .addNextOutbound<QueuedWriterHandler>(second_static_tag, &results)
          .build();
  // The writer above queues two messages. The handler below does not wait
  // when the pass starts.
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));

  // The writer wakes and writes into the handler below, which holds the
  // message and starts to wait behind the pass. The pass does not wake it
  // again and notifies the tail.
  pipeline->onWriteReady();
  const auto afterPass = std::tuple(
      results,
      head.writeCount(),
      pipeline->hasPendingWriteReady(),
      tail.writeReadyCount());
  // The next pass wakes the handler below and then the writer.
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(
          afterPass,
          results,
          head.writeCount(),
          pipeline->hasPendingWriteReady(),
          tail.writeReadyCount()),
      Eq(std::tuple(
          std::tuple(
              std::vector{Result::Backpressure},
              std::size_t{0},
              true,
              std::size_t{1}),
          std::vector{Result::Backpressure, Result::Success},
          std::size_t{2},
          false,
          std::size_t{2})));
}

TEST(StaticPipelineTest, HandlerThatArmsAgainInItsCallbackWakesOncePerPass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::size_t wakes = 0;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<ArmsAgainWhenWokenHandler>(first_static_tag, &wakes)
          .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(
          wakes, tail.writeReadyCount(), pipeline->hasPendingWriteReady()),
      Eq(std::tuple(std::size_t{1}, std::size_t{1}, true)));
}

TEST(StaticPipelineTest, HandlerArmedAboveThePassWakesInIt) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  WriteReadyRecordingStaticTail tail(&readiness);
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      WriteReadyRecordingStaticTail,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<ArmsTheHandlerAboveHandler>(
                          first_static_tag, &readiness)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "above")
                      .build();
  pipeline->context(first_static_tag)->awaitWriteReady();

  // The handler below makes the handler above wait during the pass, and the
  // pass wakes it before the tail.
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("below", "above", "tail"));
}

TEST(StaticPipelineTest, WriteReadyWakesHandlerAboveOneThatStaysArmed) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<StaysArmedHandler>(
                          first_static_tag, &readiness, "below")
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "above")
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  // The handler below stays armed, and the handler above and the tail still
  // wake in the same pass.
  EXPECT_THAT(
      std::tuple(readiness, tail.writeReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"below", "above"}, std::size_t{1})));
}

TEST(StaticPipelineTest, NestedWriteReadyWakesAHandlerThatStaysArmedAgain) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<NestedWriteReadyHandler>(
                          first_static_tag, &readiness, "nested")
                      .addNextOutbound<ArmedForOnePassHandler>(
                          second_static_tag, &readiness, "armed")
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  // The nested request runs as a second pass after the first one. The handler
  // that stays armed through the first pass wakes again in the second, and the
  // tail hears of each pass.
  EXPECT_THAT(
      std::tuple(readiness, tail.writeReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"nested", "armed", "armed"},
          std::size_t{2})));
}

TEST(StaticPipelineTest, PassStopsWhenAHandlerMakesTheHeadWaitAgain) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          BlockingStaticHead,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<WriteOnReadyHandler>(first_static_tag, &results)
          .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  // The handler's write from its callback makes the head wait again, so the
  // pass ends before the tail.
  EXPECT_THAT(
      std::tuple(readiness, results, tail.writeReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"head"},
          std::vector{Result::Backpressure},
          std::size_t{0})));
}

TEST(StaticPipelineTest, WriteReadyRequestedDuringAPassThatStopsIsDropped) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline =
      StaticPipelineBuilder<
          BlockingStaticHead,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<NestedWriteReadyThenWriteHandler>(first_static_tag)
          .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  // The handler's write makes the head wait again, which stops the pass. The
  // pass that the handler asked for is dropped, so the head keeps waiting for
  // the next transport call and the tail hears nothing.
  EXPECT_THAT(
      std::tuple(
          readiness, tail.writeReadyCount(), pipeline->hasPendingWriteReady()),
      Eq(std::tuple(std::vector<std::string>{"head"}, std::size_t{0}, true)));
}

TEST(StaticPipelineTest, WriteReadyCallbackThatClosesPipelineSkipsTail) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<ClosesOnWriteReadyHandler>(first_static_tag)
          .build();
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  // After close the tail endpoint may be gone, so the pass must not call it.
  EXPECT_THAT(tail.writeReadyCount(), Eq(std::size_t{0}));
}

template <typename Endpoint, std::size_t Padding, std::size_t Alignment>
struct alignas(Alignment) PaddedEndpoint : Endpoint {
  std::array<std::byte, Padding> padding{};
};

struct alignas(64) PipelineLayoutState {
  std::byte value{};
};

template <
    typename StateTuple,
    typename Policy,
    typename Head = StaticHeadHandler,
    typename Tail = StaticTailHandler,
    typename Allocator = TestAllocator>
consteval bool hasPipelineLayout(
    std::size_t resourcesSize,
    std::size_t pipelineSize,
    std::size_t alignment) {
  using Pipeline = detail::StaticPipelineImpl<
      Head,
      Tail,
      Allocator,
      StateTuple,
      detail::NoErasedStaticHandlers,
      Policy,
      detail::StaticHandlerSpec<
          StaticTeardownHandler,
          first_static_tag.id,
          detail::StaticHandlerDirection::Inbound>>;
  return sizeof(void*) != 8 ||
      (sizeof(typename Pipeline::Resources) == resourcesSize &&
       sizeof(Pipeline) == pipelineSize && alignof(Pipeline) == alignment);
}

// Layouts are pinned for the 64-bit ABI, including resource tail padding that
// the enclosing pipeline can reuse through [[no_unique_address]].
using BorrowedLayoutPolicy = detail::StaticPipelinePolicy<>;
using OwnedLayoutPolicy = detail::StaticPipelinePolicy<true, true, true>;
static_assert(hasPipelineLayout<std::tuple<>, BorrowedLayoutPolicy>(32, 80, 8));
static_assert(
    hasPipelineLayout<std::tuple<std::byte>, BorrowedLayoutPolicy>(40, 88, 8));
static_assert(hasPipelineLayout<std::tuple<std::size_t>, BorrowedLayoutPolicy>(
    40, 88, 8));
static_assert(
    hasPipelineLayout<std::tuple<PipelineLayoutState>, BorrowedLayoutPolicy>(
        128, 192, 64));
static_assert(hasPipelineLayout<std::tuple<>, OwnedLayoutPolicy>(112, 160, 8));
static_assert(
    hasPipelineLayout<std::tuple<std::byte>, OwnedLayoutPolicy>(120, 168, 8));
static_assert(
    hasPipelineLayout<std::tuple<std::size_t>, OwnedLayoutPolicy>(120, 168, 8));
static_assert(
    hasPipelineLayout<std::tuple<PipelineLayoutState>, OwnedLayoutPolicy>(
        192, 256, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<true>,
              PaddedEndpoint<StaticHeadHandler, 1, 64>>(192, 192, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<false, true>,
              StaticHeadHandler,
              PaddedEndpoint<StaticTailHandler, 1, 64>>(192, 192, 64));
static_assert(hasPipelineLayout<
              std::tuple<std::byte>,
              detail::StaticPipelinePolicy<false, false, true>,
              StaticHeadHandler,
              StaticTailHandler,
              PaddedEndpoint<TestAllocator, 1, 64>>(128, 192, 64));
static_assert(
    hasPipelineLayout<
        std::tuple<>,
        detail::StaticPipelinePolicy<false, false, false, true>>(64, 112, 8));

template <typename Head, typename Tail, typename Allocator>
auto makeBorrowedStoragePipeline(
    folly::EventBase& eventBase, Head& head, Tail& tail, Allocator& allocator) {
  return StaticPipelineBuilder<Head, Tail, Allocator>()
      .setExecutionDomain(EvbExecutionDomain(eventBase))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addState<PipelineState>()
      .template addNextDuplexTemplate<StatefulHandler>(state_static_tag)
      .build();
}

template <typename Head, typename Tail, typename Allocator>
void expectBorrowedStorage(
    std::size_t expectedSize,
    std::size_t expectedAlignment,
    const char* description) {
  SCOPED_TRACE(description);
  folly::EventBase eventBase;
  Head head;
  Tail tail;
  Allocator allocator;
  auto pipeline = makeBorrowedStoragePipeline(eventBase, head, tail, allocator);

  EXPECT_EQ(sizeof(*pipeline), expectedSize);
  EXPECT_EQ(
      alignof(typename decltype(pipeline)::element_type), expectedAlignment);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
  EXPECT_EQ(pipeline->template state<PipelineState>().reads, 1);
  EXPECT_EQ(head.writeCount(), 1);
  EXPECT_EQ(tail.readCount(), 1);
  auto buffer = pipeline->allocate(7);
  ASSERT_NE(buffer, nullptr);
  EXPECT_EQ(allocator.allocationCount(), 1);
}

TEST(StaticPipelineTest, BorrowedComponentSizeAndAlignmentDoNotGrowPipeline) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline = makeBorrowedStoragePipeline(eventBase, head, tail, allocator);
  constexpr auto expectedSize = sizeof(*pipeline);
  constexpr auto expectedAlignment =
      alignof(typename decltype(pipeline)::element_type);

  expectBorrowedStorage<
      PaddedEndpoint<StaticHeadHandler, 4096, alignof(StaticHeadHandler)>,
      StaticTailHandler,
      TestAllocator>(expectedSize, expectedAlignment, "large borrowed head");
  expectBorrowedStorage<
      StaticHeadHandler,
      PaddedEndpoint<StaticTailHandler, 4096, alignof(StaticTailHandler)>,
      TestAllocator>(expectedSize, expectedAlignment, "large borrowed tail");
  expectBorrowedStorage<
      StaticHeadHandler,
      StaticTailHandler,
      PaddedEndpoint<TestAllocator, 4096, alignof(TestAllocator)>>(
      expectedSize, expectedAlignment, "large borrowed allocator");
  expectBorrowedStorage<
      PaddedEndpoint<StaticHeadHandler, 1, 64>,
      StaticTailHandler,
      TestAllocator>(
      expectedSize, expectedAlignment, "overaligned borrowed head");
  expectBorrowedStorage<
      StaticHeadHandler,
      PaddedEndpoint<StaticTailHandler, 1, 64>,
      TestAllocator>(
      expectedSize, expectedAlignment, "overaligned borrowed tail");
  expectBorrowedStorage<
      StaticHeadHandler,
      StaticTailHandler,
      PaddedEndpoint<TestAllocator, 1, 64>>(
      expectedSize, expectedAlignment, "overaligned borrowed allocator");
}

template <typename Tail, typename Allocator>
auto makeOwnedHeadStoragePipeline(
    folly::EventBase& eventBase, Tail& tail, Allocator& allocator) {
  return StaticPipelineBuilder<OwnedStaticHead, Tail, Allocator>()
      .setExecutionDomain(EvbExecutionDomain(eventBase))
      .emplaceHead(42, std::string("owned"))
      .setTail(&tail)
      .setAllocator(&allocator)
      .template addState<PipelineState>()
      .template addNextDuplexTemplate<StatefulHandler>(state_static_tag)
      .build();
}

TEST(StaticPipelineTest, OwnedHeadDoesNotReserveBorrowedCompanionStorage) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  PaddedEndpoint<StaticTailHandler, 4096, 64> largeTail;
  PaddedEndpoint<TestAllocator, 4096, 64> largeAllocator;
  {
    auto pipeline = makeOwnedHeadStoragePipeline(eventBase, tail, allocator);
    auto largePipeline =
        makeOwnedHeadStoragePipeline(eventBase, largeTail, largeAllocator);
    EXPECT_EQ(sizeof(*pipeline), sizeof(*largePipeline));
    EXPECT_EQ(
        alignof(typename decltype(pipeline)::element_type),
        alignof(typename decltype(largePipeline)::element_type));
    EXPECT_EQ(largePipeline->fireRead(TypeErasedBox{17}), Result::Success);
    EXPECT_EQ(largePipeline->fireWrite(TypeErasedBox{23}), Result::Success);
    EXPECT_EQ(largePipeline->state<PipelineState>().reads, 1);
    EXPECT_EQ(largeTail.readCount(), 1);
    auto buffer = largePipeline->allocate(7);
    ASSERT_NE(buffer, nullptr);
    EXPECT_EQ(largeAllocator.allocationCount(), 1);
    EXPECT_EQ(OwnedStaticHead::constructions, 2);
    EXPECT_EQ(OwnedStaticHead::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 2);
}

// === Owning setters (emplaceHead / emplaceTail / emplaceAllocator) ===

TEST(StaticPipelineTest, EmplacedHeadIsOwnedAndDestroyedWithPipeline) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  {
    auto pipeline = StaticPipelineBuilder<
                        OwnedStaticHead,
                        StaticTailHandler,
                        TestAllocator>()
                        .setExecutionDomain(EvbExecutionDomain(eventBase))
                        .emplaceHead()
                        .setTail(&tail)
                        .setAllocator(&allocator)
                        .build();
    EXPECT_EQ(OwnedStaticHead::constructions, 1);
    EXPECT_EQ(OwnedStaticHead::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
}

TEST(StaticPipelineTest, ExternalTailWithPrivateDestructorRemainsCallerOwned) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  auto tail = PrivateDestructorStaticTail::create();
  TestAllocator allocator;
  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      PrivateDestructorStaticTail,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(tail.get())
                      .setAllocator(&allocator)
                      .build();

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  pipeline.reset();
  EXPECT_EQ(tail->readCount(), 1);
}

TEST(StaticPipelineTest, EmplacedTailIsOwnedAndDestroyedWithPipeline) {
  OwnedStaticTail::reset();
  folly::EventBase eventBase;
  StaticHeadHandler head;
  TestAllocator allocator;
  {
    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        OwnedStaticTail,
                        TestAllocator>()
                        .setExecutionDomain(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .emplaceTail()
                        .setAllocator(&allocator)
                        .build();
    EXPECT_EQ(OwnedStaticTail::constructions, 1);
    EXPECT_EQ(OwnedStaticTail::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticTail::destructions, 1);
}

TEST(StaticPipelineTest, EmplacedAllocatorIsOwnedAndDestroyedWithPipeline) {
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  {
    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        StaticTailHandler,
                        OwnedStaticAllocator>()
                        .setExecutionDomain(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .setTail(&tail)
                        .emplaceAllocator()
                        .build();
    EXPECT_EQ(OwnedStaticAllocator::destructions, 0);
  }
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
}

TEST(StaticPipelineTest, EmplaceForwardsConstructorArguments) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .emplaceHead(42, std::string("codec"))
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  ASSERT_NE(OwnedStaticHead::lastConstructed, nullptr);
  EXPECT_EQ(OwnedStaticHead::lastConstructed->id(), 42);
  EXPECT_EQ(OwnedStaticHead::lastConstructed->name(), "codec");
}

TEST(StaticPipelineTest, EmplaceForwardsMoveOnlyConstructorArgument) {
  OwnedStaticHead::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .emplaceHead(std::make_unique<int>(7))
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  ASSERT_NE(OwnedStaticHead::lastConstructed, nullptr);
  EXPECT_EQ(OwnedStaticHead::lastConstructed->id(), 7);
}

TEST(StaticPipelineTest, OwnedAllocatorDestroyedAfterHandlers) {
  OwnedStaticAllocator::reset();
  staticTeardownLog().clear();
  folly::EventBase eventBase;
  {
    auto pipeline =
        StaticPipelineBuilder<
            StaticHeadHandler,
            StaticTailHandler,
            OwnedStaticAllocator>()
            .setExecutionDomain(EvbExecutionDomain(eventBase))
            .emplaceHead()
            .emplaceTail()
            .emplaceAllocator()
            .addNextInbound<StaticTeardownHandler>(first_static_tag)
            .addNextInbound<StaticTeardownHandler>(second_static_tag)
            .build();
  }

  const auto& log = staticTeardownLog();
  ASSERT_FALSE(log.empty());
  EXPECT_EQ(log.back(), "allocator");
  EXPECT_EQ(std::count(log.begin(), log.end(), "allocator"), 1);
  EXPECT_EQ(std::count(log.begin(), log.end(), "handler"), 2);
}

TEST(StaticPipelineTest, MixedOwnedAndExternalComponents) {
  OwnedStaticHead::reset();
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  StaticTailHandler tail;
  OwnedStaticAllocator externalAllocator;
  const auto baselineDestructions = OwnedStaticAllocator::destructions;
  {
    auto pipeline = StaticPipelineBuilder<
                        OwnedStaticHead,
                        StaticTailHandler,
                        OwnedStaticAllocator>()
                        .setExecutionDomain(EvbExecutionDomain(eventBase))
                        .emplaceHead()
                        .setTail(&tail)
                        .setAllocator(&externalAllocator)
                        .build();
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
  EXPECT_EQ(OwnedStaticAllocator::destructions, baselineDestructions);
}

TEST(StaticPipelineTest, SetterAfterEmplaceDropsDeferredConstruction) {
  folly::EventBase eventBase;
  OwnedStaticHead externalHead;
  OwnedStaticHead::reset();
  StaticTailHandler tail;
  TestAllocator allocator;
  auto pipeline =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .emplaceHead(99, std::string("dropped"))
          .setHead(&externalHead)
          .setTail(&tail)
          .setAllocator(&allocator)
          .build();
  EXPECT_EQ(OwnedStaticHead::constructions, 0);
}

TEST(StaticPipelineTest, InlineAllocatorConstructedWithoutHeap) {
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  {
    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        StaticTailHandler,
                        OwnedStaticAllocator>()
                        .setExecutionDomain(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .setTail(&tail)
                        .emplaceAllocator()
                        .build();
    EXPECT_EQ(OwnedStaticAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
}

TEST(StaticPipelineTest, ExplicitOwnershipDefersLvalueConstructorArguments) {
  OwnedStaticHead::reset();
  OwnedStaticTail::reset();
  OwnedStaticAllocator::reset();
  folly::EventBase eventBase;
  {
    auto builder = StaticPipelineBuilder<
                       OwnedStaticHead,
                       OwnedStaticTail,
                       OwnedStaticAllocator>()
                       .withHeadOwnership()
                       .withTailOwnership()
                       .withAllocatorOwnership();
    builder.setExecutionDomain(EvbExecutionDomain(eventBase));
    {
      std::string name("deferred");
      builder.emplaceHead(42, name);
      name = "changed";
    }
    builder.emplaceTail();
    builder.emplaceAllocator();
    EXPECT_EQ(OwnedStaticHead::constructions, 0);
    EXPECT_EQ(OwnedStaticTail::constructions, 0);

    auto pipeline = std::move(builder).build();
    ASSERT_NE(OwnedStaticHead::lastConstructed, nullptr);
    EXPECT_EQ(OwnedStaticHead::lastConstructed->id(), 42);
    EXPECT_EQ(OwnedStaticHead::lastConstructed->name(), "deferred");
    EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
    EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
    EXPECT_EQ(OwnedStaticAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
  EXPECT_EQ(OwnedStaticTail::destructions, 1);
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
}

TEST(StaticPipelineTest, LvalueSetterDropsDeferredOwnership) {
  folly::EventBase eventBase;
  OwnedStaticHead externalHead(7, std::string("caller"));
  OwnedStaticHead::reset();
  StaticTailHandler tail;
  TestAllocator allocator;
  auto builder =
      StaticPipelineBuilder<OwnedStaticHead, StaticTailHandler, TestAllocator>()
          .withHeadOwnership();
  builder.setExecutionDomain(EvbExecutionDomain(eventBase))
      .setHead(&externalHead)
      .setTail(&tail)
      .setAllocator(&allocator);
  builder.emplaceHead(99, std::string("dropped"));
  builder.setHead(&externalHead);

  auto pipeline = std::move(builder).build();
  EXPECT_EQ(OwnedStaticHead::constructions, 0);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
  pipeline.reset();
  EXPECT_EQ(OwnedStaticHead::destructions, 0);
  EXPECT_EQ(externalHead.id(), 7);
  EXPECT_EQ(externalHead.name(), "caller");
}

struct ReplaceSecondHandler {
  using Tags = std::tuple<decltype(second_static_tag)>;

  template <typename Builder>
  static auto add(
      Builder&& builder,
      decltype(second_static_tag) tag,
      std::vector<std::string>* trace,
      const char*) {
    return std::forward<Builder>(builder).template addNextDuplex<TraceHandler>(
        tag, trace, "replacement");
  }
};

struct InsertBeforeSecondHandler {
  using Tags = std::tuple<decltype(second_static_tag)>;

  template <typename Builder>
  static auto add(
      Builder&& builder,
      decltype(second_static_tag) tag,
      std::vector<std::string>* trace,
      const char* name) {
    return std::forward<Builder>(builder)
        .template addNextDuplex<TraceHandler>(
            inserted_static_tag, trace, "inserted")
        .template addNextDuplex<TraceHandler>(tag, trace, name);
  }
};

template <typename Overrides>
auto buildTracePipeline(
    folly::EventBase& eventBase,
    StaticHeadHandler& head,
    StaticTailHandler& tail,
    TestAllocator& allocator,
    std::vector<std::string>& trace) {
  return StaticPipelineBuilder<
             StaticHeadHandler,
             StaticTailHandler,
             TestAllocator>()
      .setExecutionDomain(EvbExecutionDomain(eventBase))
      .setHead(&head)
      .setTail(&tail)
      .setAllocator(&allocator)
      .template withHandlerOverrides<Overrides>()
      .template addNextDuplex<TraceHandler>(first_static_tag, &trace, "first")
      .template addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
      .build();
}

TEST(StaticPipelineTest, HandlerOverridesReplaceHandlerWithSameTag) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline = buildTracePipeline<ReplaceSecondHandler>(
      eventBase, head, tail, allocator, trace);
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(pipeline->handlerCount(), Eq(2));
  EXPECT_THAT(
      trace,
      ElementsAre(
          "first.added",
          "replacement.added",
          "first.read",
          "replacement.read"));
}

TEST(StaticPipelineTest, HandlerOverridesInsertHandlerBesideReplacedOne) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline = buildTracePipeline<InsertBeforeSecondHandler>(
      eventBase, head, tail, allocator, trace);
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(pipeline->handlerCount(), Eq(3));
  EXPECT_THAT(
      trace,
      ElementsAre(
          "first.added",
          "inserted.added",
          "second.added",
          "first.read",
          "inserted.read",
          "second.read"));
}

struct RenameFirstAndSecondHandlers {
  using Tags =
      std::tuple<decltype(first_static_tag), decltype(second_static_tag)>;

  template <typename Builder, typename Tag>
  static auto add(
      Builder&& builder,
      Tag tag,
      std::vector<std::string>* trace,
      const char* name) {
    return std::forward<Builder>(builder).template addNextDuplex<TraceHandler>(
        tag, trace, std::string(name) + "-replacement");
  }
};

TEST(StaticPipelineTest, HandlerOverridesReplaceHandlersAroundAKeptOne) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .withHandlerOverrides<RenameFirstAndSecondHandlers>()
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "first")
          .addNextDuplex<TraceHandler>(inserted_static_tag, &trace, "kept")
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
          .build();
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(
      trace,
      ElementsAre(
          "first-replacement.added",
          "kept.added",
          "second-replacement.added",
          "first-replacement.read",
          "kept.read",
          "second-replacement.read"));
}

struct DoubleStatefulHandler {
  using Tags = std::tuple<decltype(state_static_tag)>;

  template <typename Builder>
  static auto add(Builder&& builder, decltype(state_static_tag) tag) {
    return std::forward<Builder>(builder)
        .template addNextDuplexTemplate<StatefulHandler>(inserted_static_tag)
        .template addNextDuplexTemplate<StatefulHandler>(tag);
  }
};

TEST(StaticPipelineTest, HandlerOverridesReplaceTemplateHandler) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>()
                      .setExecutionDomain(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addState<PipelineState>()
                      .withHandlerOverrides<DoubleStatefulHandler>()
                      .addNextDuplexTemplate<StatefulHandler>(state_static_tag)
                      .build();
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));

  EXPECT_THAT(pipeline->state<PipelineState>().reads, Eq(2));
}

TEST(StaticPipelineTest, HandlerOverridesStayOutOfPipelineType) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto plain =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>()
          .setExecutionDomain(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "first")
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
          .build();
  auto withoutOverrides = buildTracePipeline<NoHandlerOverrides>(
      eventBase, head, tail, allocator, trace);
  auto replaced = buildTracePipeline<ReplaceSecondHandler>(
      eventBase, head, tail, allocator, trace);

  EXPECT_THAT(
      (std::is_same_v<decltype(plain), decltype(withoutOverrides)>), IsTrue());
  EXPECT_THAT((std::is_same_v<decltype(plain), decltype(replaced)>), IsTrue());
}

class ForwardingPolicyTail : public StaticTailHandler {
 public:
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
};

TEST(StaticPipelineTest, StoragePoliciesSurviveStateAndHandlerRebinding) {
  OwnedStaticHead::reset();
  OwnedStaticAllocator::reset();
  staticTeardownLog().clear();
  folly::EventBase eventBase;
  StaticHeadHandler peerHead;
  StaticTailHandler peerTail;
  TestAllocator peerAllocator;
  auto peer = StaticPipelineBuilder<
                  StaticHeadHandler,
                  StaticTailHandler,
                  TestAllocator>()
                  .setExecutionDomain(EvbExecutionDomain(eventBase))
                  .setHead(&peerHead)
                  .setTail(&peerTail)
                  .setAllocator(&peerAllocator)
                  .build();
  ForwardingPolicyTail tail;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              first_erased_static_tag.id, &trace, "segment")
          .build());
  struct PolicyReadAdapter {
    PipelineRef peer;
    Result adaptRead(TypeErasedBox&& message) noexcept {
      return peer.fireRead(std::move(message));
    }
  } adapter{PipelineRef(*peer)};
  {
    auto pipeline =
        StaticPipelineBuilder<
            OwnedStaticHead,
            ForwardingPolicyTail,
            OwnedStaticAllocator>()
            .setExecutionDomain(EvbExecutionDomain(eventBase))
            .emplaceHead(42, std::string("owned"))
            .setTail(&tail)
            .emplaceAllocator()
            .withBinding()
            .addState<PipelineState>()
            .withHandlerOverrides<DoubleStatefulHandler>()
            .addNextDuplexTemplate<StatefulHandler>(state_static_tag)
            .addStaticSegments(std::move(segments))
            .addNextDuplex<TraceHandler>(second_static_tag, &trace, "after")
            .build();
    ASSERT_TRUE(pipeline->adaptRead(adapter));
    trace.clear();

    EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
    EXPECT_EQ(pipeline->state<PipelineState>().reads, 2);
    EXPECT_EQ(peerTail.readCount(), 1);
    EXPECT_THAT(trace, ElementsAre("segment.read", "after.read"));
    EXPECT_EQ(pipeline->fireWrite(TypeErasedBox{23}), Result::Success);
    EXPECT_THAT(
        trace,
        ElementsAre(
            "segment.read", "after.read", "after.write", "segment.write"));
    EXPECT_EQ(OwnedStaticHead::constructions, 1);
    EXPECT_EQ(OwnedStaticAllocator::heapAllocations, 0);
  }
  EXPECT_EQ(OwnedStaticHead::destructions, 1);
  EXPECT_EQ(OwnedStaticAllocator::destructions, 1);
  ASSERT_FALSE(staticTeardownLog().empty());
  EXPECT_EQ(staticTeardownLog().back(), "allocator");
}

struct DomainTrace {
  std::vector<PrivateEventBaseDomain*> domains;
  int posted = 0;
};

class DomainTraceHandler : public TraceHandler {
 public:
  DomainTraceHandler(
      std::vector<std::string>* trace,
      std::string name,
      DomainTrace* domainTrace)
      : TraceHandler(trace, std::move(name)), domainTrace_(domainTrace) {}

  template <typename Context>
  void handlerAdded(Context& context) noexcept {
    if constexpr (requires { context.executionDomain(); }) {
      static_assert(std::same_as<
                    decltype(context.executionDomain()),
                    PrivateEventBaseDomain&>);
      domainTrace_->domains.push_back(&context.executionDomain());
    } else {
      domainTrace_->domains.push_back(
          &context.pipeline()
               .template executionDomain<PrivateEventBaseDomain>());
    }
    EXPECT_FALSE(context.inRunningDomainThread());
    context.post(
        [&context, trace = domainTrace_, count = std::make_unique<int>(1)] {
          EXPECT_TRUE(context.inRunningDomainThread());
          trace->posted += *count;
        });
    TraceHandler::handlerAdded(context);
  }

 private:
  DomainTrace* domainTrace_;
};

template <typename Context>
class DomainSegmentTraceHandler : public DomainTraceHandler {
 public:
  using DomainTraceHandler::DomainTraceHandler;
};

class DomainTailHandler : public StaticTailHandler {
 public:
  explicit DomainTailHandler(PrivateEventBaseDomain*& domain) noexcept
      : domain_(domain) {}

  template <typename Context>
  Result onRead(Context& context, TypeErasedBox&& message) noexcept {
    static_assert(std::same_as<
                  decltype(context.executionDomain()),
                  PrivateEventBaseDomain&>);
    domain_ = &context.executionDomain();
    return StaticTailHandler::onRead(context, std::move(message));
  }

 private:
  PrivateEventBaseDomain*& domain_;
};

TEST(StaticPipelineTest, ConcreteDomainSurvivesRebindingAndSegmentErasure) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  PrivateEventBaseDomain* tailDomain = nullptr;
  DomainTailHandler tail(tailDomain);
  TestAllocator allocator;
  std::vector<std::string> trace;
  DomainTrace domainTrace;

  auto factory =
      StaticSegmentBuilder()
          .addHandler<DomainSegmentTraceHandler>(
              second_erased_static_tag.id, &trace, "segment", &domainTrace)
          .seal();
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(makeErasedStaticHandlerSegment(
      detail::makeErasedStaticHandler<DomainTraceHandler>(
          first_erased_static_tag.id, &trace, "erased", &domainTrace)));
  segments.push_back(factory.build());
  auto pipeline = [&] {
    auto builder = StaticPipelineBuilder<
                       StaticHeadHandler,
                       DomainTailHandler,
                       TestAllocator>::
                       forExecutionDomain(PrivateEventBaseDomain(eventBase))
                           .setHead(&head)
                           .setTail(&tail)
                           .setAllocator(&allocator);
    return std::move(builder)
        .addState<int>(7)
        .withHandlerOverrides<NoHandlerOverrides>()
        .addNextDuplex<DomainTraceHandler>(
            first_static_tag, &trace, "typed", &domainTrace)
        .addStaticSegments(std::move(segments))
        .build();
  }();

  ASSERT_EQ(domainTrace.domains.size(), 3);
  for (auto* domain : domainTrace.domains) {
    EXPECT_EQ(domain, &pipeline->executionDomain());
  }
  EXPECT_EQ(
      &pipeline->context(first_static_tag)->executionDomain(),
      &pipeline->executionDomain());
  EXPECT_EQ(pipeline->executionDomain(), PrivateEventBaseDomain(eventBase));
  EXPECT_EQ(pipeline->eventBase(), nullptr);
  EXPECT_EQ(pipeline->state<int>(), 7);
  EXPECT_EQ(domainTrace.posted, 0);
  eventBase.loopOnce();
  EXPECT_EQ(domainTrace.posted, 3);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(tailDomain, &pipeline->executionDomain());
}

TEST(StaticPipelineTest, NullLegacyEventBaseClearsValueBinding) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  SimpleBufferAllocator allocator;
  auto builder = StaticPipelineBuilder<StaticHeadHandler, StaticTailHandler>();
  builder.setExecutionDomain(EvbExecutionDomain(eventBase));
  builder.setHead(&head).setTail(&tail).setAllocator(&allocator);
  builder.setEventBase(nullptr);
  EXPECT_THROW(std::move(builder).build(), std::runtime_error);
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

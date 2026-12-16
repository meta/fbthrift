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

/**
 * Request Metadata Deserialization Benchmark
 *
 * Measures the performance gain of eliminating the
 * make_unique<RequestRpcMetadata> (~150B) heap allocation per inbound request.
 *
 * Compares two paths:
 * - HeapAlloc (old): deserialize metadata from frame -> make_unique -> extract
 *   fields -> discard. This was the old handler + channel path.
 * - StackOnly (new): deserialize metadata on stack from frame -> extract fields
 *   directly. This is the merged ThriftServerChannel path.
 *
 * Both paths deserialize from the same pre-built frames, so the comparison
 * isolates the cost of the heap allocation and indirection.
 */

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include <folly/Benchmark.h>
#include <folly/CPortability.h>
#include <folly/init/Init.h>
#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <folly/lang/Align.h>
#include <folly/portability/Asm.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/BufferAllocator.h>
#include <thrift/lib/cpp2/fast_thrift/frame/read/FrameParser.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/FrameWriter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ServerRequestMetadataPool.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/RequestMetadata.h>
#include <thrift/lib/cpp2/op/Clear.h>
#include <thrift/lib/cpp2/protocol/BinaryProtocol.h>
#include <thrift/lib/thrift/gen-cpp2/RpcMetadata_types.h>

using namespace folly;
using namespace apache::thrift::fast_thrift::channel_pipeline;
using namespace apache::thrift::fast_thrift::frame::read;
using namespace apache::thrift::fast_thrift::frame::write;

namespace {

using apache::thrift::fast_thrift::thrift::ServerRequestMetadataPool;

// =============================================================================
// Helpers
// =============================================================================

SimpleBufferAllocator g_allocator;

BytesPtr copyBuffer(folly::StringPiece s) {
  auto buf = g_allocator.allocate(s.size());
  std::memcpy(buf->writableData(), s.data(), s.size());
  buf->append(s.size());
  return buf;
}

ParsedFrame createRequestFrame(
    const apache::thrift::RequestRpcMetadata& metadata) {
  apache::thrift::BinaryProtocolWriter writer;
  folly::IOBufQueue queue(folly::IOBufQueue::cacheChainLength());
  writer.setOutput(&queue);
  metadata.write(&writer);

  auto buf = serialize(
      RequestResponseHeader{.streamId = 1},
      queue.move(),
      copyBuffer("payload"));
  return parseFrame(std::move(buf));
}

// =============================================================================
// Metadata templates
// =============================================================================

apache::thrift::RequestRpcMetadata createMinimalMetadata() {
  apache::thrift::RequestRpcMetadata metadata;
  metadata.name() = "testMethod";
  metadata.kind() = apache::thrift::RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE;
  metadata.protocol() = apache::thrift::ProtocolId::BINARY;
  return metadata;
}

apache::thrift::RequestRpcMetadata createTypicalMetadata() {
  apache::thrift::RequestRpcMetadata metadata;
  metadata.name() = "testMethod";
  metadata.kind() = apache::thrift::RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE;
  metadata.protocol() = apache::thrift::ProtocolId::BINARY;
  metadata.clientTimeoutMs() = 10000;
  metadata.queueTimeoutMs() = 5000;

  auto& headers = metadata.otherMetadata().ensure();
  headers["request_id"] = "abc123";
  headers["trace_id"] = "trace-456";
  headers["client_name"] = "benchmark_client";

  return metadata;
}

apache::thrift::RequestRpcMetadata createLargeMetadata() {
  apache::thrift::RequestRpcMetadata metadata;
  metadata.name() = "testMethodWithLongName";
  metadata.kind() = apache::thrift::RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE;
  metadata.protocol() = apache::thrift::ProtocolId::BINARY;
  metadata.clientTimeoutMs() = 10000;
  metadata.queueTimeoutMs() = 5000;

  auto& headers = metadata.otherMetadata().ensure();
  for (int i = 0; i < 20; ++i) {
    headers[fmt::format("header_{}", i)] = fmt::format("value_{}", i);
  }

  return metadata;
}

// =============================================================================
// Benchmark implementations
// =============================================================================

/**
 * Old path: deserialize metadata from frame, heap-allocate via make_unique,
 * extract fields through the pointer indirection, then discard.
 */
void benchHeapAlloc(
    size_t iters, const apache::thrift::RequestRpcMetadata& metadataTemplate) {
  BenchmarkSuspender suspender;

  std::vector<ParsedFrame> frames;
  frames.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    frames.push_back(createRequestFrame(metadataTemplate));
  }

  suspender.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    auto& frame = frames[i];

    // Deserialize
    apache::thrift::RequestRpcMetadata metadata;
    apache::thrift::BinaryProtocolReader reader;
    reader.setInput(frame.metadataCursor());
    metadata.read(&reader);

    // Heap allocate (simulates old make_unique into CompactVariant)
    auto heapMeta = std::make_unique<apache::thrift::RequestRpcMetadata>(
        std::move(metadata));

    // Extract fields through pointer (simulates channel consumption)
    doNotOptimizeAway(heapMeta->name());
    doNotOptimizeAway(heapMeta->kind());
    doNotOptimizeAway(heapMeta->protocol());
  }

  suspender.rehire();
}

/**
 * New path: deserialize metadata directly on the stack from the frame,
 * extract fields with no indirection. Zero heap allocation.
 */
void benchStackOnly(
    size_t iters, const apache::thrift::RequestRpcMetadata& metadataTemplate) {
  BenchmarkSuspender suspender;

  std::vector<ParsedFrame> frames;
  frames.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    frames.push_back(createRequestFrame(metadataTemplate));
  }

  suspender.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    auto& frame = frames[i];

    // Deserialize directly on stack (no heap alloc)
    apache::thrift::RequestRpcMetadata metadata;
    apache::thrift::BinaryProtocolReader reader;
    reader.setInput(frame.metadataCursor());
    metadata.read(&reader);

    // Extract fields directly (no pointer indirection)
    doNotOptimizeAway(metadata.name());
    doNotOptimizeAway(metadata.kind());
    doNotOptimizeAway(metadata.protocol());
  }

  suspender.rehire();
}

template <bool Pooled>
FOLLY_ALWAYS_INLINE void decodeAndRecycleServerMetadata(
    const ParsedFrame& frame, ServerRequestMetadataPool* pool) {
  using namespace apache::thrift::fast_thrift;
  auto metadata = thrift::makeServerRequestMetadata(Pooled ? pool : nullptr);
  apache::thrift::BinaryProtocolReader reader;
  reader.setInput(frame.metadataCursor());
  metadata->read(&reader);
  doNotOptimizeAway(metadata->name());
  doNotOptimizeAway(metadata->kind());
  doNotOptimizeAway(metadata->protocol());
  if constexpr (Pooled) {
    pool->give(metadata);
  }
}

void benchServerMetadata(
    size_t iters,
    const apache::thrift::RequestRpcMetadata& metadataTemplate,
    uint32_t poolLimit) {
  BenchmarkSuspender suspender;

  std::vector<ParsedFrame> frames;
  frames.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    frames.push_back(createRequestFrame(metadataTemplate));
  }
  auto pool = poolLimit != 0
      ? std::make_unique<ServerRequestMetadataPool>(poolLimit)
      : nullptr;
  auto* const metadataPool = pool.get();

  suspender.dismiss();

  if (metadataPool != nullptr) {
    for (const auto& frame : frames) {
      decodeAndRecycleServerMetadata<true>(frame, metadataPool);
    }
  } else {
    for (const auto& frame : frames) {
      decodeAndRecycleServerMetadata<false>(frame, nullptr);
    }
  }

  suspender.rehire();
}

// Shared worker pool with three-phase synchronization so interleaved
// --bm_mode adaptive benchmarks never contend with idle workers or time
// futex wakeups:
//   1. Untimed: wake only the first activeWorkers threads via condition
//      variable and wait until all activeWorkers reach the start line.
//   2. Timed: dismiss BenchmarkSuspender, release goGen_, and wait for
//      doneCount_ == activeWorkers, then rehire BenchmarkSuspender.
//   3. Untimed: wait until all activeWorkers have re-parked on the condition
//      variable so 0 worker threads remain runnable for the next benchmark.
class ServerMetadataWorkers {
 public:
  static constexpr unsigned kMaxWorkers = 180;

  explicit ServerMetadataWorkers(unsigned maxWorkers)
      : maxWorkers_(maxWorkers) {
    workers_.reserve(maxWorkers);
    const auto minimal = createMinimalMetadata();
    const auto typical = createTypicalMetadata();
    for (unsigned id = 0; id < maxWorkers; ++id) {
      workers_.emplace_back([this,
                             id,
                             minFrame = createRequestFrame(minimal),
                             typFrame = createRequestFrame(typical)] {
        runWorker(id, minFrame, typFrame);
      });
    }
    std::unique_lock<std::mutex> lk(mu_);
    parkedCv_.wait(lk, [&] { return parkedCount_ == maxWorkers_; });
  }

  ServerMetadataWorkers(const ServerMetadataWorkers&) = delete;
  ServerMetadataWorkers& operator=(const ServerMetadataWorkers&) = delete;
  ServerMetadataWorkers(ServerMetadataWorkers&&) = delete;
  ServerMetadataWorkers& operator=(ServerMetadataWorkers&&) = delete;

  ~ServerMetadataWorkers() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stop_ = true;
      ++wakeGen_;
    }
    for (auto& cv : wakeCvs_) {
      cv.notify_all();
    }
    workers_.clear();
  }

  void run(
      unsigned activeWorkers,
      unsigned iterations,
      uint32_t poolLimit,
      bool typical,
      BenchmarkSuspender& suspender) {
    uint64_t nextGen = 0;
    {
      std::lock_guard<std::mutex> lk(mu_);
      activeWorkers_ = activeWorkers;
      iterations_ = iterations;
      poolLimit_ = poolLimit;
      typical_ = typical;
      readyCount_.store(0, std::memory_order_relaxed);
      doneCount_.store(0, std::memory_order_relaxed);
      parkedCount_ -= activeWorkers;
      nextGen = ++wakeGen_;
    }
    wakeCvs_[0].notify_all();
    if (activeWorkers > 1) {
      wakeCvs_[1].notify_all();
    }
    if (activeWorkers > 32) {
      wakeCvs_[2].notify_all();
    }

    // Phase 1 (untimed): wait for active workers to reach the start line.
    // Acquire pairs with workers' release fetch_add on readyCount_.
    while (readyCount_.load(std::memory_order_acquire) != activeWorkers) {
      folly::asm_volatile_pause();
    }

    // Phase 2 (timed): launch all ready workers together and wait for finish.
    suspender.dismiss();
    // Release pairs with workers' acquire load on goGen_.
    goGen_.store(nextGen, std::memory_order_release);
    // Acquire pairs with workers' release fetch_add on doneCount_.
    while (doneCount_.load(std::memory_order_acquire) != activeWorkers) {
      folly::asm_volatile_pause();
    }
    suspender.rehire();

    // Phase 3 (untimed): ensure all active workers are parked before returning.
    std::unique_lock<std::mutex> lk(mu_);
    parkedCv_.wait(lk, [&] { return parkedCount_ == maxWorkers_; });
  }

 private:
  static size_t bucketFor(unsigned workerId) noexcept {
    if (workerId == 0) {
      return 0;
    }
    return workerId < 32 ? 1 : 2;
  }

  void runWorker(
      unsigned workerId,
      const ParsedFrame& minFrame,
      const ParsedFrame& typFrame) {
    auto& wakeCv = wakeCvs_[bucketFor(workerId)];
    std::unique_ptr<ServerRequestMetadataPool> pool;
    uint32_t currentLimit = 0;
    uint64_t seenGen = 0;
    while (true) {
      unsigned iterations = 0;
      uint32_t poolLimit = 0;
      bool typical = false;
      {
        std::unique_lock<std::mutex> lk(mu_);
        ++parkedCount_;
        if (parkedCount_ == maxWorkers_) {
          parkedCv_.notify_one();
        }
        wakeCv.wait(lk, [&] {
          return stop_ || (wakeGen_ != seenGen && workerId < activeWorkers_);
        });
        if (stop_) {
          return;
        }
        seenGen = wakeGen_;
        iterations = iterations_;
        poolLimit = poolLimit_;
        typical = typical_;
      }

      const auto& frame = typical ? typFrame : minFrame;
      if (poolLimit != 0 && poolLimit != currentLimit) {
        currentLimit = poolLimit;
        pool = std::make_unique<ServerRequestMetadataPool>(currentLimit);
      }
      auto* const metadataPool = poolLimit != 0 ? pool.get() : nullptr;
      if (metadataPool != nullptr) {
        decodeAndRecycleServerMetadata<true>(frame, metadataPool);
      }

      // Release pairs with run()'s acquire load of readyCount_.
      readyCount_.fetch_add(1, std::memory_order_release);
      // Acquire pairs with run()'s release store on goGen_.
      while (goGen_.load(std::memory_order_acquire) != seenGen) {
        folly::asm_volatile_pause();
      }

      if (metadataPool != nullptr) {
        for (unsigned i = 0; i < iterations; ++i) {
          decodeAndRecycleServerMetadata<true>(frame, metadataPool);
        }
      } else {
        for (unsigned i = 0; i < iterations; ++i) {
          decodeAndRecycleServerMetadata<false>(frame, nullptr);
        }
      }
      // Pairs with run()'s acquire load of doneCount_.
      doneCount_.fetch_add(1, std::memory_order_release);
    }
  }

  const unsigned maxWorkers_;
  std::mutex mu_;
  std::array<std::condition_variable, 3> wakeCvs_;
  std::condition_variable parkedCv_;
  uint64_t wakeGen_{0};
  unsigned activeWorkers_{0};
  unsigned parkedCount_{0};
  unsigned iterations_{0};
  uint32_t poolLimit_{0};
  bool typical_{false};
  bool stop_{false};
  alignas(folly::hardware_destructive_interference_size)
      std::atomic<unsigned> readyCount_{0};
  alignas(folly::hardware_destructive_interference_size)
      std::atomic<uint64_t> goGen_{0};
  alignas(folly::hardware_destructive_interference_size)
      std::atomic<unsigned> doneCount_{0};
  std::vector<std::jthread> workers_;
};

// Reports per-worker ns/iter across activeWorkers concurrent workers. Using
// BENCHMARK (rather than BENCHMARK_MULTI scaling niter by activeWorkers) keeps
// folly's single-thread baseline subtraction valid at high worker counts.
void benchServerMetadataWorkers(
    unsigned activeWorkers, unsigned iters, uint32_t poolLimit, bool typical) {
  BenchmarkSuspender suspender;
  static ServerMetadataWorkers workers(ServerMetadataWorkers::kMaxWorkers);
  workers.run(activeWorkers, iters, poolLimit, typical, suspender);
}

enum class Clear { SetFields, OpClear };

/**
 * Recycled-object cost by reset strategy: one object read, consumed and reset
 * per request, the steady state of the per-thread pool.
 */
void benchReset(
    size_t iters,
    const apache::thrift::RequestRpcMetadata& metadataTemplate,
    Clear how) {
  BenchmarkSuspender suspender;
  std::vector<ParsedFrame> frames;
  frames.reserve(iters);
  for (size_t i = 0; i < iters; ++i) {
    frames.push_back(createRequestFrame(metadataTemplate));
  }
  apache::thrift::RequestRpcMetadata metadata;
  suspender.dismiss();

  for (size_t i = 0; i < iters; ++i) {
    apache::thrift::BinaryProtocolReader reader;
    reader.setInput(frames[i].metadataCursor());
    metadata.read(&reader);
    doNotOptimizeAway(metadata.name());
    doNotOptimizeAway(metadata.kind());
    doNotOptimizeAway(metadata.protocol());
    if (how == Clear::SetFields) {
      apache::thrift::fast_thrift::thrift::detail::clearSetFields(metadata);
    } else {
      apache::thrift::op::clear<
          apache::thrift::type::struct_t<apache::thrift::RequestRpcMetadata>>(
          metadata);
    }
  }

  suspender.rehire();
}

BENCHMARK(ResetSetFields_Minimal, iters) {
  benchReset(iters, createMinimalMetadata(), Clear::SetFields);
}

BENCHMARK_RELATIVE(ResetOpClear_Minimal, iters) {
  benchReset(iters, createMinimalMetadata(), Clear::OpClear);
}

BENCHMARK(ResetSetFields_Typical, iters) {
  benchReset(iters, createTypicalMetadata(), Clear::SetFields);
}

BENCHMARK_RELATIVE(ResetOpClear_Typical, iters) {
  benchReset(iters, createTypicalMetadata(), Clear::OpClear);
}

BENCHMARK(ResetSetFields_ManyHeaders, iters) {
  benchReset(iters, createLargeMetadata(), Clear::SetFields);
}

BENCHMARK_RELATIVE(ResetOpClear_ManyHeaders, iters) {
  benchReset(iters, createLargeMetadata(), Clear::OpClear);
}

BENCHMARK_DRAW_LINE();

BENCHMARK(ServerFresh_Minimal, iters) {
  benchServerMetadata(iters, createMinimalMetadata(), 0);
}

BENCHMARK_RELATIVE(ServerRecycled_Minimal, iters) {
  benchServerMetadata(iters, createMinimalMetadata(), 16);
}

BENCHMARK(ServerFresh_Typical, iters) {
  benchServerMetadata(iters, createTypicalMetadata(), 0);
}

BENCHMARK_RELATIVE(ServerRecycled_Typical, iters) {
  benchServerMetadata(iters, createTypicalMetadata(), 16);
}

BENCHMARK_DRAW_LINE();

BENCHMARK(ServerWorkers_1_Minimal_Fresh, iters) {
  benchServerMetadataWorkers(1, iters, 0, false);
}

BENCHMARK_RELATIVE(ServerWorkers_1_Minimal_Pooled, iters) {
  benchServerMetadataWorkers(1, iters, 16, false);
}

BENCHMARK(ServerWorkers_1_Fresh, iters) {
  benchServerMetadataWorkers(1, iters, 0, true);
}

BENCHMARK_RELATIVE(ServerWorkers_1_Pooled, iters) {
  benchServerMetadataWorkers(1, iters, 16, true);
}

BENCHMARK(ServerWorkers_32_Minimal_Fresh, iters) {
  benchServerMetadataWorkers(32, iters, 0, false);
}

BENCHMARK_RELATIVE(ServerWorkers_32_Minimal_Pooled, iters) {
  benchServerMetadataWorkers(32, iters, 16, false);
}

BENCHMARK(ServerWorkers_32_Fresh, iters) {
  benchServerMetadataWorkers(32, iters, 0, true);
}

BENCHMARK_RELATIVE(ServerWorkers_32_Pooled, iters) {
  benchServerMetadataWorkers(32, iters, 16, true);
}

BENCHMARK(ServerWorkers_180_Minimal_Fresh, iters) {
  benchServerMetadataWorkers(180, iters, 0, false);
}

BENCHMARK_RELATIVE(ServerWorkers_180_Minimal_Pooled, iters) {
  benchServerMetadataWorkers(180, iters, 16, false);
}

BENCHMARK(ServerWorkers_180_Fresh, iters) {
  benchServerMetadataWorkers(180, iters, 0, true);
}

BENCHMARK_RELATIVE(ServerWorkers_180_Pooled, iters) {
  benchServerMetadataWorkers(180, iters, 16, true);
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Minimal metadata
// =============================================================================

BENCHMARK(HeapAlloc_Minimal, iters) {
  benchHeapAlloc(iters, createMinimalMetadata());
}

BENCHMARK_RELATIVE(StackOnly_Minimal, iters) {
  benchStackOnly(iters, createMinimalMetadata());
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Typical metadata (3 headers + timeouts)
// =============================================================================

BENCHMARK(HeapAlloc_Typical, iters) {
  benchHeapAlloc(iters, createTypicalMetadata());
}

BENCHMARK_RELATIVE(StackOnly_Typical, iters) {
  benchStackOnly(iters, createTypicalMetadata());
}

BENCHMARK_DRAW_LINE();

// =============================================================================
// Large metadata (20 headers)
// =============================================================================

BENCHMARK(HeapAlloc_ManyHeaders, iters) {
  benchHeapAlloc(iters, createLargeMetadata());
}

BENCHMARK_RELATIVE(StackOnly_ManyHeaders, iters) {
  benchStackOnly(iters, createLargeMetadata());
}

} // namespace

// =============================================================================
// Main
// =============================================================================

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  runBenchmarks();
  return 0;
}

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

// Allocates through std::pmr::memory_resource, as pmr containers do.

#include <atomic>
#include <cstddef>
#include <memory>
#include <memory_resource>
#include <optional>
#include <thread>
#include <vector>

#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <thrift/lib/cpp2/pmr/SynchronizedMonotonicBufferResource.h>

namespace {

constexpr std::size_t kBytes = 32;
constexpr std::size_t kAlign = 8;
// Bounds the memory a candidate holds between releases.
constexpr std::size_t kBatch = 1024;
constexpr std::size_t kAllocationsPerCall = 64;

// Each candidate frees a batch of allocations the cheapest way it can.
struct NewDelete {
  std::pmr::memory_resource* resource() {
    return std::pmr::new_delete_resource();
  }
  void free(const std::vector<void*>& batch) {
    for (void* p : batch) {
      resource()->deallocate(p, kBytes, kAlign);
    }
  }
};

template <class R>
struct Releasing {
  std::pmr::memory_resource* resource() { return &r; }
  void free(const std::vector<void*>&) { r.release(); }
  R r;
};

using Monotonic = Releasing<std::pmr::monotonic_buffer_resource>;
using Synchronized =
    Releasing<apache::thrift::pmr::SynchronizedMonotonicBufferResource>;

// time/iter is per thread with all threads running, so flat across thread
// counts means perfect scaling.
template <class F>
void onThreads(unsigned iters, std::size_t threads, F perThread) {
  folly::BenchmarkSuspender suspender;
  std::atomic<bool> go{false};
  std::vector<std::thread> workers;
  workers.reserve(threads);
  for (std::size_t t = 0; t < threads; ++t) {
    workers.emplace_back([&] {
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      perThread(iters);
    });
  }
  suspender.dismissing([&] {
    go.store(true, std::memory_order_release);
    for (auto& worker : workers) {
      worker.join();
    }
  });
}

template <class Candidate>
void allocateInBatches(Candidate& candidate, unsigned allocations) {
  std::vector<void*> batch;
  batch.reserve(kBatch);
  while (allocations--) {
    batch.push_back(candidate.resource()->allocate(kBytes, kAlign));
    if (batch.size() == kBatch) {
      candidate.free(batch);
      batch.clear();
    }
  }
  candidate.free(batch);
}

template <class Candidate>
void singleThread(unsigned iters) {
  Candidate candidate;
  allocateInBatches(candidate, iters);
}

template <class Candidate>
void perCall(unsigned iters, std::size_t threads) {
  onThreads(iters, threads, [](unsigned calls) {
    std::vector<void*> allocations;
    allocations.reserve(kAllocationsPerCall);
    while (calls--) {
      Candidate candidate;
      for (std::size_t i = 0; i < kAllocationsPerCall; ++i) {
        allocations.push_back(candidate.resource()->allocate(kBytes, kAlign));
      }
      candidate.free(allocations);
      allocations.clear();
    }
  });
}

// Models a worker thread that resumes `live` in-flight requests in turn, each
// with its own resource. SynchronizedMonotonicBufferResource caches 4
// resources per thread, so with more, every allocation misses the cache.
template <class Candidate>
unsigned interleaved(unsigned iters, std::size_t live) {
  std::vector<std::optional<Candidate>> candidates(live);
  std::vector<std::vector<void*>> allocations(live);
  for (auto& perCall : allocations) {
    perCall.reserve(kAllocationsPerCall);
  }
  unsigned calls = 0;
  for (; calls < iters; calls += live) {
    for (auto& candidate : candidates) {
      candidate.emplace();
    }
    for (std::size_t i = 0; i < kAllocationsPerCall; ++i) {
      for (std::size_t c = 0; c < live; ++c) {
        allocations[c].push_back(
            candidates[c]->resource()->allocate(kBytes, kAlign));
      }
    }
    for (std::size_t c = 0; c < live; ++c) {
      candidates[c]->free(allocations[c]);
      candidates[c].reset();
      allocations[c].clear();
    }
  }
  return calls;
}

template <class Candidate>
void shared(unsigned iters, std::size_t threads) {
  std::unique_ptr<Candidate> candidate;
  BENCHMARK_SUSPEND {
    candidate = std::make_unique<Candidate>();
  }
  onThreads(iters, threads, [&](unsigned allocations) {
    for (unsigned i = 0; i < allocations; ++i) {
      folly::doNotOptimizeAway(candidate->resource()->allocate(kBytes, kAlign));
    }
  });
  BENCHMARK_SUSPEND {
    candidate.reset();
  }
}

void perCallNewDelete(unsigned iters, std::size_t threads) {
  perCall<NewDelete>(iters, threads);
}
void perCallMonotonic(unsigned iters, std::size_t threads) {
  perCall<Monotonic>(iters, threads);
}
void perCallSynchronized(unsigned iters, std::size_t threads) {
  perCall<Synchronized>(iters, threads);
}

unsigned interleavedNewDelete(unsigned iters, std::size_t live) {
  return interleaved<NewDelete>(iters, live);
}
unsigned interleavedMonotonic(unsigned iters, std::size_t live) {
  return interleaved<Monotonic>(iters, live);
}
unsigned interleavedSynchronized(unsigned iters, std::size_t live) {
  return interleaved<Synchronized>(iters, live);
}

void sharedSynchronized(unsigned iters, std::size_t threads) {
  shared<Synchronized>(iters, threads);
}

BENCHMARK(singleThreadNewDelete, iters) {
  singleThread<NewDelete>(iters);
}
BENCHMARK_RELATIVE(singleThreadMonotonic, iters) {
  singleThread<Monotonic>(iters);
}
BENCHMARK_RELATIVE(singleThreadSynchronized, iters) {
  singleThread<Synchronized>(iters);
}
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM(perCallNewDelete, 1)
BENCHMARK_RELATIVE_PARAM(perCallMonotonic, 1)
BENCHMARK_RELATIVE_PARAM(perCallSynchronized, 1)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM(perCallNewDelete, 8)
BENCHMARK_RELATIVE_PARAM(perCallMonotonic, 8)
BENCHMARK_RELATIVE_PARAM(perCallSynchronized, 8)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM(perCallNewDelete, 32)
BENCHMARK_RELATIVE_PARAM(perCallMonotonic, 32)
BENCHMARK_RELATIVE_PARAM(perCallSynchronized, 32)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM_MULTI(interleavedNewDelete, 4)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedMonotonic, 4)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedSynchronized, 4)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM_MULTI(interleavedNewDelete, 5)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedMonotonic, 5)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedSynchronized, 5)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM_MULTI(interleavedNewDelete, 16)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedMonotonic, 16)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedSynchronized, 16)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM_MULTI(interleavedNewDelete, 64)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedMonotonic, 64)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedSynchronized, 64)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM_MULTI(interleavedNewDelete, 256)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedMonotonic, 256)
BENCHMARK_RELATIVE_PARAM_MULTI(interleavedSynchronized, 256)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM(sharedSynchronized, 1)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM(sharedSynchronized, 8)
BENCHMARK_DRAW_LINE();
BENCHMARK_PARAM(sharedSynchronized, 32)

} // namespace

int main(int argc, char** argv) {
  const folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}

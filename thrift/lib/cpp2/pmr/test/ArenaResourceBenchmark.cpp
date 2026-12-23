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

#include <thrift/lib/cpp2/pmr/ArenaResource.h>

#include <cstddef>
#include <cstdint>
#include <memory_resource>

#include <folly/Benchmark.h>
#include <folly/BenchmarkUtil.h>
#include <folly/init/Init.h>

namespace {

using apache::thrift::pmr::isArenaResource;

template <class Resource>
std::pmr::memory_resource* resource() {
  static Resource r;
  return &r;
}

void check(std::size_t iters, std::pmr::memory_resource* resource) {
  for (std::size_t i = 0; i < iters; ++i) {
    folly::makeUnpredictable(resource);
    folly::doNotOptimizeAway(isArenaResource(*resource));
  }
}

BENCHMARK_NAMED_PARAM(check, new_delete, std::pmr::new_delete_resource())
BENCHMARK_NAMED_PARAM(
    check, thrift_new_delete, apache::thrift::pmr::new_delete_resource())
BENCHMARK_NAMED_PARAM(
    check, monotonic_buffer, resource<std::pmr::monotonic_buffer_resource>())
BENCHMARK_NAMED_PARAM(
    check, pool, resource<std::pmr::unsynchronized_pool_resource>())

BENCHMARK_DRAW_LINE();

// What a std::pmr::vector<int16_t> of 32 elements does to grow and free its
// buffer.
void allocate(std::size_t iters, std::pmr::memory_resource* resource) {
  for (std::size_t i = 0; i < iters; ++i) {
    folly::makeUnpredictable(resource);
    void* p = resource->allocate(64, alignof(int16_t));
    folly::doNotOptimizeAway(p);
    resource->deallocate(p, 64, alignof(int16_t));
  }
}

BENCHMARK_NAMED_PARAM(allocate, std_new_delete, std::pmr::new_delete_resource())
BENCHMARK_NAMED_PARAM(
    allocate, thrift_new_delete, apache::thrift::pmr::new_delete_resource())

} // namespace

int main(int argc, char** argv) {
  const folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}

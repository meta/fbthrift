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

#ifndef THRIFT_TEST_LOADGEN_RNG_H_
#define THRIFT_TEST_LOADGEN_RNG_H_ 1

#include <cstdint>
#include <random>

namespace apache::thrift::loadgen {

/**
 * A random number generator to use for load tests.
 *
 * We keep one RNG per thread, to avoid having to perform locking when getting
 * random numbers.
 *
 * RNG meets the UniformRandomBitGenerator requirements, so it can be used as
 * the engine for <random> distributions.
 *
 * RNG wraps a pointer to the underlying std::mt19937, so copies of an RNG
 * share and advance the same engine state.
 */
class RNG {
 public:
  using Engine = std::mt19937;
  using result_type = uint32_t;

  RNG(Engine* rng) : rng_(rng) {}

  /**
   * Get the thread-local RNG.
   */
  static RNG& getRNG();

  /**
   * Set the RNG seed.
   *
   * This value is used to pick seeds for new thread-local RNGs.
   * It won't affect thread-local RNGs that have already been created.
   *
   * Note that that the seed value used for each thread-local RNG depends on
   * the order in which the thread-local RNGs are created.  You may not get
   * consistent results across runs if your threads are not initialized in a
   * consistent order.
   */
  static void setGlobalSeed(result_type s);

  /**
   * Re-seed this RNG
   */
  void seed(result_type s) { rng_->seed(s); }

  /**
   * Get a random number.
   */
  result_type operator()() { return static_cast<result_type>((*rng_)()); }

  /**
   * Get the minimum value that can be returned.
   */
  static constexpr result_type min() { return Engine::min(); }

  /**
   * Get the maximum value that can be returned.
   */
  static constexpr result_type max() { return Engine::max(); }

  /*
   * Helper functions to pick random uint32_t values in the closed ranges
   * [0, 9], [0, max] and [min, max]
   */
  static uint32_t getU32();
  static uint32_t getU32(uint32_t max);
  static uint32_t getU32(uint32_t min, uint32_t max);

  /**
   * Helper function to pick random double values in the range [0.0, 1.0)
   */
  static double getReal();

  /**
   * Helper function to pick random double values in the range [min, max)
   */
  static double getReal(double min, double max);

  /**
   * Helper function to pick random values in a log-normal distribution.
   *
   * @param mean The mean value for the log-normal distribution.
   * @param sigma The standard deviation of the log-normal distribution.
   *              (This controls how spread-out the distribution will be.)
   *              If negative, defaults to half the mean.
   *              If mean and sigma give no positive, finite scale for the
   *              underlying normal distribution (for example, when sigma or
   *              mean is zero), the result is mean.
   */
  static double getLogNormal(double mean, double sigma = -1.0);

 private:
  Engine* rng_;
};

} // namespace apache::thrift::loadgen

#endif // THRIFT_TEST_LOADGEN_RNG_H_

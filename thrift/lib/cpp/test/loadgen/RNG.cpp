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

#include <thrift/lib/cpp/test/loadgen/RNG.h>

#include <cmath>
#include <random>

#include <folly/ThreadLocal.h>

namespace apache::thrift::loadgen {

namespace {

// We use seedRNG just to choose seeds for new thread-local RNGs
std::mt19937 seedRNG;

struct RNGImpl {
  RNGImpl() : rng(), rngWrapper(&rng) {
    // Pick a value from seedRNG to seed this new rng
    rng.seed(seedRNG());
  }

  /// The actual RNG
  std::mt19937 rng;

  /**
   * An RNG wrapper object.
   *
   * We store a thread local RNG rather than always creating RNG objects onthe
   * fly so that RNG::getRNG() can return a reference rather than a new object.
   * Distributions take their engine by reference, so this allows callers to
   * pass the result of RNG::getRNG() directly to a distribution, rather than
   * having to create a local RNG object on their stack.
   */
  RNG rngWrapper;
};

folly::ThreadLocal<RNGImpl> threadLocalRNG;

} // unnamed namespace

RNG& RNG::getRNG() {
  return threadLocalRNG.get()->rngWrapper;
}

void RNG::setGlobalSeed(result_type s) {
  seedRNG.seed(s);
}

uint32_t RNG::getU32() {
  std::uniform_int_distribution<uint32_t> distribution(0, 9);
  return distribution(getRNG());
}

uint32_t RNG::getU32(uint32_t max) {
  std::uniform_int_distribution<uint32_t> distribution(0, max);
  return distribution(getRNG());
}

uint32_t RNG::getU32(uint32_t min, uint32_t max) {
  std::uniform_int_distribution<uint32_t> distribution(min, max);
  return distribution(getRNG());
}

double RNG::getReal() {
  std::uniform_real_distribution<double> distribution;
  return distribution(getRNG());
}

double RNG::getReal(double min, double max) {
  std::uniform_real_distribution<double> distribution(min, max);
  return distribution(getRNG());
}

double RNG::getLogNormal(double mean, double sigma) {
  // If the sigma is negative, default to half of the mean.
  // This produces fairly nicely shaped distributions
  if (sigma < 0) {
    sigma = mean / 2;
  }
  // std::lognormal_distribution takes the mean m and standard deviation s of
  // the underlying normal distribution and requires a positive, finite s.
  double const ratio = sigma / mean;
  double const s2 = std::log1p(ratio * ratio);
  if (!(s2 > 0 && std::isfinite(s2))) {
    return mean;
  }
  double const m = std::log(std::abs(mean)) - s2 / 2;
  std::lognormal_distribution<double> dist(m, std::sqrt(s2));
  return dist(getRNG());
}

} // namespace apache::thrift::loadgen

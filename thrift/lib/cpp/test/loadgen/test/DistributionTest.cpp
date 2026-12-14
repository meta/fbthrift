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

#include <algorithm>
#include <cmath>
#include <functional>
#include <utility>

#include <gtest/gtest.h>
#include <folly/dynamic.h>
#include <thrift/lib/cpp/test/loadgen/GaussianMixtureModel.h>
#include <thrift/lib/cpp/test/loadgen/RNG.h>

using apache::thrift::loadgen::GaussianMixtureModel;
using apache::thrift::loadgen::RNG;

namespace {

constexpr int kSamples = 1000000;

struct Stats {
  double min = INFINITY;
  double mean = 0;
  double variance = 0;
};

Stats sample(const std::function<double()>& next) {
  Stats stats;
  double sum = 0;
  double sumSquares = 0;
  for (int i = 0; i < kSamples; ++i) {
    double const x = next();
    stats.min = std::min(stats.min, x);
    sum += x;
    sumSquares += x * x;
  }
  stats.mean = sum / kSamples;
  stats.variance = sumSquares / kSamples - stats.mean * stats.mean;
  return stats;
}

// The mean tolerance is six standard errors; the variance tolerance is
// relative.
void expectMoments(
    const Stats& stats,
    double mean,
    double variance,
    double varianceTolerance = 0.02) {
  EXPECT_NEAR(stats.mean, mean, 6 * std::sqrt(variance / kSamples));
  EXPECT_NEAR(stats.variance, variance, varianceTolerance * variance);
}

class DistributionTest : public testing::Test {
 protected:
  void SetUp() override { RNG::getRNG().seed(12345); }
};

folly::dynamic gmmConfig(
    const folly::dynamic& mus,
    const folly::dynamic& sigmas,
    const folly::dynamic& weights) {
  return folly::dynamic::object("log_transformed", false)(
      "gmm",
      folly::dynamic::object("n_components", mus.size())("mus_2", mus)(
          "sigmas_2", sigmas)("weights", weights));
}

} // namespace

// RNG::getLogNormal takes the mean and standard deviation of the log-normal
// distribution itself, not of the underlying normal distribution.
TEST_F(DistributionTest, LogNormal) {
  for (auto [mean, sigma] : {std::pair{100.0, 50.0}, std::pair{1.0, 0.25}}) {
    SCOPED_TRACE(testing::Message() << "mean " << mean << " sigma " << sigma);
    auto stats = sample([=] { return RNG::getLogNormal(mean, sigma); });
    EXPECT_GT(stats.min, 0);
    expectMoments(stats, mean, sigma * sigma, 0.03);
  }
  auto stats = sample([] { return RNG::getLogNormal(40); });
  expectMoments(stats, 40, 20 * 20, 0.03);
}

// The underlying normal's variance must not be computed as log(1 + 1e-20),
// which rounds to zero.
TEST_F(DistributionTest, LogNormalTinySigma) {
  constexpr double kSigma = 1e-10;
  auto stats =
      sample([] { return (RNG::getLogNormal(1, kSigma) - 1) / kSigma; });
  expectMoments(stats, 0, 1);
}

TEST_F(DistributionTest, LogNormalFallback) {
  EXPECT_EQ(RNG::getLogNormal(7.5, 0), 7.5);
  EXPECT_EQ(RNG::getLogNormal(1, 1e-200), 1);
  EXPECT_EQ(RNG::getLogNormal(1e-200, 1e200), 1e-200);
  EXPECT_EQ(RNG::getLogNormal(0, 5), 0);
}

TEST_F(DistributionTest, GaussianMixtureModelZeroSigma) {
  GaussianMixtureModel gmm(gmmConfig(
      folly::dynamic::array(2.0, -1.0),
      folly::dynamic::array(0.0, 0.5),
      folly::dynamic::array(0.4, 0.6)));
  int constant = 0;
  for (int i = 0; i < kSamples; ++i) {
    constant += gmm.getSample() == 2.0;
  }
  EXPECT_NEAR(constant, 0.4 * kSamples, 6 * std::sqrt(0.24 * kSamples));
}

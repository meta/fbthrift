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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ReadyPass.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <cstddef>
#include <functional>
#include <map>
#include <tuple>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {
namespace {

using namespace testing;

constexpr std::size_t kHead = 8;

// Drives the passes with fake hooks. Each wake appends its index to woken_
// and runs the action set for that index, if any. A woken head endpoint
// consumes the edge: it stops waiting before its action runs.
class ReadyPassTest : public Test {
 protected:
  bool runWrite() {
    return runWritePass(
        waiters_,
        kHead,
        [this] { return closed_; },
        [this] {
          waiters_.cancel(kHead);
          wake(kHead);
        },
        [this](std::size_t index) { wake(index); });
  }

  void runRead(std::size_t end) {
    runReadPass(
        waiters_,
        end,
        [this] { return closed_; },
        [this](std::size_t index) { wake(index); });
  }

  void wake(std::size_t index) {
    woken_.push_back(index);
    if (const auto it = actions_.find(index); it != actions_.end()) {
      it->second();
    }
  }

  ReadyWaiters waiters_;
  bool closed_{false};
  std::vector<std::size_t> woken_;
  std::map<std::size_t, std::function<void()>> actions_;
};

TEST(ReadyPassStateTest, RunsOneMorePassForCallsMadeDuringAPass) {
  ReadyPassState state;
  int passes = 0;
  const auto isClosed = [] { return false; };
  std::function<bool()> pass = [&] {
    ++passes;
    if (passes == 1) {
      state.run(pass, isClosed);
      state.run(pass, isClosed);
    }
    return true;
  };

  state.run(pass, isClosed);

  EXPECT_THAT(passes, Eq(2));
}

TEST(ReadyPassStateTest, DropsARequestMadeDuringAPassThatStops) {
  ReadyPassState state;
  int passes = 0;
  const auto isClosed = [] { return false; };
  std::function<bool()> pass = [&] {
    ++passes;
    if (passes == 1) {
      state.run(pass, isClosed);
      return false;
    }
    return true;
  };

  state.run(pass, isClosed);
  const int passesOfTheFirstCall = passes;
  state.run(pass, isClosed);

  EXPECT_THAT(std::tuple(passesOfTheFirstCall, passes), Eq(std::tuple(1, 2)));
}

TEST(ReadyPassStateTest, DropsARequestWhenThePipelineClosesDuringAPass) {
  ReadyPassState state;
  int passes = 0;
  bool closed = false;
  const auto isClosed = [&] { return closed; };
  std::function<bool()> pass = [&] {
    ++passes;
    if (passes == 1) {
      state.run(pass, isClosed);
      closed = true;
    }
    return true;
  };

  state.run(pass, isClosed);

  EXPECT_THAT(passes, Eq(1));
}

TEST_F(ReadyPassTest, WritePassWakesTheHeadThenHandlersFromTheLowestUp) {
  waiters_.arm(5);
  waiters_.arm(kHead);
  waiters_.arm(1);

  const bool finished = runWrite();

  EXPECT_THAT(
      std::tuple(finished, woken_),
      Eq(std::tuple(true, std::vector<std::size_t>{kHead, 1, 5})));
}

TEST_F(ReadyPassTest, WritePassWakesAnIndexArmedAheadOfTheWalkOnly) {
  waiters_.arm(2);
  // The woken handler makes one handler behind the walk and one ahead of it
  // wait.
  actions_[2] = [this] {
    waiters_.arm(1);
    waiters_.arm(4);
  };

  runWrite();

  EXPECT_THAT(
      std::tuple(woken_, waiters_.isArmed(1)),
      Eq(std::tuple(std::vector<std::size_t>{2, 4}, true)));
}

TEST_F(ReadyPassTest, WritePassStopsWhenTheHeadWaitsAgain) {
  waiters_.arm(1);
  waiters_.arm(3);
  actions_[1] = [this] { waiters_.arm(kHead); };

  const bool finished = runWrite();

  EXPECT_THAT(
      std::tuple(finished, woken_),
      Eq(std::tuple(false, std::vector<std::size_t>{1})));
}

TEST_F(ReadyPassTest, WritePassStopsWhenThePipelineCloses) {
  waiters_.arm(kHead);
  waiters_.arm(1);
  actions_[kHead] = [this] { closed_ = true; };

  const bool finished = runWrite();

  EXPECT_THAT(
      std::tuple(finished, woken_),
      Eq(std::tuple(false, std::vector<std::size_t>{kHead})));
}

TEST_F(ReadyPassTest, ReadPassWakesHandlersBelowEndFromTheHighestDown) {
  waiters_.arm(1);
  waiters_.arm(5);
  waiters_.arm(kHead);
  // The woken handler makes one handler behind the walk and one ahead of it
  // wait.
  actions_[5] = [this] {
    waiters_.arm(6);
    waiters_.arm(3);
  };

  runRead(kHead);

  EXPECT_THAT(
      std::tuple(woken_, waiters_.isArmed(6)),
      Eq(std::tuple(std::vector<std::size_t>{5, 3, 1}, true)));
}

TEST_F(ReadyPassTest, ReadPassStopsWhenThePipelineCloses) {
  waiters_.arm(1);
  waiters_.arm(5);
  actions_[5] = [this] { closed_ = true; };

  runRead(kHead);

  EXPECT_THAT(woken_, Eq(std::vector<std::size_t>{5}));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

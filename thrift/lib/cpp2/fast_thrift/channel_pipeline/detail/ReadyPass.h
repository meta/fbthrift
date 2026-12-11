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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ReadyWaiters.h>

#include <cstddef>
#include <cstdint>
#include <optional>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

/**
 * Runs the ready passes of one direction of a pipeline one at a time.
 *
 * A call made while a pass runs starts no nested pass. It records a request
 * instead, and one more pass runs after the current one while the pipeline is
 * open. Several calls during one pass record one request.
 */
class ReadyPassState {
 public:
  // Runs pass() now, or only records a request if a pass already runs.
  // pass() returns false when it stopped early; then a request made during it
  // is dropped, and the next call starts the next pass.
  //
  // run() writes this state after pass() returns, so the state must outlive
  // the call. If a pass can release the pipeline, hold a guard around run().
  template <typename Pass, typename IsClosed>
  void run(const Pass& pass, const IsClosed& isClosed) noexcept {
    if (phase_ != Phase::Idle) {
      phase_ = Phase::Requested;
    } else {
      bool again = true;
      while (again) {
        phase_ = Phase::Running;
        again = pass() && phase_ == Phase::Requested && !isClosed();
      }
      phase_ = Phase::Idle;
    }
  }

 private:
  enum class Phase : std::uint8_t { Idle, Running, Requested };

  Phase phase_{Phase::Idle};
};

// Wakes the head endpoint at headIndex if it waits, then each waiting handler
// from the lowest index up, and returns true. Returns false, and wakes no one
// else, as soon as the head endpoint waits again or isClosed() is true.
//
// A wake may arm or cancel any index, so the walk reads waiters again after
// each wake. An index armed below the walk waits for the next pass. The walk
// never finds the head endpoint, because it stops as soon as the head waits.
template <typename IsClosed, typename WakeHead, typename Wake>
bool runWritePass(
    const ReadyWaiters& waiters,
    std::size_t headIndex,
    const IsClosed& isClosed,
    const WakeHead& wakeHead,
    const Wake& wake) noexcept {
  if (waiters.isArmed(headIndex)) {
    wakeHead();
    if (isClosed() || waiters.isArmed(headIndex)) {
      return false;
    }
  }

  std::optional<std::size_t> next = waiters.lowestArmedFrom(0);
  while (next) {
    const std::size_t index = *next;
    wake(index);
    if (isClosed() || waiters.isArmed(headIndex)) {
      return false;
    }
    next = waiters.lowestArmedFrom(index + 1);
  }
  return true;
}

// Wakes each waiting handler below end from the highest index down, and stops
// as soon as isClosed() is true.
//
// A wake may arm or cancel any index, so the walk reads waiters again after
// each wake. An index armed at or above the walk waits for the next pass.
template <typename IsClosed, typename Wake>
void runReadPass(
    const ReadyWaiters& waiters,
    std::size_t end,
    const IsClosed& isClosed,
    const Wake& wake) noexcept {
  while (const std::optional<std::size_t> next =
             waiters.highestArmedBelow(end)) {
    end = *next;
    wake(*next);
    if (isClosed()) {
      break;
    }
  }
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

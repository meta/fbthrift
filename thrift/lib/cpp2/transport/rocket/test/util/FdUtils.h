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

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>
#include <folly/Conv.h>
#include <folly/MPMCQueue.h>
#include <folly/String.h>
#include <folly/io/async/fdsock/AsyncFdSocket.h>

namespace apache::thrift::rocket::test {

using MessagePair = // Data & FDs that are being sent together.
    std::pair<std::unique_ptr<std::string>, folly::SocketFds::ToSend>;
using MessageQueue = folly::MPMCQueue<MessagePair>;

// What `InterceptedAsyncFdSocket` expects one socket write to contain.
struct DataCheck {
  std::string description; // For logs
  std::function<bool(std::string_view)> matches;
};

// The expected data and FDs of one socket write.
using CheckPair =
    std::pair<std::unique_ptr<DataCheck>, folly::SocketFds::ToSend>;
using CheckQueue = folly::MPMCQueue<CheckPair>;

// Each of `parts` occurs in order, with at least one byte between neighbors.
DataCheck containsInOrder(std::vector<std::string> parts);

// At least one of `alternatives` occurs.
DataCheck containsAnyOf(std::vector<std::string> alternatives);

// A message of "StartLong", `payloadSize` '%' bytes and "EndLong" that is too
// large for one frame: "StartLong" and at least `payloadSize - 1000` '%'
// bytes, then 3 to 201 bytes with a non-'%' byte that has 1 to 100 bytes on
// each side of it (the second frame's header), then 1 to 1000 '%' bytes and
// "EndLong". This accepts the same data as the regex
// `StartLong%{N,}+.{1,100}[^%].{1,100}%{1,1000}+EndLong` with
// `N = payloadSize - 1000`, where `.` matches any byte.
DataCheck splitLongMessage(size_t payloadSize);

// Abbreviates the middle part of `s` with "..." so its size is under `maxLen`
std::string abbrevStr(const std::string& s, size_t maxLen = 200);

// Human readable: FD tests log Thrift requests, which can be long binary data
inline std::string renderData(const std::string& s) {
  return folly::cEscape<std::string>(abbrevStr(s));
}

std::string commaSeparatedFds(const folly::SocketFds::ToSend& fds);

// Human readable FD numbers.
inline std::string renderFds(const folly::SocketFds::ToSend& fds) {
  return "FDs<" + commaSeparatedFds(fds) + ">";
}

inline void expectUseCount(size_t n, const folly::SocketFds::ToSend& fds) {
  for (const auto& fd : fds) {
    EXPECT_EQ(n, fd.use_count());
  }
}

struct InterceptedAsyncFdSocket : public folly::AsyncFdSocket {
  InterceptedAsyncFdSocket(
      CheckQueue* checkQueue,
      folly::EventBase* evb,
      const folly::SocketAddress& sockAddr)
      : folly::AsyncFdSocket(evb, sockAddr), checkQueue_(checkQueue) {}

  InterceptedAsyncFdSocket(
      CheckQueue* checkQueue,
      folly::EventBase* evb,
      folly::NetworkSocket fd,
      const folly::SocketAddress* peerAddress = nullptr)
      : folly::AsyncFdSocket(evb, fd, peerAddress), checkQueue_(checkQueue) {}

  CheckPair popQueue() {
    CheckPair resPair;
    CHECK(checkQueue_->read(resPair));
    return resPair;
  }

  void writeChainWithFds(
      WriteCallback* callback,
      std::unique_ptr<folly::IOBuf> buf,
      folly::SocketFds inFds,
      folly::WriteFlags flags = folly::WriteFlags::NONE) override;
  void writeChain(
      WriteCallback* callback,
      std::unique_ptr<folly::IOBuf>&& buf,
      folly::WriteFlags flags = folly::WriteFlags::NONE) override;

  std::unique_ptr<DataCheck> checkFromWriteChainWithFds_;
  CheckQueue* checkQueue_;
};

} // namespace apache::thrift::rocket::test

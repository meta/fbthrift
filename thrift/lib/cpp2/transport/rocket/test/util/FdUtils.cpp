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

#include <thrift/lib/cpp2/transport/rocket/framing/Frames.h>

#include "FdUtils.h"

namespace apache::thrift::rocket::test {

std::string abbrevStr(const std::string& s, size_t maxLen) {
  constexpr std::string_view infix = "...";
  CHECK_GE(maxLen, infix.size() + 2);
  if (s.size() <= maxLen) {
    return s;
  }
  size_t endLen = (maxLen - infix.size()) / 2;
  size_t startLen = maxLen - infix.size() - endLen; // Can be `endLen + 1`
  return s.substr(0, startLen) + infix.data() + s.substr(s.size() - endLen);
}

std::string commaSeparatedFds(const folly::SocketFds::ToSend& fds) {
  std::vector<std::string> fdStrs;
  for (const auto& fd : fds) {
    fdStrs.emplace_back(folly::to<std::string>(fd->fd()));
  }
  return folly::join(",", fdStrs);
}

DataCheck containsInOrder(std::vector<std::string> parts) {
  auto description = folly::join(" ... ", parts);
  return {
      std::move(description), [parts = std::move(parts)](std::string_view s) {
        size_t pos = 0;
        for (const auto& part : parts) {
          pos = s.find(part, pos);
          if (pos == std::string_view::npos) {
            return false;
          }
          pos += part.size() + 1;
        }
        return true;
      }};
}

DataCheck containsAnyOf(std::vector<std::string> alternatives) {
  auto description = "any of: " + folly::join(" | ", alternatives);
  return {
      std::move(description),
      [alternatives = std::move(alternatives)](std::string_view s) {
        for (const auto& alternative : alternatives) {
          if (s.find(alternative) != std::string_view::npos) {
            return true;
          }
        }
        return false;
      }};
}

namespace {

constexpr std::string_view kLongStart = "StartLong";
constexpr std::string_view kLongEnd = "EndLong";
constexpr size_t kMaxSecondFrameSize = 1000;
constexpr size_t kMaxHeaderSideSize = 100;

// Whether `s[headerBegin, c)` has a non-'%' byte with 1 to 100 bytes on each
// side of it, and `s[c, e)` is 1 to 1000 '%' bytes followed by "EndLong", for
// some `c` and `e`.
bool hasHeaderAndSecondFrame(std::string_view s, size_t headerBegin) {
  const size_t b = headerBegin;
  const size_t maxSecondBegin = b + 2 * kMaxHeaderSideSize + 1;
  for (auto e = s.find(kLongEnd, b + 4);
       e != std::string_view::npos && e <= maxSecondBegin + kMaxSecondFrameSize;
       e = s.find(kLongEnd, e + 1)) {
    // `s[minSecondBegin, e)` is the longest run of at most 1000 '%' bytes
    // before "EndLong". It cannot reach `b`, since `s[b]` is not '%'.
    auto minSecondBegin = e;
    while (e - minSecondBegin < kMaxSecondFrameSize &&
           s[minSecondBegin - 1] == '%') {
      --minSecondBegin;
    }
    for (auto c = std::max(minSecondBegin, b + 3); c < e && c <= maxSecondBegin;
         ++c) {
      // `max(b + 1, c - 101)`, without underflow.
      const auto first =
          std::max(b + kMaxHeaderSideSize + 2, c) - kMaxHeaderSideSize - 1;
      const auto last = std::min(b + kMaxHeaderSideSize, c - 2);
      for (auto j = first; j <= last; ++j) {
        if (s[j] != '%') {
          return true;
        }
      }
    }
  }
  return false;
}

bool isSplitLongMessage(std::string_view s, size_t minFirstFrameSize) {
  for (auto start = s.find(kLongStart); start != std::string_view::npos;
       start = s.find(kLongStart, start + 1)) {
    const auto firstBegin = start + kLongStart.size();
    const auto firstEnd =
        std::min(s.find_first_not_of('%', firstBegin), s.size());
    if (firstEnd - firstBegin >= minFirstFrameSize &&
        hasHeaderAndSecondFrame(s, firstEnd)) {
      return true;
    }
  }
  return false;
}

} // namespace

DataCheck splitLongMessage(size_t payloadSize) {
  CHECK_GT(payloadSize, kMaxSecondFrameSize);
  const auto minFirstFrameSize = payloadSize - kMaxSecondFrameSize;
  auto description = folly::to<std::string>(
      "StartLong, ",
      minFirstFrameSize,
      "+ '%', 3-201 header bytes, 1-",
      kMaxSecondFrameSize,
      " '%', EndLong");
  return {std::move(description), [minFirstFrameSize](std::string_view s) {
            return isSplitLongMessage(s, minFirstFrameSize);
          }};
}

void InterceptedAsyncFdSocket::writeChainWithFds(
    WriteCallback* callback,
    std::unique_ptr<folly::IOBuf> buf,
    folly::SocketFds inFds,
    folly::WriteFlags flags) {
  // Some of the tests create LARGE requests that should get split among
  // multiple fragments.  Make sure this happens (so we can be sure that
  // FD handling on fragmented requests is correct).
  for (auto br : *buf) {
    CHECK_LE(br.size(), apache::thrift::rocket::kMaxFragmentedPayloadSize);
  }

  // Deconstruct `inFds` and reconstruct a copy as `fds`. This is required to
  // make assertions against `sendFds`, which is inaccessible in `SocketFds`.
  auto [sendFds, fdSeqNum] = *inFds.releaseToSendAndSeqNum();
  folly::SocketFds fds{sendFds};
  fds.setFdSocketSeqNumOnce(fdSeqNum);

  auto [check, checkFds] = popQueue();
  const auto fdStr = renderFds(sendFds);
  const auto checkFdStr = renderFds(checkFds);
  LOG(INFO) << "Writing: expected " << checkFdStr << " vs actual " << fdStr;
  CHECK_EQ(checkFdStr, fdStr);

  checkFromWriteChainWithFds_ = std::move(check);
  SCOPE_EXIT {
    checkFromWriteChainWithFds_.reset();
  };
  return folly::AsyncFdSocket::writeChainWithFds(
      callback, std::move(buf), std::move(fds), flags);
}

void InterceptedAsyncFdSocket::writeChain(
    WriteCallback* callback,
    std::unique_ptr<folly::IOBuf>&& buf,
    folly::WriteFlags flags) {
  // Check the data in `writeChain` because the case when the a
  // batch ends with no-FD writes does not call `writeChainWithFds`.
  std::unique_ptr<DataCheck> check;
  if (checkFromWriteChainWithFds_) { // normal case
    check = std::move(checkFromWriteChainWithFds_);
  } else { // batch ends on writes without FDs
    auto [queuedCheck, fds] = popQueue();
    check = std::move(queuedCheck);
    CHECK(fds.empty()) << check->description;
  }

  const auto bufStr = buf->to<std::string>();
  LOG(INFO) << "Writing: expected " << check->description << " vs actual "
            << renderData(bufStr);
  EXPECT_TRUE(check->matches(bufStr)) << check->description;

  return folly::AsyncFdSocket::writeChain(callback, std::move(buf), flags);
}

} // namespace apache::thrift::rocket::test

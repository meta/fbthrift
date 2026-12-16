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

#include <deque>
#include <list>

#include <folly/io/async/EventBaseLocal.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ConcurrencyControlState.h>

namespace apache::thrift::fast_thrift::thrift::client {

struct ThriftClientConcurrencyControlEventBaseState {
  struct Connection {
    std::deque<channel_pipeline::TypeErasedBox> pending;
    bool failed{false};
  };
  using Connections = std::list<Connection>;

  explicit ThriftClientConcurrencyControlEventBaseState(folly::EventBase& evb)
      : admission(evb) {}

  uint64_t outstanding() const noexcept { return admission.outstanding(); }
  uint64_t active() const noexcept { return admission.active(); }
  // Admitted but not yet sent: requests waiting in a connection FIFO or for
  // connection setup.
  uint64_t queued() const noexcept { return outstanding() - active(); }

  ConcurrencyControlEventBaseState admission;
  // Every connection's FIFO counts against the same EventBase queue limit.
  Connections connections;
};

class ThriftClientConcurrencyControlStateHolder {
 public:
  ThriftClientConcurrencyControlEventBaseState& stateFor(
      folly::EventBase& evb) {
    return local_.try_emplace(evb, evb);
  }

 private:
  folly::EventBaseLocal<ThriftClientConcurrencyControlEventBaseState> local_;
};

} // namespace apache::thrift::fast_thrift::thrift::client

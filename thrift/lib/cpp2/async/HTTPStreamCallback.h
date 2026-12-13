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

#include <folly/ExceptionWrapper.h>
#include <folly/io/async/EventBase.h>
#include <proxygen/lib/http/session/HTTPTransaction.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>
#include <thrift/lib/cpp2/async/StreamCallbacks.h>

namespace apache::thrift {

// Receives a server stream for HTTPClientChannel: the frames of an HTTP/2
// response (see HTTPStreamFraming.h), or a single response, which ends the
// stream after the first response. Owns itself until the stream has ended and
// the transaction is detached.
class HTTPStreamCallback : public proxygen::HTTPTransactionHandler,
                           public StreamServerCallback {
 public:
  static HTTPStreamCallback* create(
      StreamClientCallback* clientCallback,
      folly::EventBase* evb,
      const RpcOptions& rpcOptions);

  // Ends the stream with `ew` when no transaction could be created for it.
  virtual void failToStart(folly::exception_wrapper ew) = 0;
};

} // namespace apache::thrift

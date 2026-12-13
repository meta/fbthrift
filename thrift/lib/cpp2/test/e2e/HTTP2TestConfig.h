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

#include <memory>

#include <proxygen/httpserver/HTTPServerOptions.h>
#include <thrift/lib/cpp2/async/HTTPClientChannel.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/test/e2e/E2ETestFixture.h>
#include <thrift/lib/cpp2/transport/http2/common/HTTP2RoutingHandler.h>

namespace apache::thrift::test {

// A ThriftServer with the HTTP/2 routing handler, and clients on
// HTTPClientChannel.
inline E2ETestFixture::TestConfig http2TestConfig(
    std::shared_ptr<AsyncProcessorFactory> handler) {
  return {
      .handler = std::move(handler),
      .serverConfigCb =
          [](ThriftServer& server) {
            auto options = std::make_unique<proxygen::HTTPServerOptions>();
            options->threads =
                static_cast<size_t>(server.getNumIOWorkerThreads());
            options->idleTimeout = server.getIdleTimeout();
            server.addRoutingHandler(
                std::make_unique<HTTP2RoutingHandler>(
                    std::move(options), server.getThriftProcessor(), server));
          },
      .channelFunc =
          [](folly::AsyncSocket::UniquePtr socket) -> RequestChannel::Ptr {
        return HTTPClientChannel::newHTTP2Channel(std::move(socket));
      },
  };
}

} // namespace apache::thrift::test

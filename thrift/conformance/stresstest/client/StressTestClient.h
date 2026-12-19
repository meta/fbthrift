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

#include <folly/coro/Task.h>
#include <thrift/conformance/stresstest/client/ClientRunnerStats.h>
#include <thrift/conformance/stresstest/if/gen-cpp2/StressTest.h>

namespace apache::thrift::stress {

class ClientThread;

/**
 * Wrapper around the generated client to transparently collect statistics of
 * requests being sent
 */
class StressTestClient {
 public:
  explicit StressTestClient(ClientRpcStats& stats) : stats_(stats) {}
  virtual ~StressTestClient() {}

  virtual folly::coro::movable_task<void> co_ping() = 0;
  virtual folly::coro::movable_task<std::string> co_echo(
      const std::string&) = 0;
  virtual folly::coro::movable_task<std::string> co_echoEb(
      const std::string&) = 0;
  virtual folly::coro::movable_task<void> co_requestResponseEb(
      const BasicRequest&) = 0;
  virtual folly::coro::movable_task<void> co_requestResponseTm(
      const BasicRequest&) = 0;
  virtual folly::coro::movable_task<void> co_streamTm(const StreamRequest&) = 0;
  virtual folly::coro::movable_task<void> co_streamEb(const StreamRequest&) = 0;
  virtual folly::coro::movable_task<void> co_sinkTm(const StreamRequest&) = 0;
  virtual folly::coro::movable_task<double> co_calculateSquares(int32_t) = 0;
  virtual folly::coro::movable_task<void> co_alignedRequestResponseEb(
      RpcOptions&, AlignedResponse&, const AlignedRequest&) = 0;
  virtual folly::coro::movable_task<void> co_alignedRequestResponseTm(
      RpcOptions&, AlignedResponse&, const AlignedRequest&) = 0;

  virtual folly::coro::movable_task<StorageReadResponse> co_storageReadTm(
      const StorageReadRequest&) = 0;
  virtual folly::coro::movable_task<StorageReadResponse> co_storageReadEb(
      const StorageReadRequest&) = 0;
  virtual folly::coro::movable_task<void> readStorageTm(
      const StorageReadRequest&);
  virtual folly::coro::movable_task<void> readStorageEb(
      const StorageReadRequest&);
  virtual folly::coro::movable_task<void> readStorageEbAndVerify(
      const StorageReadRequest&);
  virtual folly::coro::movable_task<StorageWriteResponse> co_storageWriteTm(
      const StorageWriteRequest&) = 0;
  virtual folly::coro::movable_task<StorageWriteResponse> co_storageWriteEb(
      const StorageWriteRequest&) = 0;
  virtual folly::coro::movable_task<StorageWriteResponse>
  co_retainedStorageWriteEb(const RetainedStorageWriteRequest&) = 0;

  virtual folly::AsyncTransport* getTransport() = 0;
  virtual bool reattach(std::unordered_map<int, folly::EventBase*>& evbs) = 0;
  bool connectionGood() const { return connectionGood_; }

 protected:
  ClientRpcStats& stats_;
  bool connectionGood_{true};
};

/**
 * Concrete class to collect statistics of requests sent from a Thrift/SR client
 */
class ThriftStressTestClient : public StressTestClient {
 public:
  explicit ThriftStressTestClient(
      std::shared_ptr<StressTestAsyncClient> client,
      ClientRpcStats& stats,
      bool enableChecksum = false)
      : StressTestClient(stats),
        client_(std::move(client)),
        enableChecksum_(enableChecksum) {}

  folly::coro::movable_task<void> co_ping() override;

  folly::coro::movable_task<std::string> co_echo(const std::string&) override;

  folly::coro::movable_task<std::string> co_echoEb(const std::string&) override;

  folly::coro::movable_task<void> co_requestResponseEb(
      const BasicRequest&) override;

  folly::coro::movable_task<void> co_requestResponseTm(
      const BasicRequest&) override;

  folly::coro::movable_task<void> co_streamTm(const StreamRequest&) override;

  folly::coro::movable_task<void> co_streamEb(const StreamRequest&) override;

  folly::coro::movable_task<void> co_sinkTm(const StreamRequest&) override;

  folly::coro::movable_task<double> co_calculateSquares(int32_t) override;

  folly::coro::movable_task<void> co_alignedRequestResponseEb(
      RpcOptions&, AlignedResponse&, const AlignedRequest&) override;

  folly::coro::movable_task<void> co_alignedRequestResponseTm(
      RpcOptions&, AlignedResponse&, const AlignedRequest&) override;

  folly::coro::movable_task<StorageReadResponse> co_storageReadTm(
      const StorageReadRequest&) override;
  folly::coro::movable_task<StorageReadResponse> co_storageReadEb(
      const StorageReadRequest&) override;
  folly::coro::movable_task<void> readStorageTm(
      const StorageReadRequest&) override;
  folly::coro::movable_task<void> readStorageEb(
      const StorageReadRequest&) override;
  folly::coro::movable_task<void> readStorageEbAndVerify(
      const StorageReadRequest&) override;
  folly::coro::movable_task<StorageWriteResponse> co_storageWriteTm(
      const StorageWriteRequest&) override;
  folly::coro::movable_task<StorageWriteResponse> co_storageWriteEb(
      const StorageWriteRequest&) override;
  folly::coro::movable_task<StorageWriteResponse> co_retainedStorageWriteEb(
      const RetainedStorageWriteRequest&) override;

  folly::AsyncTransport* getTransport() override;
  bool reattach(std::unordered_map<int, folly::EventBase*>& evbs) override;

 protected:
  template <class Fn>
  folly::coro::movable_task<void> timedExecute(Fn&& fn);

  std::shared_ptr<StressTestAsyncClient> client_;

 private:
  const bool enableChecksum_;
  AlignedResponse resp;
};

class ChainThriftStressTestClient final : public ThriftStressTestClient {
 public:
  using ThriftStressTestClient::ThriftStressTestClient;

  folly::coro::movable_task<StorageReadChainResponse> co_storageReadChainTm(
      const StorageReadChainRequest&);
  folly::coro::movable_task<StorageReadChainResponse> co_storageReadChainEb(
      const StorageReadChainRequest&);

  folly::coro::movable_task<void> readStorageTm(
      const StorageReadRequest&) override;
  folly::coro::movable_task<void> readStorageEb(
      const StorageReadRequest&) override;
  folly::coro::movable_task<void> readStorageEbAndVerify(
      const StorageReadRequest&) override;
};

} // namespace apache::thrift::stress

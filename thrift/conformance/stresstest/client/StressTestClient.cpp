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

#include <thrift/conformance/stresstest/client/StressTestClient.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/transport/rocket/payload/PayloadSerializer.h>

#include <stdexcept>
#include <type_traits>
#include <utility>

#include <glog/logging.h>
#include <folly/coro/Sleep.h>
#include <folly/synchronization/CallOnce.h>

namespace apache::thrift::stress {

namespace {
constexpr double kHistogramMax = 1000.0 * 60.0; // 1 minute

static_assert(std::is_same_v<
              std::remove_cvref_t<
                  decltype(*std::declval<StorageReadResponse&>().payload())>,
              std::unique_ptr<folly::IOBuf>>);
static_assert(
    std::is_same_v<
        std::remove_cvref_t<
            decltype(*std::declval<StorageReadChainResponse&>().payload())>,
        IOBufChain>);

StorageReadChainRequest makeChainReadRequest(
    const StorageReadRequest& request) {
  StorageReadChainRequest result;
  result.responseBytes() = *request.responseBytes();
  result.stopTLSv2() = *request.stopTLSv2();
  return result;
}

size_t storageReadPayloadLength(const std::unique_ptr<folly::IOBuf>& payload) {
  return payload ? payload->computeChainDataLength() : 0;
}

size_t storageReadPayloadLength(const IOBufChain& payload) {
  return payload.chainLength();
}

template <typename Response>
void verifyStorageReadResponse(
    const Response& response, const StorageReadRequest& request) {
  const auto expected = *request.responseBytes() > 0
      ? static_cast<size_t>(*request.responseBytes())
      : 0;
  if (storageReadPayloadLength(*response.payload()) != expected) {
    throw std::runtime_error(
        "Storage read returned an unexpected payload size");
  }
}

folly::coro::movable_task<void> maybeSleep(const StreamRequest& req) {
  if (auto dur = *req.processInfo()->clientChunkProcessingTimeMs(); dur > 0) {
    co_await folly::coro::sleep(std::chrono::milliseconds(dur));
  }
}
} // namespace

ClientRpcStats::ClientRpcStats() : latencyHistogram(50, 0.0, kHistogramMax) {}

void ClientRpcStats::combine(const ClientRpcStats& other) {
  latencyHistogram.merge(other.latencyHistogram);
  numSuccess += other.numSuccess;
  numFailure += other.numFailure;
}

// ===== ThriftStressTestClient Implementation =====

folly::coro::movable_task<void> StressTestClient::readStorageTm(
    const StorageReadRequest& request) {
  co_await co_storageReadTm(request);
}

folly::coro::movable_task<void> StressTestClient::readStorageEb(
    const StorageReadRequest& request) {
  co_await co_storageReadEb(request);
}

folly::coro::movable_task<void> StressTestClient::readStorageEbAndVerify(
    const StorageReadRequest& request) {
  auto response = co_await co_storageReadEb(request);
  verifyStorageReadResponse(response, request);
}

folly::coro::movable_task<void> ThriftStressTestClient::co_ping() {
  co_await timedExecute([&]() { return client_->co_ping(); });
}

folly::coro::movable_task<std::string> ThriftStressTestClient::co_echo(
    const std::string& x) {
  std::string ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    RpcOptions rpcOptions;
    if (enableChecksum_) {
      static folly::once_flag flag;

      folly::call_once(flag, [] {
        LOG(INFO) << "Initializing checksum payload serializer" << std::endl;
        rocket::PayloadSerializer::initialize(
            rocket::ChecksumPayloadSerializerStrategy<
                rocket::DefaultPayloadSerializerStrategy>(
                rocket::ChecksumPayloadSerializerStrategyOptions{
                    .recordChecksumFailure =
                        [] { LOG(FATAL) << "Checksum failure detected"; },
                    .recordChecksumSuccess =
                        [] {
                          LOG_EVERY_N(INFO, 1'000)
                              << "Checksum success detected";
                        },
                    .recordChecksumCalculated =
                        [] {
                          LOG_EVERY_N(INFO, 1'000) << "Checksum calculated";
                        },
                    .recordChecksumSkipped =
                        [] {
                          LOG_EVERY_N(INFO, 1'000) << "Checksum skipped";
                        }}));
      });

      rpcOptions.setChecksum(RpcOptions::Checksum::XXH3_64);
    }
    ret = co_await client_->co_echo(rpcOptions, x);
  });
  co_return ret;
}

folly::coro::movable_task<std::string> ThriftStressTestClient::co_echoEb(
    const std::string& x) {
  std::string ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    RpcOptions rpcOptions;
    if (enableChecksum_) {
      static folly::once_flag flag;

      folly::call_once(flag, [] {
        LOG(INFO) << "Initializing checksum payload serializer" << std::endl;
        rocket::PayloadSerializer::initialize(
            rocket::ChecksumPayloadSerializerStrategy<
                rocket::DefaultPayloadSerializerStrategy>(
                rocket::ChecksumPayloadSerializerStrategyOptions{
                    .recordChecksumFailure =
                        [] { LOG(FATAL) << "Checksum failure detected"; },
                    .recordChecksumSuccess =
                        [] {
                          LOG_EVERY_N(INFO, 1'000)
                              << "Checksum success detected";
                        },
                    .recordChecksumCalculated =
                        [] {
                          LOG_EVERY_N(INFO, 1'000) << "Checksum calculated";
                        }}));
      });

      rpcOptions.setChecksum(RpcOptions::Checksum::XXH3_64);
    }
    ret = co_await client_->co_echoEb(rpcOptions, x);
  });
  co_return ret;
}

folly::coro::movable_task<void> ThriftStressTestClient::co_requestResponseEb(
    const BasicRequest& req) {
  co_await timedExecute([&]() { return client_->co_requestResponseEb(req); });
}

folly::coro::movable_task<void> ThriftStressTestClient::co_requestResponseTm(
    const BasicRequest& req) {
  co_await timedExecute([&]() { return client_->co_requestResponseTm(req); });
}

folly::coro::movable_task<void> ThriftStressTestClient::co_streamTm(
    const StreamRequest& req) {
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    auto result = co_await client_->co_streamTm(req);
    auto gen = std::move(result).stream.toAsyncGenerator();
    while (co_await gen.next()) {
      co_await maybeSleep(req);
    }
  });
}

folly::coro::movable_task<void> ThriftStressTestClient::co_streamEb(
    const StreamRequest& req) {
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    auto result = co_await client_->co_streamEb(req);
    auto gen = std::move(result).stream.toAsyncGenerator();
    while (co_await gen.next()) {
      co_await maybeSleep(req);
    }
  });
}

folly::coro::movable_task<void> ThriftStressTestClient::co_sinkTm(
    const StreamRequest& req) {
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    auto result = co_await client_->co_sinkTm(req);
    std::ignore = co_await result.sink.sink(
        [&]() -> folly::coro::AsyncGenerator<BasicResponse&&> {
          for (int64_t i = 0; i < req.processInfo()->numChunks(); i++) {
            co_await maybeSleep(req);
            BasicResponse chunk;
            if (auto size = *req.processInfo()->chunkSize(); size > 0) {
              chunk.payload() = std::string('x', size);
            }
            co_yield std::move(chunk);
          }
        }());
  });
}

folly::coro::movable_task<double> ThriftStressTestClient::co_calculateSquares(
    int32_t count) {
  double ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    ret = co_await client_->co_calculateSquares(count);
  });
  co_return ret;
}

template <class Fn>
folly::coro::movable_task<void> ThriftStressTestClient::timedExecute(Fn&& fn) {
  if (!connectionGood_) {
    co_return;
  }
  auto start = std::chrono::steady_clock::now();
  try {
    co_await fn();
  } catch (folly::OperationCancelled&) {
    throw;
  } catch (transport::TTransportException& e) {
    LOG(ERROR) << e.what();
    stats_.numFailure++;
    connectionGood_ = false;
    co_return;
  } catch (...) {
    stats_.numFailure++;
    co_return;
  }
  auto elapsed = std::chrono::steady_clock::now() - start;
  stats_.latencyHistogram.addValue(
      std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
  stats_.numSuccess++;
}

folly::coro::movable_task<void>
ThriftStressTestClient::co_alignedRequestResponseEb(
    RpcOptions& rpcOptions,
    AlignedResponse& response,
    const AlignedRequest& req) {
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_alignedRequestResponseEb(rpcOptions, req);
  });
}

folly::coro::movable_task<void>
ThriftStressTestClient::co_alignedRequestResponseTm(
    RpcOptions& rpcOptions,
    AlignedResponse& response,
    const AlignedRequest& req) {
  AlignedResponse ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_alignedRequestResponseTm(rpcOptions, req);
  });
}

folly::coro::movable_task<StorageReadResponse>
ThriftStressTestClient::co_storageReadTm(const StorageReadRequest& req) {
  StorageReadResponse ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    ret = co_await client_->co_storageReadTm(req);
  });
  co_return ret;
}

folly::coro::movable_task<StorageReadResponse>
ThriftStressTestClient::co_storageReadEb(const StorageReadRequest& req) {
  StorageReadResponse ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    ret = co_await client_->co_storageReadEb(req);
  });
  co_return ret;
}

folly::coro::movable_task<void> ThriftStressTestClient::readStorageTm(
    const StorageReadRequest& request) {
  StorageReadResponse response;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_storageReadTm(request);
  });
}

folly::coro::movable_task<void> ThriftStressTestClient::readStorageEb(
    const StorageReadRequest& request) {
  StorageReadResponse response;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_storageReadEb(request);
  });
}

folly::coro::movable_task<void> ThriftStressTestClient::readStorageEbAndVerify(
    const StorageReadRequest& request) {
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    auto response = co_await client_->co_storageReadEb(request);
    verifyStorageReadResponse(response, request);
  });
}

folly::coro::movable_task<StorageReadChainResponse>
ChainThriftStressTestClient::co_storageReadChainTm(
    const StorageReadChainRequest& request) {
  StorageReadChainResponse response;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_storageReadChainTm(request);
  });
  co_return response;
}

folly::coro::movable_task<StorageReadChainResponse>
ChainThriftStressTestClient::co_storageReadChainEb(
    const StorageReadChainRequest& request) {
  StorageReadChainResponse response;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_storageReadChainEb(request);
  });
  co_return response;
}

folly::coro::movable_task<void> ChainThriftStressTestClient::readStorageTm(
    const StorageReadRequest& request) {
  auto chainRequest = makeChainReadRequest(request);
  StorageReadChainResponse response;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_storageReadChainTm(chainRequest);
  });
}

folly::coro::movable_task<void> ChainThriftStressTestClient::readStorageEb(
    const StorageReadRequest& request) {
  auto chainRequest = makeChainReadRequest(request);
  StorageReadChainResponse response;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    response = co_await client_->co_storageReadChainEb(chainRequest);
  });
}

folly::coro::movable_task<void>
ChainThriftStressTestClient::readStorageEbAndVerify(
    const StorageReadRequest& request) {
  auto chainRequest = makeChainReadRequest(request);
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    auto response = co_await client_->co_storageReadChainEb(chainRequest);
    verifyStorageReadResponse(response, request);
  });
}

folly::coro::movable_task<StorageWriteResponse>
ThriftStressTestClient::co_storageWriteTm(const StorageWriteRequest& req) {
  StorageWriteResponse ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    ret = co_await client_->co_storageWriteTm(req);
  });
  co_return ret;
}

folly::coro::movable_task<StorageWriteResponse>
ThriftStressTestClient::co_storageWriteEb(const StorageWriteRequest& req) {
  StorageWriteResponse ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    ret = co_await client_->co_storageWriteEb(req);
  });
  co_return ret;
}

folly::coro::movable_task<StorageWriteResponse>
ThriftStressTestClient::co_retainedStorageWriteEb(
    const RetainedStorageWriteRequest& req) {
  StorageWriteResponse ret;
  co_await timedExecute([&]() -> folly::coro::movable_task<void> {
    ret = co_await client_->co_retainedStorageWriteEb(req);
  });
  co_return ret;
}

folly::AsyncTransport* ThriftStressTestClient::getTransport() {
  auto channel =
      dynamic_cast<apache::thrift::RocketClientChannel*>(client_->getChannel());
  return channel->getTransport();
}

bool ThriftStressTestClient::reattach(
    std::unordered_map<int, folly::EventBase*>& evbs) {
  auto channel =
      dynamic_cast<apache::thrift::RocketClientChannel*>(client_->getChannel());
  auto transport = channel->getTransport();
  auto currEvb = transport->getEventBase();
  folly::EventBase* newEvb = nullptr;
  currEvb->runInEventBaseThreadAndWait([&]() {
    auto sockNapiId = transport->getNapiId();
    auto it = evbs.find(sockNapiId);
    if (it == evbs.end()) {
      LOG(FATAL) << "Could not find EVB with NAPI ID: " << sockNapiId;
    }
    if (sockNapiId == currEvb->getBackend()->getNapiId()) {
      return;
    }
    newEvb = it->second->getEventBase();
    channel->detachEventBase();
  });

  if (newEvb) {
    newEvb->runInEventBaseThreadAndWait(
        [&]() { channel->attachEventBase(newEvb); });
    return true;
  }
  return false;
}

} // namespace apache::thrift::stress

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

#include <iostream>
#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/test/SerdeTestSupport.h>

namespace apache::thrift::fast_thrift::thrift::test::serde {
namespace {

void decodeAdd(unsigned int iters) {
  folly::BenchmarkSuspender suspend;
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  auto pipeline = serdePipelineBuilder(evb, head, tail).build();
  pipeline->activate();
  auto input = addRequest("add", ProtocolId::COMPACT);
  auto& serialized = input.get<SerdeServiceServerAppMessage>()
                         .payload.get<app::SerializedRpcMessage>();
  auto state = std::move(serialized.rpc);
  auto body = std::move(serialized.data);
  uint64_t sum = 0;
  suspend.dismiss();
  for (unsigned int i = 0; i != iters; ++i) {
    auto result = pipeline->fireRead(
        TypeErasedBox{SerdeServiceServerAppMessage{app::SerializedRpcMessage{
            std::move(state), body->clone(), nullptr}}});
    folly::doNotOptimizeAway(result);
    auto& args = tail.message->get<SerdeServiceServerAppMessage>()
                     .payload.get<app::RpcMessage<SerdeService_add_Args>>();
    sum += args.getPayload().a + args.getPayload().b;
    state = std::move(args.rpc);
  }
  folly::doNotOptimizeAway(sum);
  suspend.rehire();
  if (sum != uint64_t(iters) * 7) {
    throw std::runtime_error("Incorrect decoded result");
  }
}

void encodeAdd(unsigned int iters) {
  folly::BenchmarkSuspender suspend;
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  auto pipeline = serdePipelineBuilder(evb, head, tail).build();
  pipeline->activate();
  auto state = rpcState("add");
  suspend.dismiss();
  for (unsigned int i = 0; i != iters; ++i) {
    SerdeService_add_Response response;
    response.payload.emplace<SerdeService_add_Success>().value = 7;
    auto result =
        pipeline->fireWrite(responseBox(std::move(state), std::move(response)));
    folly::doNotOptimizeAway(result);
    auto& serialized = head.message->get<SerdeServiceServerAppMessage>()
                           .payload.get<app::SerializedRpcMessage>();
    folly::doNotOptimizeAway(serialized.data->length());
    state = std::move(serialized.rpc);
  }
  suspend.rehire();
  if (iters != 0) {
    int64_t value = 0;
    SerdeService_add_presult result;
    result.get<0>().value = &value;
    auto& wire = head.message->get<SerdeServiceServerAppMessage>()
                     .payload.get<app::SerializedRpcMessage>();
    decodeResult(wire, result);
    if (!result.getIsSet(0) || value != 7) {
      throw std::runtime_error("Incorrect encoded result");
    }
  }
}

BENCHMARK(decode_add_service_pair, iters) {
  decodeAdd(iters);
}
BENCHMARK(encode_add_service_pair, iters) {
  encodeAdd(iters);
}

void printLayouts() {
  folly::EventBase evb;
  CaptureHead head;
  CaptureTail tail;
  auto service = serdePipelineBuilder(evb, head, tail).build();
  std::cout << "Logical layout bytes: service-pair pipeline="
            << sizeof(*service) << ", pipeline alignment="
            << alignof(std::remove_reference_t<decltype(*service)>)
            << ", borrowed head=" << sizeof(head)
            << ", borrowed tail=" << sizeof(tail)
            << ", ServerAppMessage=" << sizeof(SerdeServiceServerAppMessage)
            << ", add args RPC="
            << sizeof(app::RpcMessage<SerdeService_add_Args>)
            << ", add response RPC="
            << sizeof(app::RpcMessage<SerdeService_add_Response>)
            << ", large args owner="
            << sizeof(app::RpcMessage<SerdeService_large_Args>)
            << ", large args allocation=" << sizeof(SerdeService_large_Args)
            << '\n';
}

} // namespace
} // namespace apache::thrift::fast_thrift::thrift::test::serde

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  apache::thrift::fast_thrift::thrift::test::serde::printLayouts();
  folly::runBenchmarks();
}

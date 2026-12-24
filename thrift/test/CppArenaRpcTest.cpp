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

#include <cstdint>
#include <memory>
#include <memory_resource>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>
#include <thrift/test/gen-cpp2/CppArenaRpcTest_clients.h>
#include <thrift/test/gen-cpp2/CppArenaRpcTest_handlers.h>

namespace apache::thrift::test::arena_rpc {
namespace {

using PmrStrings = std::pmr::vector<std::pmr::string>;

std::pmr::string joinOnRequestArena(
    const std::pmr::string& key, const PmrStrings& keys, std::int64_t id) {
  std::pmr::memory_resource* resource = key.get_allocator().resource();
  if (dynamic_cast<std::pmr::monotonic_buffer_resource*>(resource) == nullptr ||
      keys.get_allocator().resource() != resource) {
    return "not on the request's memory resource";
  }
  std::pmr::string result = key;
  for (const std::pmr::string& k : keys) {
    result += ':';
    result += k;
  }
  result += ':';
  result += std::to_string(id);
  return result;
}

class SyncHandler : public apache::thrift::ServiceHandler<ArenaRpc> {
 public:
  void sync_process(
      std::pmr::string& _return,
      const std::pmr::string& key,
      const PmrStrings& keys,
      std::int64_t id) override {
    _return = joinOnRequestArena(key, keys, id);
  }
};

std::pmr::string process(std::shared_ptr<ServiceHandler<ArenaRpc>> handler) {
  auto client = makeTestClient(std::move(handler));
  std::pmr::string result;
  client->sync_process(
      result, std::pmr::string("key"), PmrStrings{"a", "b"}, 7);
  return result;
}

TEST(CppArenaRpcTest, SyncHandlerGetsArgumentsOnTheRequestArena) {
  EXPECT_EQ(process(std::make_shared<SyncHandler>()), "key:a:b:7");
}

} // namespace
} // namespace apache::thrift::test::arena_rpc

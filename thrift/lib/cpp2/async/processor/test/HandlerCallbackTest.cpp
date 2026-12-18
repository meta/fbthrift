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

#include <thrift/lib/cpp2/async/processor/HandlerCallback.h>

#include <memory>

#include <gtest/gtest.h>

namespace apache::thrift {
namespace {

struct State {
  bool* destroyed;
  ~State() { *destroyed = true; }
};

using Callback = detail::
    HandlerCallbackWithState<HandlerCallback<int>, std::unique_ptr<State>>;

TEST(HandlerCallbackWithStateTest, StateLivesAsLongAsTheCallback) {
  bool destroyed = false;
  auto callback = Callback::Ptr::make(std::make_unique<State>(&destroyed));
  HandlerCallbackPtr<int> handlerCopy = callback;
  EXPECT_EQ(callback->state()->destroyed, &destroyed);

  callback.reset();
  EXPECT_FALSE(destroyed);

  handlerCopy.reset();
  EXPECT_TRUE(destroyed);
}

} // namespace
} // namespace apache::thrift

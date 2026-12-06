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

#include <folly/Executor.h>
#include <folly/portability/GTest.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>

#include <concepts>
#include <thread>
#include <tuple>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::test {

class GenericAsyncDomain {
 public:
  explicit GenericAsyncDomain(folly::EventBase& eventBase) noexcept
      : domain_(eventBase) {}

  GenericAsyncDomain(
      folly::EventBase& eventBase, folly::Func& retained) noexcept
      : domain_(eventBase), retained_(&retained) {}

  bool inRunningDomainThread() noexcept = delete;
  bool operator==(const GenericAsyncDomain& other) const noexcept {
    return domain_ == other.domain_;
  }

  bool inRunningDomainThread() const noexcept {
    return domain_.inRunningDomainThread();
  }

  template <typename Function>
  void post(Function&& function) {
    if (retained_ == nullptr) {
      domain_.post(std::forward<Function>(function));
      return;
    }
    domain_.post(
        [retained = retained_,
         function = folly::Func(std::forward<Function>(function))]() mutable {
          *retained = std::move(function);
          (*retained)();
        });
  }

 private:
  EvbExecutionDomain domain_;
  folly::Func* retained_{nullptr};
};

static_assert(ExecutionDomain<GenericAsyncDomain>);
static_assert(!FollyExecutorDomain<GenericAsyncDomain>);
static_assert(!std::same_as<GenericAsyncDomain, EvbExecutionDomain>);

using GenericAsyncContext =
    detail::ContextFor<std::tuple<>, GenericAsyncDomain>;

struct GenericAsyncProbe {
  GenericAsyncContext* context{nullptr};
  GenericAsyncDomain* domain{nullptr};
  int reads{0};
  int removed{0};
  std::thread::id readThread;
};

class GenericAsyncHandler {
 public:
  explicit GenericAsyncHandler(GenericAsyncProbe* probe) noexcept
      : probe_(probe) {}

  void handlerAdded(GenericAsyncContext& ctx) noexcept {
    probe_->context = &ctx;
    probe_->domain = &ctx.executionDomain();
  }

  void handlerRemoved(GenericAsyncContext& ctx) noexcept {
    EXPECT_EQ(&ctx, probe_->context);
    EXPECT_EQ(&ctx.executionDomain(), probe_->domain);
    ++probe_->removed;
  }

  Result onRead(GenericAsyncContext& ctx, TypeErasedBox&& message) noexcept {
    EXPECT_EQ(&ctx, probe_->context);
    EXPECT_EQ(&ctx.executionDomain(), probe_->domain);
    EXPECT_TRUE(std::as_const(ctx.executionDomain()).inRunningDomainThread());
    probe_->readThread = std::this_thread::get_id();
    ++probe_->reads;
    return ctx.fireRead(std::move(message));
  }

  void onReadReady(GenericAsyncContext&) noexcept {}
  void onException(
      GenericAsyncContext& ctx, folly::exception_wrapper&& error) noexcept {
    ctx.fireException(std::move(error));
  }
  void onPipelineActive(GenericAsyncContext&) noexcept {}
  void onPipelineInactive(GenericAsyncContext&) noexcept {}

 private:
  GenericAsyncProbe* probe_;
};

struct GenericAsyncHead {
  Result onWrite(GenericAsyncContext&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

struct GenericAsyncTail {
  int value{0};

  Result onRead(GenericAsyncContext&, TypeErasedBox&& message) noexcept {
    value = message.get<int>();
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}
};

using GenericAsyncBuilder = PipelineBuilder<
    GenericAsyncHead,
    GenericAsyncTail,
    TestAllocator,
    pipeline_storage::Large,
    std::tuple<>,
    GenericAsyncDomain>;

} // namespace apache::thrift::fast_thrift::channel_pipeline::test

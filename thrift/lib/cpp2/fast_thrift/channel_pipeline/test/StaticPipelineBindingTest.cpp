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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/StaticPipelineBinding.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <concepts>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;
using detail::AdapterStorage;
using detail::StaticPipelineBinding;

struct BindingSignal : EventTag<> {};

class RecordingAdapter {
 public:
  using SubscribedEvents = Events<BindingSignal>;

  RecordingAdapter(std::vector<std::string>* trace, std::string name)
      : trace_(trace), name_(std::move(name)) {}

  Result adaptRead(TypeErasedBox&&) noexcept {
    record("read");
    return Result::Success;
  }
  Result adaptWrite(TypeErasedBox&&) noexcept {
    record("write");
    return Result::Backpressure;
  }
  void handlerAdded() noexcept { record("added"); }
  void handlerRemoved() noexcept { record("removed"); }
  void onPipelineActive() noexcept { record("active"); }
  void onReadReady() noexcept { record("readReady"); }
  void onException(folly::exception_wrapper&&) noexcept { record("exception"); }

  template <typename E>
    requires std::same_as<E, BindingSignal>
  void on() noexcept {
    record("signal");
  }

 private:
  void record(const char* call) { trace_->push_back(name_ + "." + call); }

  std::vector<std::string>* trace_;
  std::string name_;
};

constexpr auto kStillInactive = [] { return true; };

TEST(StaticPipelineBindingTest, BindReplacesAdapterAndCallsRemovedThenAdded) {
  std::vector<std::string> trace;
  RecordingAdapter first(&trace, "first");
  RecordingAdapter second(&trace, "second");
  StaticPipelineBinding<true> binding;

  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(first), kStillInactive),
      IsTrue());
  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(first), kStillInactive),
      IsTrue());
  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(second), kStillInactive),
      IsTrue());

  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "first.added", "first.removed", "second.added"}));
}

TEST(StaticPipelineBindingTest, FailedRecheckRejectsBind) {
  std::vector<std::string> trace;
  RecordingAdapter first(&trace, "first");
  RecordingAdapter second(&trace, "second");
  StaticPipelineBinding<true> binding;
  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(first), kStillInactive),
      IsTrue());

  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(second), [] { return false; }),
      IsFalse());

  EXPECT_THAT(binding.invoke<true>(TypeErasedBox{1}), Eq(Result::Error));
  EXPECT_THAT(
      trace, Eq(std::vector<std::string>{"first.added", "first.removed"}));
}

TEST(StaticPipelineBindingTest, SharedAdapterGetsEachCallOnce) {
  std::vector<std::string> trace;
  RecordingAdapter shared(&trace, "shared");
  StaticPipelineBinding<true> binding;

  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(shared), kStillInactive),
      IsTrue());
  EXPECT_THAT(
      binding.bind<false>(AdapterStorage::forWrite(shared), kStillInactive),
      IsTrue());
  binding.notifyRead<&AdapterStorage::onPipelineActive>();
  binding.notifyWrite<&AdapterStorage::onPipelineActive>();
  binding.fireReadEvent(eventKey<BindingSignal>(), nullptr);
  binding.fireWriteEvent(eventKey<BindingSignal>(), nullptr);

  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "shared.added", "shared.active", "shared.signal"}));
}

TEST(StaticPipelineBindingTest, CallsReachBoundAdapters) {
  std::vector<std::string> trace;
  RecordingAdapter reader(&trace, "reader");
  RecordingAdapter writer(&trace, "writer");
  StaticPipelineBinding<true> binding;
  EXPECT_THAT(binding.invoke<true>(TypeErasedBox{1}), Eq(Result::Error));
  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(reader), kStillInactive),
      IsTrue());
  EXPECT_THAT(
      binding.bind<false>(AdapterStorage::forWrite(writer), kStillInactive),
      IsTrue());

  EXPECT_THAT(binding.invoke<true>(TypeErasedBox{1}), Eq(Result::Success));
  EXPECT_THAT(
      binding.invoke<false>(TypeErasedBox{2}), Eq(Result::Backpressure));
  binding.onExceptionPastTail(
      folly::make_exception_wrapper<std::runtime_error>("past tail"));
  binding.onReadReady();
  binding.notifyRead<&AdapterStorage::onPipelineActive>();
  binding.notifyWrite<&AdapterStorage::onPipelineActive>();
  binding.fireReadEvent(eventKey<BindingSignal>(), nullptr);
  binding.fireWriteEvent(eventKey<BindingSignal>(), nullptr);

  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "reader.added",
          "writer.added",
          "reader.read",
          "writer.write",
          "reader.exception",
          "writer.readReady",
          "reader.active",
          "writer.active",
          "reader.signal",
          "writer.signal"}));
}

TEST(StaticPipelineBindingTest, DisabledFormDoesNothing) {
  std::vector<std::string> trace;
  RecordingAdapter adapter(&trace, "adapter");
  StaticPipelineBinding<false> binding;

  EXPECT_THAT(
      binding.bind<true>(AdapterStorage::forRead(adapter), kStillInactive),
      IsFalse());
  EXPECT_THAT(binding.invoke<true>(TypeErasedBox{1}), Eq(Result::Error));
  EXPECT_THAT(binding.invoke<false>(TypeErasedBox{2}), Eq(Result::Error));
  binding.onExceptionPastTail(
      folly::make_exception_wrapper<std::runtime_error>("past tail"));
  binding.onReadReady();
  binding.notifyRead<&AdapterStorage::onPipelineActive>();
  binding.notifyWrite<&AdapterStorage::onPipelineActive>();
  binding.fireReadEvent(eventKey<BindingSignal>(), nullptr);
  binding.fireWriteEvent(eventKey<BindingSignal>(), nullptr);

  EXPECT_THAT(trace, IsEmpty());
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test

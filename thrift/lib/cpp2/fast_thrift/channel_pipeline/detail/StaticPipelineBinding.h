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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineAdapter.h>

#include <folly/ExceptionWrapper.h>

#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

/**
 * The read adapter that a static pipeline binds past its tail, and the write
 * adapter that it binds past its head. The pipeline checks its own state
 * before a bind; this class keeps the rules that read only the adapters.
 *
 * One object bound to both sides gets each lifecycle call and each event once.
 * StaticPipelineBinding<false> holds nothing: a bind fails, a call past an end
 * returns Result::Error, and every other call does nothing.
 */
template <bool Enabled>
class StaticPipelineBinding {
 public:
  template <bool Read, typename Recheck>
  bool bind(AdapterStorage&&, const Recheck&) noexcept {
    return false;
  }

  template <auto Hook>
  void notifyRead() const noexcept {}

  template <auto Hook>
  void notifyWrite() const noexcept {}

  void fireReadEvent(EventKey, const void*) const noexcept {}

  void fireWriteEvent(EventKey, const void*) const noexcept {}

  template <bool Read>
  Result invoke(TypeErasedBox&&) const noexcept {
    return Result::Error;
  }

  void onExceptionPastTail(folly::exception_wrapper&&) const noexcept {}

  void onReadReady() const noexcept {}
};

template <>
class StaticPipelineBinding<true> {
 public:
  // Binds `adapter` to the read side if Read is true, else to the write side,
  // and returns whether it is bound. Only a new binding moves from `adapter`.
  //
  // Binding the bound object again calls nothing. Otherwise the old adapter
  // gets handlerRemoved(). If recheck() then returns false, the side stays
  // empty and bind() returns false. Else the new adapter gets handlerAdded();
  // an object bound to both sides gets neither hook.
  //
  // A bind that takes an owned old adapter off its side ends the side's
  // reference to it when bind() returns, also when the side stays empty.
  template <bool Read, typename Recheck>
  bool bind(AdapterStorage&& adapter, const Recheck& recheck) noexcept {
    AdapterStorage& binding = Read ? readAdapter_ : writeAdapter_;
    const AdapterStorage& other = Read ? writeAdapter_ : readAdapter_;
    if (binding.sameObject(adapter)) {
      return true;
    }

    auto previous = std::move(binding);
    if (!previous.sameObject(other)) {
      previous.handlerRemoved();
    }
    if (!recheck()) {
      return false;
    }

    binding = std::move(adapter);
    if (!binding.sameObject(other)) {
      binding.handlerAdded();
    }
    return true;
  }

  template <auto Hook>
  void notifyRead() const noexcept {
    (readAdapter_.*Hook)();
  }

  // Calls Hook on the write adapter, unless it is the read adapter too.
  template <auto Hook>
  void notifyWrite() const noexcept {
    if (!writeAdapter_.sameObject(readAdapter_)) {
      (writeAdapter_.*Hook)();
    }
  }

  void fireReadEvent(EventKey key, const void* payload) const noexcept {
    readAdapter_.fireEvent(key, payload);
  }

  // Passes the event to the write adapter, unless it is the read adapter too.
  void fireWriteEvent(EventKey key, const void* payload) const noexcept {
    if (!writeAdapter_.sameObject(readAdapter_)) {
      writeAdapter_.fireEvent(key, payload);
    }
  }

  // Passes `msg` to the read adapter if Read is true, else to the write
  // adapter, and returns its result, or Result::Error if that side is unbound.
  template <bool Read>
  Result invoke(TypeErasedBox&& msg) const noexcept {
    return (Read ? readAdapter_ : writeAdapter_).invoke(std::move(msg));
  }

  void onExceptionPastTail(folly::exception_wrapper&& e) const noexcept {
    readAdapter_.onException(std::move(e));
  }

  // Wakes only the write adapter, which sits past the head, where a read-ready
  // pass ends.
  void onReadReady() const noexcept { writeAdapter_.onReadReady(); }

 private:
  AdapterStorage readAdapter_;
  AdapterStorage writeAdapter_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

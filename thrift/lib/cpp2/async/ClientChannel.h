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

#include <optional>

#include <folly/io/async/AsyncTransport.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/PluggableFunction.h>
#include <thrift/lib/cpp2/async/HeaderChannel.h>

namespace apache::thrift {

struct ClientHostMetadata {
  std::optional<std::string> hostname;
  std::optional<apache::thrift::transport::THeader::StringToStringMap>
      otherMetadata;
};

namespace detail {
THRIFT_PLUGGABLE_FUNC_DECLARE(ClientHostMetadata, getClientHostMetadata);
THRIFT_PLUGGABLE_FUNC_DECLARE(
    void, hookForClientTransport, folly::AsyncTransport* transport);
} // namespace detail

/**
 * Interface for Thrift Client channels
 */
class ClientChannel : public RequestChannel, public HeaderChannel {
 public:
  ClientChannel();
  ~ClientChannel() override {}

  struct SaturationStatus {
    enum class SaturationType {
      INVALID = 0,
      REQUEST = 1,
    };
    SaturationType type = SaturationType::INVALID;
    uint32_t usedCapacity = 0;
    uint32_t capacity = 0;

    SaturationStatus() = default;

    SaturationStatus(uint32_t usedCap, uint32_t cap)
        : type(SaturationType::REQUEST), usedCapacity(usedCap), capacity(cap) {}
  };

  using Ptr =
      std::unique_ptr<ClientChannel, folly::DelayedDestruction::Destructor>;

  virtual folly::AsyncTransport* getTransport() = 0;

  virtual bool good() = 0;

  virtual SaturationStatus getSaturationStatus() = 0;

  virtual void attachEventBase(folly::EventBase*) = 0;
  virtual void detachEventBase() = 0;
  virtual bool isDetachable() = 0;

  virtual uint32_t getTimeout() = 0;
  virtual void setTimeout(uint32_t ms) = 0;

  virtual void closeNow() = 0;
  virtual CLIENT_TYPE getClientType() = 0;

  virtual void setOnDetachable(folly::Function<void()> onDetachable) {
    onDetachable_ = std::move(onDetachable);
  }

  virtual void unsetOnDetachable() { onDetachable_ = nullptr; }

 protected:
  // This should be called by the implementation to notify observer (if any)
  // that the channel became detachable.
  void notifyDetachable() {
    DCHECK(getEventBase()->isInEventBaseThread());
    DCHECK(isDetachable());
    if (!onDetachable_) {
      return;
    }
    onDetachable_();
  }

  static const std::optional<ClientHostMetadata>& getHostMetadata();

  // For destroy() overrides of channels whose teardown has to run on their
  // EventBase thread; call it before any teardown. Called on another thread
  // while `evb` runs, it queues destroy() on `evb` and returns true, and the
  // override returns without tearing anything down; the queued call re-enters
  // the virtual destroy() on the EventBase thread. It runs after work already
  // queued on `evb`, or in ~EventBase before its runOnDestruction callbacks if
  // the loop stops first. Teardown, including CloseCallback::channelClosed(),
  // then happens on the EventBase thread after destroy() has returned, so
  // objects given to the channel must outlive it or be cleared on that thread
  // first. A strict-loop EventBase that is not running also queues. `evb` must
  // be null or alive; keep it with an EventBaseDestructionWatch.
  bool deferDestroyToEventBase(folly::EventBase* evb);

  // Sets a channel's EventBase pointer to nullptr in the loop-callback pass of
  // ~EventBase, which runs after its destruction callbacks, so that loop
  // callbacks already scheduled there, such as a detachable notification,
  // still see the EventBase. With loopCallbacksTimeslice set, ~EventBase's
  // single deadline-enforced pass may leave it unrun.
  class DeferredEventBaseClear final : public folly::EventBase::LoopCallback {
   public:
    explicit DeferredEventBaseClear(folly::EventBase*& evb) : evb_(evb) {}

    // Call from a destruction callback of `evb`.
    void schedule(folly::EventBase& evb) {
      target_ = &evb;
      evb.runInLoop(this);
    }

   private:
    void runLoopCallback() noexcept override {
      if (evb_ == target_) {
        evb_ = nullptr;
      }
    }

    folly::EventBase*& evb_;
    folly::EventBase* target_{nullptr};
  };

  // Sets the watched pointer to nullptr in the loop-callback pass of
  // ~EventBase, after all its destruction callbacks, so that a channel
  // outliving its EventBase is destroyed in place. That EventBase's
  // destruction must complete before destroy() is called.
  class EventBaseDestructionWatch final
      : public folly::EventBase::OnDestructionCallback {
   public:
    explicit EventBaseDestructionWatch(folly::EventBase*& evb)
        : evb_(evb), clear_(evb) {}
    EventBaseDestructionWatch(const EventBaseDestructionWatch&) = delete;
    EventBaseDestructionWatch& operator=(const EventBaseDestructionWatch&) =
        delete;
    EventBaseDestructionWatch(EventBaseDestructionWatch&&) = delete;
    EventBaseDestructionWatch& operator=(EventBaseDestructionWatch&&) = delete;
    ~EventBaseDestructionWatch() override { cancel(); }

    // Call after every change to the watched pointer. The pointer is cleared
    // in ~EventBase's loop-callback pass, after all its destruction callbacks.
    void rewatch();

   private:
    void onEventBaseDestruction() noexcept override {
      if (evb_ != nullptr) {
        clear_.schedule(*evb_);
      }
    }

    folly::EventBase*& evb_;
    DeferredEventBaseClear clear_;
  };

 private:
  folly::Function<void()> onDetachable_;
};
} // namespace apache::thrift

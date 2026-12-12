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

#include <vector>

#include <folly/ExceptionWrapper.h>
#include <folly/Likely.h>

#include <thrift/lib/cpp2/transport/rocket/client/RequestContext.h>

namespace apache::thrift::rocket {

class RequestContextQueue {
 public:
  RequestContextQueue() = default;

  ~RequestContextQueue() {
    DCHECK(writeScheduledQueue_.empty());
    DCHECK(writeSendingQueue_.empty());
    DCHECK(writeSentQueue_.empty());
    DCHECK_EQ(numRequestResponseContexts_, size_t{0});
  }

  void enqueueScheduledWrite(RequestContext& req) noexcept;

  template <typename F>
  void prepareNextScheduledWritesBatch(F&& foreachRequest) noexcept {
    while (!writeScheduledQueue_.empty()) {
      auto& req = writeScheduledQueue_.front();
      writeScheduledQueue_.pop_front();

      DCHECK(req.state_ == State::WRITE_SCHEDULED);
      req.state_ = State::WRITE_SENDING;
      if (req.isRequestResponse()) {
        req.scheduleTimeoutForResponse();
      }
      writeSendingQueue_.push_back(req);

      if (writeScheduledQueue_.empty()) {
        req.lastInWriteBatch_ = true;
      }

      foreachRequest(req);
    }
  }

  template <typename F>
  void markNextSendingBatchAsSent(F&& foreachRequest) noexcept {
    CHECK(!writeSendingQueue_.empty()) << "empty queue";
    for (bool lastInBatch = false; !lastInBatch;) {
      CHECK(!writeSendingQueue_.empty()) << "missing end of batch marker";
      auto& req = writeSendingQueue_.front();
      writeSendingQueue_.pop_front();
      DCHECK(req.state() == State::WRITE_SENDING);

      if (req.isDummyEndOfBatchMarker_) {
        DCHECK(req.lastInWriteBatch_);
        delete &req;
        return;
      }

      lastInBatch = req.lastInWriteBatch_;
      req.state_ = State::WRITE_SENT;
      // Move req to the WRITE_SENT queue even if req is not a
      // REQUEST_RESPONSE request.
      writeSentQueue_.push_back(req);

      foreachRequest(req);
    }
  }

  void timeOutSendingRequest(RequestContext& req) noexcept;
  void abortSentRequest(
      RequestContext& req, transport::TTransportException ex) noexcept;

  void markAsResponded(RequestContext& req) noexcept;

  void failAllScheduledWrites(folly::exception_wrapper ew);
  void failAllSentWrites(folly::exception_wrapper ew);

  RequestContext* getRequestResponseContext(StreamId streamId);

  bool startBufferingRequests() {
    if (!writeBufferQueue_) {
      writeBufferQueue_.reset(new RequestContext::Queue());
      return true;
    }
    return false;
  }

  bool resolveWriteBuffer(uint32_t serverVersion) {
    if (!writeBufferQueue_) {
      return false;
    }
    auto queue = std::move(writeBufferQueue_);
    if (queue->empty()) {
      return false;
    }
    while (!queue->empty()) {
      auto& req = queue->front();
      queue->pop_front();
      req.initWithVersion(serverVersion);
      enqueueScheduledWrite(req);
    }
    return true;
  }

 private:
  static constexpr size_t kDefaultNumBuckets = 128;
  static_assert((kDefaultNumBuckets & (kDefaultNumBuckets - 1)) == 0);

  // Only REQUEST_RESPONSE contexts are ever inserted/looked up in this table.
  // Allows response payloads to be matched with requests. (Streams have a
  // different mechanism for doing this, since there are potentially many
  // response payloads per initiating REQUEST_STREAM context.)
  //
  // An intrusive chained hash table keyed by stream id, with each bucket a
  // singly linked list through RequestContext::nextInBucket_, so tracking a
  // request does not allocate. The bucket count is a power of 2 that doubles
  // when the table holds more contexts than buckets. The client allocates odd
  // stream ids in increasing order, so `streamId >> 1` gives consecutive
  // requests consecutive buckets.
  std::vector<RequestContext*> requestResponseContexts_ =
      std::vector<RequestContext*>(kDefaultNumBuckets);
  size_t numRequestResponseContexts_ = 0;

  using State = RequestContext::State;

  std::unique_ptr<RequestContext::Queue> writeBufferQueue_;
  // Requests for which AsyncSocket::writev() has not been called yet
  RequestContext::Queue writeScheduledQueue_;
  // Requests for which AsyncSocket::writev() has been called but completion
  // of the write to the underlying transport (successful or otherwise) is
  // still pending.
  RequestContext::Queue writeSendingQueue_;
  // Once the attempt to write a request to the socket is complete, the
  // request moves to this queue. Note that the request flows into this queue
  // even if the write to the socket failed, i.e., regardless of whether
  // writeSuccess() or writeErr() was called.
  RequestContext::Queue writeSentQueue_;

  void failQueue(RequestContext::Queue& queue, folly::exception_wrapper ew);

  void removeFromWriteSendingQueue(RequestContext& req) noexcept;

  RequestContext*& bucketFor(StreamId streamId) {
    return requestResponseContexts_
        [(static_cast<uint32_t>(streamId) >> 1) &
         (requestResponseContexts_.size() - 1)];
  }

  // Does nothing if a context with the same stream id is already tracked.
  void trackIfRequestResponse(RequestContext& req) {
    if (!req.isRequestResponse()) {
      return;
    }
    if (UNLIKELY(
            numRequestResponseContexts_ > requestResponseContexts_.size())) {
      growBuckets();
    }
    auto& head = bucketFor(req.streamId_);
    for (auto* ctx = head; ctx != nullptr; ctx = ctx->nextInBucket_) {
      if (ctx->streamId_ == req.streamId_) {
        return;
      }
    }
    DCHECK(!req.isTracked());
    req.nextInBucket_ = head;
    head = &req;
    ++numRequestResponseContexts_;
  }

  // Untracks the context with req's stream id, if any.
  void untrackIfRequestResponse(RequestContext& req) {
    if (!req.isRequestResponse()) {
      return;
    }
    for (auto** link = &bucketFor(req.streamId_); *link != nullptr;
         link = &(*link)->nextInBucket_) {
      auto* ctx = *link;
      if (ctx->streamId_ == req.streamId_) {
        *link = ctx->nextInBucket_;
        ctx->nextInBucket_ = ctx;
        --numRequestResponseContexts_;
        return;
      }
    }
  }

  void growBuckets();
};

} // namespace apache::thrift::rocket

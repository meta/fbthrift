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
#include <folly/Function.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/FollyExecutorDomain.h>

#include <glog/logging.h>

#include <cstddef>
#include <memory>
#include <typeinfo>
#include <utility>

namespace apache::thrift::fast_thrift::channel_pipeline::detail {

struct ExecutionDomainOps {
  const std::type_info& type;
  std::size_t size;
  std::size_t alignment;
  void (*construct)(void* storage, void* source);
  void (*destroy)(void*) noexcept;
  bool (*inRunningDomainThread)(const void*) noexcept;
  void (*post)(void*, folly::Function<void()>&&);
  folly::Executor* (*getExecutor)(const void*) noexcept;
};

struct ExecutionDomainSource {
  const ExecutionDomainOps& ops;
  void* object;
};

template <ExecutionDomain D>
ExecutionDomainSource executionDomainSource(
    std::type_identity_t<D>&& domain) noexcept {
  static const ExecutionDomainOps ops{
      typeid(D),
      sizeof(D),
      alignof(D),
      [](void* storage, void* source) {
        std::construct_at(
            static_cast<D*>(storage), std::move(*static_cast<D*>(source)));
      },
      [](void* domain) noexcept { std::destroy_at(static_cast<D*>(domain)); },
      [](const void* domain) noexcept {
        return static_cast<const D*>(domain)->inRunningDomainThread();
      },
      [](void* domain, folly::Function<void()>&& task) {
        static_cast<D*>(domain)->post(std::move(task));
      },
      [](const void* domain) noexcept -> folly::Executor* {
        if constexpr (FollyExecutorDomain<D>) {
          return static_cast<const D*>(domain)->getExecutor();
        } else {
          return nullptr;
        }
      }};
  return {ops, std::addressof(domain)};
}

class OwnedExecutionDomain {
 public:
  OwnedExecutionDomain(ExecutionDomainSource source, void* storage)
      : storage_(storage), ops_(&source.ops) {
    ops_->construct(storage_, source.object);
  }

  OwnedExecutionDomain(const OwnedExecutionDomain&) = delete;
  OwnedExecutionDomain& operator=(const OwnedExecutionDomain&) = delete;
  OwnedExecutionDomain(OwnedExecutionDomain&&) = delete;
  OwnedExecutionDomain& operator=(OwnedExecutionDomain&&) = delete;

  ~OwnedExecutionDomain() { ops_->destroy(storage_); }

  folly::EventBase* eventBase() const noexcept {
    if (ops_->type == typeid(EvbExecutionDomain)) {
      return static_cast<const EvbExecutionDomain*>(storage_)->getExecutor();
    }
    return nullptr;
  }

  void* get(const std::type_info& type) const noexcept {
    CHECK(type == ops_->type)
        << "Context execution domain type does not match pipeline";
    return storage_;
  }

  bool inRunningDomainThread() const noexcept {
    return ops_->inRunningDomainThread(storage_);
  }

  // The task can release this owner before post() returns.
  void post(folly::Function<void()>&& task) {
    ops_->post(storage_, std::move(task));
  }

  // Null when the domain has no Folly executor.
  folly::Executor* getExecutor() const noexcept {
    return ops_->getExecutor(storage_);
  }

 private:
  void* storage_;
  const ExecutionDomainOps* ops_;
};

} // namespace apache::thrift::fast_thrift::channel_pipeline::detail

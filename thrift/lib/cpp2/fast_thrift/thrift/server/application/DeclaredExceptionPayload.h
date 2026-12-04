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

#include <memory>
#include <stdexcept>

#include <folly/ExceptionWrapper.h>
#include <thrift/lib/cpp2/Thrift.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/RpcMessage.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/ResponseError.h>

namespace apache::thrift::fast_thrift::thrift::application {

template <typename T>
concept ThriftException = apache::thrift::is_thrift_exception_v<T>;

template <ThriftException T>
struct DeclaredExceptionPayload {
  DeclaredExceptionPayload() = default;

  explicit DeclaredExceptionPayload(const folly::exception_wrapper& exception)
      : value(getException(exception)),
        metadata(
            std::make_unique<DeclaredExceptionMetadata>(
                DeclaredExceptionMetadata{
                    .name = exception.class_name().toStdString(),
                    .what = exception.what().toStdString(),
                    .classification =
                        getDeclaredExceptionClassification<T>(exception)})) {}

  T value;
  // Captured from the original exception before copying its Thrift value.
  // Null means serialization must derive metadata from value's type.
  std::unique_ptr<DeclaredExceptionMetadata> metadata;

 private:
  static const T& getException(const folly::exception_wrapper& exception) {
    const auto* value = exception.get_exception<T>();
    if (!value) {
      throw std::invalid_argument("Exception does not match declared payload");
    }
    return *value;
  }
};

} // namespace apache::thrift::fast_thrift::thrift::application

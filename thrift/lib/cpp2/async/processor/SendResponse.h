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

#include <stdexcept>
#include <type_traits>
#include <utility>

#include <folly/lang/Cast.h>
#include <thrift/lib/cpp2/async/processor/HandlerCallback.h>
#include <thrift/lib/cpp2/async/processor/RequestParams.h>

namespace apache::thrift {

namespace detail {

template <typename T>
HandlerCallback<T>& claimHandlerCallback(const RequestParams& params) {
  auto* const base = RequestParamsUnsafeAPI::getHandlerCallback(params);
  if (base == nullptr ||
      !HandlerCallbackUnsafeAPI::isSendResponseAllowed(*base)) {
    throw std::logic_error(
        "sendResponse requires a request handled by a co_ method");
  }
  auto* const callback = folly::down_cast<HandlerCallback<T>>(base);
  if (!HandlerCallbackUnsafeAPI::claimResponseForSend(*callback)) {
    throw std::logic_error("sendResponse called after the response was sent");
  }
  return *callback;
}

} // namespace detail

// Avoid calling sendResponse after the handler returns, which can access a
// freed callback. This should be caught at debug time in sanitized builds.
template <typename T>
  requires std::is_lvalue_reference_v<
      typename detail::HandlerCallbackHelper<T>::InputType>
void sendResponse(RequestParams params, T response) {
  detail::claimHandlerCallback<T>(params).complete(
      folly::Try<T>(std::move(response)));
}

inline void sendResponse(RequestParams params) {
  detail::claimHandlerCallback<void>(params).complete(
      folly::Try<folly::Unit>(folly::unit));
}

} // namespace apache::thrift

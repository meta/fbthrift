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
#include <utility>

#include <Python.h>
#include <folly/Executor.h>
#include <folly/python/AsyncioExecutor.h>
#include <folly/python/executor.h>

namespace apache::thrift::python::test {

// Stands in for native stream code: it holds a keep-alive on the folly
// executor of the loop it was created on, as
// `createAsyncIteratorFromPyIterator` does, and later posts one Python call
// through that executor. The posted call keeps the keep-alive until it runs,
// as `folly::via` does.
class NativeExecutorWorkForTest {
 public:
  NativeExecutorWorkForTest() : executor_(holdRunningLoopExecutor()) {}

  // The file descriptor the running loop watches to run its folly executor's
  // queued work. Reading it takes no keep-alive.
  static int runningLoopExecutorFileno() {
    auto* executor =
        dynamic_cast<folly::python::NotificationQueueAsyncioExecutor*>(
            folly::python::getExecutor());
    if (executor == nullptr) {
      throw std::runtime_error(
          "the running loop has no NotificationQueueAsyncioExecutor");
    }
    return executor->fileno();
  }

  void post(PyObject* callback) {
    if (!executor_) {
      throw std::logic_error(
          "post() runs at most once, and not after release()");
    }
    Py_INCREF(callback);
    folly::Executor* executor = executor_.get();
    executor->add([keepAlive = std::move(executor_), callback] {
      PyObject* result = PyObject_CallObject(callback, nullptr);
      if (result == nullptr) {
        PyErr_WriteUnraisable(callback);
      }
      Py_XDECREF(result);
      Py_DECREF(callback);
    });
  }

  // Gives back the keep-alive if post() has not taken it.
  void release() { executor_.reset(); }

 private:
  static folly::Executor::KeepAlive<> holdRunningLoopExecutor() {
    folly::Executor* executor = folly::python::getExecutor();
    if (executor == nullptr) {
      throw std::runtime_error("no running loop has a folly executor");
    }
    return folly::getKeepAliveToken(executor);
  }

  folly::Executor::KeepAlive<> executor_;
};

} // namespace apache::thrift::python::test

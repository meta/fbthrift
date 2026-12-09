# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# distutils: language = c++

from libcpp.memory cimport make_unique, unique_ptr


cdef extern from "thrift/lib/python/server/execution/test/NativeExecutorWorkTestHelper.h" namespace "apache::thrift::python::test":
    cdef cppclass cNativeExecutorWorkForTest "apache::thrift::python::test::NativeExecutorWorkForTest":
        cNativeExecutorWorkForTest() except +
        @staticmethod
        int runningLoopExecutorFileno() except +
        void post(object callback) except +
        void release()


cdef class NativeExecutorWork:
    """Create on a running loop. `post()` sends one call through that loop's
    folly executor, which keeps a keep-alive on it until the call runs."""

    cdef unique_ptr[cNativeExecutorWorkForTest] _work

    def __cinit__(self):
        self._work = make_unique[cNativeExecutorWorkForTest]()

    @staticmethod
    def running_loop_executor_fileno():
        return cNativeExecutorWorkForTest.runningLoopExecutorFileno()

    def post(self, callback):
        self._work.get().post(callback)

    def release(self):
        self._work.get().release()

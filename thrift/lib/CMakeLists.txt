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

include(FindPackageHandleStandardArgs)

set(LIB_HOME ${CMAKE_CURRENT_SOURCE_DIR})

add_subdirectory(cpp)
add_subdirectory(cpp2)
if (THRIFT_PYTHON)
  add_subdirectory(python)
endif ()
# DEPRECATED: on Linux, use thrift-python instead.
if (THRIFT_PY_DEPRECATED)
  add_subdirectory(py)
endif ()

set(LIB_DIRS thrift cpp cpp2 python py3)
foreach (dir ${LIB_DIRS})
  install(
    DIRECTORY ${dir} "${CMAKE_CURRENT_BINARY_DIR}/${dir}"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/thrift/lib
    FILES_MATCHING
    PATTERN "*.h"
    PATTERN "*.tcc"
    PATTERN CMakeFiles EXCLUDE)
endforeach ()

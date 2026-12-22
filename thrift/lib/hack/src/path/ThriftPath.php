<?hh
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
 *
 */

module thrift.path;

/**
 * A path from a root type to a value inside it: the C++ `Path`. Get one from
 * `ThriftPathBuilder::path()`. It stays as it was when the builder takes
 * more steps.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPath {

  internal function __construct(
    private ThriftTypeRef $rootType,
    private vec<ThriftPathComponent> $components,
    private ThriftTypeRef $targetType,
  )[] {}

  public function rootType()[]: ThriftTypeRef {
    return $this->rootType;
  }

  /**
   * The steps from the root, in order.
   */
  public function components()[]: vec<ThriftPathComponent> {
    return $this->components;
  }

  /**
   * The type the last step leads to, or the root type for a path without
   * steps. Type contexts don't count, as in C++ `Path::targetType`.
   */
  public function targetType()[]: ThriftTypeRef {
    return $this->targetType;
  }
}

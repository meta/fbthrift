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
 * A value whose wire type doesn't fit its type, as C++
 * `MismatchedFieldInfo`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftMismatchedFieldInfo {

  internal function __construct(
    private ThriftPath $path,
    private string $expectedType,
    private string $actualType,
  )[] {}

  public function path()[]: ThriftPath {
    return $this->path;
  }

  /**
   * The type the value should have, named as paths name types.
   */
  public function expectedType()[]: string {
    return $this->expectedType;
  }

  /**
   * The wire type the bytes give, named as C++ `debugStringForTType` names
   * it.
   */
  public function actualType()[]: string {
    return $this->actualType;
  }
}

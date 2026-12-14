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

use namespace FlibSL\{C, Dict, Math, Str, Vec}; // @oss-enable

module thrift.type_system;

/**
 * A value of an enum: the Hack counterpart of the C++ `EnumNode::Value`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftEnumValueDefinition {

  internal function __construct(
    private string $name,
    private int $datum,
    private dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations,
  )[] {}

  public function name()[]: string {
    return $this->name;
  }

  public function datum()[]: int {
    return $this->datum;
  }

  /**
   * Annotation values by annotation type URI.
   */
  public function annotations(
  )[]: dict<string, facebook\thrift\type_system\SerializableRecord> {
    return $this->annotations;
  }
}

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

// @oss-disable: <<Oncalls('thrift')>>
final class ThriftEnumTypeRef extends ThriftUserDefinedTypeRef {

  <<__Override>>
  final public function asEnum()[]: ThriftEnumTypeRef {
    return $this;
  }

  internal function __construct(
    ThriftTypeSystem $type_system,
    string $uri,
    private facebook\thrift\type_system\SerializableEnumDefinition $definition,
  )[] {
    parent::__construct(
      ThriftTypeRefKind::ENUM,
      TType::I32,
      $uri,
      $type_system,
      $definition->annotations,
    );
  }

  /**
   * The values, in definition order.
   */
  <<__Memoize>>
  public function values()[]: vec<ThriftEnumValueDefinition> {
    return Vec\map(
      $this->definition->values,
      $value ==> new ThriftEnumValueDefinition(
        $value->name,
        $value->datum,
        $value->annotations,
      ),
    );
  }

  /**
   * Value names by value, the form protocols that write enums by name take.
   */
  <<__Memoize>>
  public function namesByValue()[]: dict<int, string> {
    return Dict\pull(
      $this->definition->values,
      $value ==> $value->name,
      $value ==> $value->datum,
    );
  }
}

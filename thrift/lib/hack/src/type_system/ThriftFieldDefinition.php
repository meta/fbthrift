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

module thrift.type_system;

/**
 * A field of a struct or union, equivalent to C++
 * `type_system::FieldDefinition`. Built on first use from the generated
 * `SerializableFieldDefinition`, with its type resolved to a `ThriftTypeRef`;
 * an unset identity or presence reads as its default, as in C++, so
 * accessors aren't nullable.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftFieldDefinition {

  internal function __construct(
    private int $id,
    private string $name,
    private facebook\thrift\type_system\PresenceQualifier $presence,
    private ThriftTypeRef $type,
    private ?facebook\thrift\type_system\SerializableRecord $customDefault,
    private dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations,
  )[] {}

  public function id()[]: int {
    return $this->id;
  }

  /**
   * The IDL name.
   */
  public function name()[]: string {
    return $this->name;
  }

  public function presence()[]: facebook\thrift\type_system\PresenceQualifier {
    return $this->presence;
  }

  public function type()[]: ThriftTypeRef {
    return $this->type;
  }

  /**
   * The IDL default, when the field declares one.
   */
  public function customDefault(
  )[]: ?facebook\thrift\type_system\SerializableRecord {
    return $this->customDefault;
  }

  /**
   * Annotation values by annotation type URI.
   */
  public function annotations(
  )[]: dict<string, facebook\thrift\type_system\SerializableRecord> {
    return $this->annotations;
  }
}

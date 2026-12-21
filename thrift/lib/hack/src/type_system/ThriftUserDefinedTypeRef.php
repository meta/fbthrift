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
 * A struct, union, enum or opaque alias, identified by its URI.
 */
<<
  __Sealed(
    ThriftStructuredTypeRef::class,
    ThriftEnumTypeRef::class,
    ThriftOpaqueAliasTypeRef::class,
  ),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftUserDefinedTypeRef extends ThriftTypeRef {

  internal function __construct(
    ThriftTypeRefKind $kind,
    TType $wire_type,
    protected string $uri,
    private dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations,
  )[] {
    parent::__construct($kind, $wire_type);
  }

  /**
   * Annotation values by annotation type URI.
   */
  final public function annotations(
  )[]: dict<string, facebook\thrift\type_system\SerializableRecord> {
    return $this->annotations;
  }

  final public function uri()[]: string {
    return $this->uri;
  }

  <<__Override>>
  final public function id()[]: facebook\thrift\type_system\TypeId {
    return ThriftTypeIds::uri($this->uri);
  }

  <<__Override>>
  final public function typeName()[]: string {
    return $this->uri;
  }

  <<__Override>>
  final public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool {
    return $other is ThriftUserDefinedTypeRef &&
      $other->kind === $this->kind &&
      $other->uri === $this->uri;
  }
}

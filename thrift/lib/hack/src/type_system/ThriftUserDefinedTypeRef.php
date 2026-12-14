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
  Oncalls('thrift'),
// @oss-disable: >>
abstract class ThriftUserDefinedTypeRef extends ThriftTypeRef {

  internal function __construct(
    ThriftTypeRefKind $kind,
    private string $uri,
    private ThriftTypeSystem $typeSystem,
    private dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations,
  )[] {
    parent::__construct($kind);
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

  final protected function typeSystem()[]: ThriftTypeSystem {
    return $this->typeSystem;
  }

  <<__Override>>
  final public function typeName()[]: string {
    return $this->uri;
  }

  <<__Override>>
  final public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool {
    return $other is ThriftUserDefinedTypeRef &&
      $other->kind() === $this->kind() &&
      $other->uri === $this->uri;
  }
}

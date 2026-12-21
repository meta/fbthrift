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
 * One Thrift type: the Hack counterpart of the C++ `type_system::TypeRef`.
 * Each kind has its own class. Code that handles several kinds switches on
 * `kind()` and narrows with `as`.
 */
<<
  __Sealed(
    ThriftPrimitiveTypeRef::class,
    ThriftListTypeRef::class,
    ThriftSetTypeRef::class,
    ThriftMapTypeRef::class,
    ThriftUserDefinedTypeRef::class,
  ),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftTypeRef {

  internal function __construct(
    protected ThriftTypeRefKind $kind,
    private TType $wireType,
  )[] {}

  final public function kind()[]: ThriftTypeRefKind {
    return $this->kind;
  }

  /**
   * The type protocols write this type's values as, as C++ `ToTTypeFn` gives
   * it. An opaque alias is written as its target.
   */
  final public function wireType()[]: TType {
    return $this->wireType;
  }

  final public function isStructured()[]: bool {
    return $this->kind === ThriftTypeRefKind::STRUCT ||
      $this->kind === ThriftTypeRefKind::UNION;
  }

  final public function isStruct()[]: bool {
    return $this->kind === ThriftTypeRefKind::STRUCT;
  }

  final public function isUnion()[]: bool {
    return $this->kind === ThriftTypeRefKind::UNION;
  }

  final public function isEnum()[]: bool {
    return $this->kind === ThriftTypeRefKind::ENUM;
  }

  final public function isAny()[]: bool {
    return $this->kind === ThriftTypeRefKind::ANY;
  }

  final public function isOpaqueAlias()[]: bool {
    return $this->kind === ThriftTypeRefKind::OPAQUE_ALIAS;
  }

  final public function isList()[]: bool {
    return $this->kind === ThriftTypeRefKind::LIST;
  }

  final public function isSet()[]: bool {
    return $this->kind === ThriftTypeRefKind::SET;
  }

  final public function isMap()[]: bool {
    return $this->kind === ThriftTypeRefKind::MAP;
  }

  /**
   * The name of the type's C++ `TypeId`: the URI of a user-defined type, the
   * Thrift name of a primitive, or `list<x>`, `set<x>` and `map<k, v>`.
   */
  abstract public function typeName()[]: string;

  /**
   * Whether both refer to the same Thrift type, as C++ compares `TypeId`s:
   * kind, URI and children. Types from different type systems can be equal.
   */
  abstract public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool;
}

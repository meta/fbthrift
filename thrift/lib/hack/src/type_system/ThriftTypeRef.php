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
 * `kind()` and narrows with `asList()` and the like.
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
   * The wire type protocols use for this type's values, as C++ `ToTTypeFn`
   * gives it. An opaque alias uses its target's.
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
   * The generated `TypeId` naming the type, the form definitions and shipped
   * type systems use to refer to it, as C++ `TypeRef::id()`. Resolving it in
   * a type system that defines the type gives an identical type.
   */
  abstract public function id()[]: facebook\thrift\type_system\TypeId;

  public function asList()[]: ThriftListTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not a list.",
    );
  }

  public function asSet()[]: ThriftSetTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not a set.",
    );
  }

  public function asMap()[]: ThriftMapTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not a map.",
    );
  }

  public function asStructured()[]: ThriftStructuredTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not a struct or union.",
    );
  }

  public function asStruct()[]: ThriftStructTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not a struct.",
    );
  }

  public function asUnion()[]: ThriftUnionTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not a union.",
    );
  }

  public function asEnum()[]: ThriftEnumTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not an enum.",
    );
  }

  public function asOpaqueAlias()[]: ThriftOpaqueAliasTypeRef {
    throw new ThriftInvalidTypeException(
      "Type '".$this->typeName()."' is not an opaque alias.",
    );
  }

  /**
   * Whether both refer to the same Thrift type, as C++ compares `TypeId`s:
   * kind, URI and children. Types from different type systems can be equal.
   */
  abstract public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool;
}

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
 * `list<T>`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftListTypeRef extends ThriftTypeRef {

  <<__Override>>
  final public function asList()[]: ThriftListTypeRef {
    return $this;
  }

  internal function __construct(private ThriftTypeRef $elementType)[] {
    parent::__construct(ThriftTypeRefKind::LIST, TType::LST);
  }

  public function elementType()[]: ThriftTypeRef {
    return $this->elementType;
  }

  <<__Override>>
  public function id()[]: facebook\thrift\type_system\TypeId {
    return ThriftTypeIds::list($this->elementType->id());
  }

  <<__Override>>
  public function typeName()[]: string {
    return 'list<'.$this->elementType->typeName().'>';
  }

  <<__Override>>
  public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool {
    return $other is ThriftListTypeRef &&
      $this->elementType->isEqualIdentityTo($other->elementType);
  }
}

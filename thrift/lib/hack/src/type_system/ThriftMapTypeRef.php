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
 * `map<K, V>`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftMapTypeRef extends ThriftTypeRef {

  <<__Override>>
  final public function asMap()[]: ThriftMapTypeRef {
    return $this;
  }

  internal function __construct(
    private ThriftTypeRef $keyType,
    private ThriftTypeRef $valueType,
  )[] {
    parent::__construct(ThriftTypeRefKind::MAP, TType::MAP);
  }

  public function keyType()[]: ThriftTypeRef {
    return $this->keyType;
  }

  public function valueType()[]: ThriftTypeRef {
    return $this->valueType;
  }

  <<__Override>>
  public function id()[]: facebook\thrift\type_system\TypeId {
    return ThriftTypeIds::map($this->keyType->id(), $this->valueType->id());
  }

  <<__Override>>
  public function typeName()[]: string {
    return
      'map<'.$this->keyType->typeName().', '.$this->valueType->typeName().'>';
  }

  <<__Override>>
  public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool {
    return $other is ThriftMapTypeRef &&
      $this->keyType->isEqualIdentityTo($other->keyType) &&
      $this->valueType->isEqualIdentityTo($other->valueType);
  }
}

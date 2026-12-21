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
 * `bool` to `binary`, and `any`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPrimitiveTypeRef extends ThriftTypeRef {

  const dict<ThriftTypeRefKind, string> NAMES = dict[
    ThriftTypeRefKind::BOOL => 'bool',
    ThriftTypeRefKind::BYTE => 'byte',
    ThriftTypeRefKind::I16 => 'i16',
    ThriftTypeRefKind::I32 => 'i32',
    ThriftTypeRefKind::I64 => 'i64',
    ThriftTypeRefKind::FLOAT => 'float',
    ThriftTypeRefKind::DOUBLE => 'double',
    ThriftTypeRefKind::STRING => 'string',
    ThriftTypeRefKind::BINARY => 'binary',
    ThriftTypeRefKind::ANY => 'any',
  ];

  <<__Override>>
  public function id()[]: facebook\thrift\type_system\TypeId {
    switch ($this->kind) {
      case ThriftTypeRefKind::BOOL:
        return ThriftTypeIds::bool();
      case ThriftTypeRefKind::BYTE:
        return ThriftTypeIds::byte();
      case ThriftTypeRefKind::I16:
        return ThriftTypeIds::i16();
      case ThriftTypeRefKind::I32:
        return ThriftTypeIds::i32();
      case ThriftTypeRefKind::I64:
        return ThriftTypeIds::i64();
      case ThriftTypeRefKind::FLOAT:
        return ThriftTypeIds::float();
      case ThriftTypeRefKind::DOUBLE:
        return ThriftTypeIds::double();
      case ThriftTypeRefKind::STRING:
        return ThriftTypeIds::string();
      case ThriftTypeRefKind::BINARY:
        return ThriftTypeIds::binary();
      case ThriftTypeRefKind::ANY:
        return ThriftTypeIds::any();
      case ThriftTypeRefKind::LIST:
      case ThriftTypeRefKind::SET:
      case ThriftTypeRefKind::MAP:
      case ThriftTypeRefKind::STRUCT:
      case ThriftTypeRefKind::UNION:
      case ThriftTypeRefKind::ENUM:
      case ThriftTypeRefKind::OPAQUE_ALIAS:
        invariant_violation('Primitive types have primitive kinds');
    }
  }

  <<__Override>>
  public function typeName()[]: string {
    return self::NAMES[$this->kind];
  }

  <<__Override>>
  public function isEqualIdentityTo(ThriftTypeRef $other)[]: bool {
    return $other->kind === $this->kind;
  }
}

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

module thrift.dynamic;

/**
 * An immutable Thrift value with its type, equivalent to C++ `DynamicValue`.
 * A primitive is a `ThriftDynamicPrimitive` and a list a
 * `ThriftDynamicList`. Inside a list, primitives are stored as raw Hack values
 * and other elements as their value objects, so reading a nested value back
 * doesn't copy or rewrap it. Values are checked against their type when
 * built and never change after.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(ThriftDynamicPrimitive::class, ThriftDynamicList::class),
>>
abstract class IThriftDynamicValue {

  internal function __construct(private ThriftTypeRef $type)[] {}

  final public function type()[]: ThriftTypeRef {
    return $this->type;
  }

  final public function asBool()[write_props]: bool {
    return $this->primitive(ThriftTypeRefKind::BOOL, 'a bool') as bool;
  }

  final public function asByte()[write_props]: int {
    return $this->primitive(ThriftTypeRefKind::BYTE, 'a byte') as int;
  }

  final public function asI16()[write_props]: int {
    return $this->primitive(ThriftTypeRefKind::I16, 'an i16') as int;
  }

  final public function asI32()[write_props]: int {
    return $this->primitive(ThriftTypeRefKind::I32, 'an i32') as int;
  }

  final public function asI64()[write_props]: int {
    return $this->primitive(ThriftTypeRefKind::I64, 'an i64') as int;
  }

  final public function asFloat()[write_props]: float {
    return $this->primitive(ThriftTypeRefKind::FLOAT, 'a float') as float;
  }

  final public function asDouble()[write_props]: float {
    return $this->primitive(ThriftTypeRefKind::DOUBLE, 'a double') as float;
  }

  final public function asString()[write_props]: string {
    return $this->primitive(ThriftTypeRefKind::STRING, 'a string') as string;
  }

  final public function asBinary()[write_props]: string {
    return $this->primitive(ThriftTypeRefKind::BINARY, 'a binary') as string;
  }

  final public function asEnum()[write_props]: int {
    return $this->primitive(ThriftTypeRefKind::ENUM, 'an enum') as int;
  }

  final public function asList()[write_props]: ThriftDynamicList {
    if ($this is ThriftDynamicList) {
      return $this;
    }
    throw new ThriftInvalidValueException('Value is not a list');
  }

  private function primitive(
    ThriftTypeRefKind $kind,
    string $name,
  )[write_props]: mixed {
    if ($this is ThriftDynamicPrimitive<_> && $this->type->kind() === $kind) {
      return $this->value();
    }
    throw new ThriftInvalidValueException('Value is not '.$name);
  }

}

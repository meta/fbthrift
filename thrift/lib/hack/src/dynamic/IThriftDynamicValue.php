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
 * A primitive is a `ThriftDynamicPrimitive` of its kind's class
 * (`ThriftDynamicI32`, ...) and a list a `ThriftDynamicList`. Inside a list, primitives are stored as raw Hack values
 * and other elements as their value objects, so reading a nested value back
 * doesn't copy or rewrap it. Values are checked against their type when
 * built and never change after.
 *
 * Each `as*` accessor reads only values of its own kind: `asI32()` throws for
 * an enum or an `i16` although both hold an `int`, as in C++.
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

  public function asBool()[write_props]: bool {
    throw new ThriftInvalidValueException('Value is not a bool');
  }

  public function asByte()[write_props]: int {
    throw new ThriftInvalidValueException('Value is not a byte');
  }

  public function asI16()[write_props]: int {
    throw new ThriftInvalidValueException('Value is not an i16');
  }

  public function asI32()[write_props]: int {
    throw new ThriftInvalidValueException('Value is not an i32');
  }

  public function asI64()[write_props]: int {
    throw new ThriftInvalidValueException('Value is not an i64');
  }

  public function asFloat()[write_props]: float {
    throw new ThriftInvalidValueException('Value is not a float');
  }

  public function asDouble()[write_props]: float {
    throw new ThriftInvalidValueException('Value is not a double');
  }

  public function asString()[write_props]: string {
    throw new ThriftInvalidValueException('Value is not a string');
  }

  public function asBinary()[write_props]: string {
    throw new ThriftInvalidValueException('Value is not a binary');
  }

  public function asEnum()[write_props]: int {
    throw new ThriftInvalidValueException('Value is not an enum');
  }

  public function asList()[write_props]: ThriftDynamicList {
    throw new ThriftInvalidValueException('Value is not a list');
  }

  /**
   * The stored data of `$type`'s default, for a `$type` of this class's
   * kind: raw data for a primitive or enum, a value otherwise.
   */
  abstract internal static function defaultData(
    ThriftTypeRef $type,
  )[write_props]: mixed;

}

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
 * (`ThriftDynamicI32`, ...); containers, structs, unions and `any`s have a
 * class each. Inside a container, primitives are stored as raw Hack values
 * and everything else as its value object, so reading a nested value back
 * doesn't copy or rewrap it. Values are checked against their type when
 * built and never change after.
 *
 * Each `as*` accessor reads only values of its own kind: `asI32()` throws for
 * an enum or an `i16` although both hold an `int`, as in C++.
 *
 * A value of an opaque alias type keeps the alias type and holds its target's
 * data. Wherever a type is taken, including by the per-kind statics, it may
 * be an alias.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(
    ThriftDynamicPrimitive::class,
    ThriftDynamicAny::class,
    IThriftDynamicComposite::class,
  ),
>>
abstract class IThriftDynamicValue {

  internal function __construct(protected ThriftTypeRef $type)[] {}

  final public function type()[]: ThriftTypeRef {
    return $this->type;
  }

  /**
   * Whether `$other` has the same type and an equal value: `-0.0` equals
   * `0.0`, sets and maps ignore order, a value holding NaN equals nothing, and
   * an `any` equals another only with the same type, protocol and payload
   * bytes, not merely an equal held value. Matches C++ `DynamicValue`
   * equality.
   */
  abstract public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool;

  /**
   * A hash of this value, equal for values `isEqualTo` finds equal. Throws for
   * an `any` or a value holding one, so those can't be set elements or map
   * keys yet; C++ doesn't hash them yet either.
   */
  abstract public function hash()[write_props]: int;

  /**
   * This value as a `SerializableRecord`, the form definitions store custom
   * defaults and annotations in: enums as their i32, struct fields by id
   * without unset optional fields, a union as a field set of its active field
   * (none when empty). Sets and maps keep the value's order.
   */
  abstract public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord;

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

  public function asAny()[write_props]: ThriftDynamicAny {
    throw new ThriftInvalidValueException('Value is not an any');
  }

  public function asList()[write_props]: ThriftDynamicList {
    throw new ThriftInvalidValueException('Value is not a list');
  }

  public function asSet()[write_props]: IThriftDynamicSet {
    throw new ThriftInvalidValueException('Value is not a set');
  }

  public function asMap()[write_props]: IThriftDynamicMap {
    throw new ThriftInvalidValueException('Value is not a map');
  }

  public function asStruct()[write_props]: ThriftDynamicStruct {
    throw new ThriftInvalidValueException('Value is not a struct');
  }

  public function asUnion()[write_props]: ThriftDynamicUnion {
    throw new ThriftInvalidValueException('Value is not a union');
  }

  /**
   * A struct or union, for code that reads fields of either.
   */
  public function asStructured()[write_props]: IThriftDynamicStructured {
    throw new ThriftInvalidValueException('Value is not a struct or union');
  }

  /**
   * The same data as a value of `$type`, an opaque alias of this value's type.
   */
  final internal function withType(ThriftTypeRef $type)[write_props]: this {
    $copy = clone $this;
    $copy->type = $type;
    return $copy;
  }

  /**
   * Writes the bytes a generated class of this value's type writes,
   * equivalent to C++ `serializeValue`. Struct fields go in definition order
   * (id order if the protocol asks), without unset optional fields or terse
   * fields at their intrinsic default.
   */
  abstract public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void;

  /**
   * Whether a terse field holding this value is left out: `-0.0` is empty,
   * NaN isn't; a struct is empty only if it has no unqualified fields, its
   * optional fields are unset and its terse fields are empty.
   */
  abstract internal function isEmptyForTerseWrite()[write_props]: bool;

  /**
   * The stored data of `$type`'s default, for a `$type` of this class's
   * kind: raw data for a primitive or enum, a value otherwise.
   */
  abstract internal static function defaultData(
    ThriftTypeRef $type,
  )[write_props]: mixed;

  /**
   * The stored data `$record` holds for a `$type` of this class's kind.
   */
  abstract internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: mixed;

  /**
   * The `SerializableRecord` of stored data of a `$type` of this class's kind.
   */
  abstract internal static function dataToRecord(
    ThriftTypeRef $type,
    mixed $data,
  )[write_props]: facebook\thrift\type_system\SerializableRecord;

  /**
   * Reads stored data of a `$type` of this class's kind: raw data for a
   * primitive or enum, a value otherwise, as C++ `deserialize` returns a
   * datum.
   */
  abstract internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: mixed;

  /**
   * Writes stored data of a `$type` of this class's kind.
   */
  abstract internal static function writeData(
    ThriftTypeRef $type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void;
}

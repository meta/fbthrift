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
 * A bool, integer, enum, float, double, string or binary value, or an opaque
 * alias of one. `T` is its Hack type. Containers store `value()` itself, so
 * each subclass also handles that raw data for its kind.
 */
<<
  __ConsistentConstruct,
  __Sealed(
    ThriftDynamicBool::class,
    ThriftDynamicInteger::class,
    ThriftDynamicFloatingPoint::class,
    ThriftDynamicByteString::class,
  ),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftDynamicPrimitive<+T> extends IThriftDynamicValue {

  /**
   * `$value` is checked by the caller; `ThriftDynamicValue` makes checked
   * ones.
   */
  final internal function __construct(ThriftTypeRef $type, private T $value)[] {
    parent::__construct($type);
  }

  final public function value()[]: T {
    return $this->value;
  }

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    return $other is ThriftDynamicPrimitive<_> &&
      $this->type->isEqualIdentityTo($other->type) &&
      $this->value === $other->value;
  }

  <<__Override>>
  final protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    invariant(
      $other is ThriftDynamicPrimitive<_>,
      'Values of one type have one class',
    );
    return self::compareData($this->value, $other->value);
  }

  <<__Override>>
  final public function hash()[write_props]: int {
    return ThriftDynamicData::hash($this->value);
  }

  <<__Override>>
  final public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    return static::dataToRecord($this->type, $this->value);
  }

  <<__Override>>
  final public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    static::writeData($this->type, $this->value, $protocol);
  }

  <<__Override>>
  final internal function isEmptyForTerseWrite()[write_props]: bool {
    return ThriftDynamicData::isEmptyForTerseWrite($this->value);
  }

  /**
   * `$value`, given for a `$type` of this kind, checked as raw data:
   * integers range-checked, floats rounded to 32 bits.
   */
  abstract internal static function acceptData(
    ThriftTypeRef $type,
    mixed $value,
  )[]: mixed;

  /**
   * Whether set elements or map keys of this kind are their own dict keys.
   * Others are found by hash.
   */
  abstract const bool NATIVE_KEY;

  final protected static function mismatch(
    ThriftTypeRef $type,
  )[]: ThriftInvalidValueException {
    return new ThriftInvalidValueException(
      "Raw data doesn't match type '".$type->typeName()."'",
    );
  }
}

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
 * The rules shared by the value classes for what a container stores: a raw
 * Hack value for a primitive (bool, integer, enum, float, string, binary),
 * the value object for anything else.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal abstract final class ThriftDynamicData {

  /**
   * What a container of `$type` elements stores for `$value`: a raw
   * primitive or a value of `$type` itself, not only a type whose data looks
   * the same. Raw integers are range-checked and floats rounded to 32 bits,
   * as the makers do.
   */
  public static function accept(
    ThriftTypeRef $type,
    mixed $value,
  )[write_props]: mixed {
    if ($value is IThriftDynamicValue) {
      if (!$value->type()->isEqualIdentityTo($type)) {
        throw new ThriftInvalidValueException(
          "Value of type '".
          $value->type()->typeName().
          "' doesn't match type '".
          $type->typeName().
          "'",
        );
      }
      return $value is ThriftDynamicPrimitive<_> ? $value->value() : $value;
    }
    return self::primitive($type, $value);
  }

  /**
   * `$value` checked as raw data of the primitive type `$type`.
   */
  public static function primitive(
    ThriftTypeRef $type,
    mixed $value,
  )[write_props]: mixed {
    switch ($type->kind()) {
      case ThriftTypeRefKind::BOOL:
        if ($value is bool) {
          return $value;
        }
        break;
      case ThriftTypeRefKind::BYTE:
        if ($value is int) {
          return self::inRange($value, 8, 'byte');
        }
        break;
      case ThriftTypeRefKind::I16:
        if ($value is int) {
          return self::inRange($value, 16, 'i16');
        }
        break;
      case ThriftTypeRefKind::I32:
      case ThriftTypeRefKind::ENUM:
        if ($value is int) {
          return self::inRange($value, 32, 'i32');
        }
        break;
      case ThriftTypeRefKind::I64:
        if ($value is int) {
          return $value;
        }
        break;
      case ThriftTypeRefKind::FLOAT:
        if ($value is float) {
          return self::toFloat32($value);
        }
        break;
      case ThriftTypeRefKind::DOUBLE:
        if ($value is float) {
          return $value;
        }
        break;
      case ThriftTypeRefKind::STRING:
      case ThriftTypeRefKind::BINARY:
        if ($value is string) {
          return $value;
        }
        break;
      default:
        throw new ThriftInvalidValueException(
          "A value of type '".$type->typeName()."' can't be given as raw data",
        );
    }
    throw new ThriftInvalidValueException(
      "Raw data doesn't match type '".$type->typeName()."'",
    );
  }

  /**
   * A stored element as a value: objects are values already, raw primitives
   * get wrapped.
   */
  public static function wrap(
    ThriftTypeRef $type,
    mixed $data,
  )[]: IThriftDynamicValue {
    return $data is IThriftDynamicValue
      ? $data
      : new ThriftDynamicPrimitive($type, $data);
  }

  public static function inRange(int $value, int $bits, string $name)[]: int {
    $max = (1 << ($bits - 1)) - 1;
    if ($value > $max || $value < -$max - 1) {
      throw new ThriftInvalidValueException(
        'Value '.$value.' is out of range for '.$name,
      );
    }
    return $value;
  }

  public static function toFloat32(float $value)[]: float {
    $unpacked = PHP\unpack('g', PHP\pack('g', $value));
    invariant(
      $unpacked is KeyedContainer<_, _>,
      'unpack reads back the 4 bytes pack wrote',
    );
    return $unpacked[1] as float;
  }

}

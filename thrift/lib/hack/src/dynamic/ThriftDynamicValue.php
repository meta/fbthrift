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

use namespace FlibSL\{C, Vec}; // @oss-enable

module thrift.dynamic;

/**
 * Makes `IThriftDynamicValue`s. A list takes its elements as values of the element type or, where that type is primitive, as raw Hack data:
 * `makeList($list_of_i32, vec[1, 2])` is the same list as one made from
 * `makeI32` values.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftDynamicValue {

  public static function makeBool(
    bool $value,
  )[write_props]: ThriftDynamicPrimitive<bool> {
    return new ThriftDynamicPrimitive(ThriftTypeSystem::bool(), $value);
  }

  public static function makeByte(
    int $value,
  )[write_props]: ThriftDynamicPrimitive<int> {
    return new ThriftDynamicPrimitive(
      ThriftTypeSystem::byte(),
      ThriftDynamicData::inRange($value, 8, 'byte'),
    );
  }

  public static function makeI16(
    int $value,
  )[write_props]: ThriftDynamicPrimitive<int> {
    return new ThriftDynamicPrimitive(
      ThriftTypeSystem::i16(),
      ThriftDynamicData::inRange($value, 16, 'i16'),
    );
  }

  public static function makeI32(
    int $value,
  )[write_props]: ThriftDynamicPrimitive<int> {
    return new ThriftDynamicPrimitive(
      ThriftTypeSystem::i32(),
      ThriftDynamicData::inRange($value, 32, 'i32'),
    );
  }

  public static function makeI64(
    int $value,
  )[write_props]: ThriftDynamicPrimitive<int> {
    return new ThriftDynamicPrimitive(ThriftTypeSystem::i64(), $value);
  }

  /**
   * Rounded to 32 bits, the width of a Thrift `float`.
   */
  public static function makeFloat(
    float $value,
  )[write_props]: ThriftDynamicPrimitive<float> {
    return new ThriftDynamicPrimitive(
      ThriftTypeSystem::float(),
      ThriftDynamicData::toFloat32($value),
    );
  }

  public static function makeDouble(
    float $value,
  )[write_props]: ThriftDynamicPrimitive<float> {
    return new ThriftDynamicPrimitive(ThriftTypeSystem::double(), $value);
  }

  public static function makeString(
    string $value,
  )[write_props]: ThriftDynamicPrimitive<string> {
    return new ThriftDynamicPrimitive(ThriftTypeSystem::string(), $value);
  }

  public static function makeBinary(
    string $value,
  )[write_props]: ThriftDynamicPrimitive<string> {
    return new ThriftDynamicPrimitive(ThriftTypeSystem::binary(), $value);
  }

  /**
   * Any 32-bit value, including values the enum doesn't define, so a value
   * written with a newer schema survives a round trip.
   */
  public static function makeEnum(
    ThriftEnumTypeRef $type,
    int $value,
  )[]: ThriftDynamicPrimitive<int> {
    return new ThriftDynamicPrimitive(
      $type,
      ThriftDynamicData::inRange($value, 32, 'i32'),
    );
  }

  /**
   * A value's type must be the element type itself, not only a type whose
   * data looks the same: an `i32` value doesn't fit a list of an enum.
   */
  public static function makeList(
    ThriftListTypeRef $type,
    vec<mixed> $elements,
  )[write_props]: ThriftDynamicList {
    $element_type = $type->elementType();
    return new ThriftDynamicList(
      $type,
      Vec\map(
        $elements,
        $element ==> ThriftDynamicData::accept($element_type, $element),
      ),
    );
  }

  /**
   * The zero or empty value of a type, as a field holds it when nothing sets
   * it: 0 for an enum, an empty list. Throws for types not supported yet.
   */
  public static function makeDefault(
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicValue {
    return ThriftDynamicData::wrap($type, self::defaultData($type));
  }

  /**
   * The stored data of `$type`'s default.
   */
  private static function defaultData(ThriftTypeRef $type)[write_props]: mixed {
    $true_type = $type;
    switch ($true_type->kind()) {
      case ThriftTypeRefKind::BOOL:
        return false;
      case ThriftTypeRefKind::BYTE:
      case ThriftTypeRefKind::I16:
      case ThriftTypeRefKind::I32:
      case ThriftTypeRefKind::I64:
      case ThriftTypeRefKind::ENUM:
        return 0;
      case ThriftTypeRefKind::FLOAT:
      case ThriftTypeRefKind::DOUBLE:
        return 0.0;
      case ThriftTypeRefKind::STRING:
      case ThriftTypeRefKind::BINARY:
        return '';
      case ThriftTypeRefKind::LIST:
        return new ThriftDynamicList($true_type as ThriftListTypeRef, vec[]);
      case ThriftTypeRefKind::SET:
      case ThriftTypeRefKind::MAP:
      case ThriftTypeRefKind::STRUCT:
      case ThriftTypeRefKind::UNION:
      case ThriftTypeRefKind::ANY:
      case ThriftTypeRefKind::OPAQUE_ALIAS:
        throw new ThriftInvalidValueException(
          'makeDefault not yet implemented for type '.$type->typeName(),
        );
    }
  }

}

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
    $class = self::primitiveClassOf($type);
    if ($class is null) {
      throw new ThriftInvalidValueException(
        "A value of type '".$type->typeName()."' can't be given as raw data",
      );
    }
    return $class::acceptData($type, $value);
  }

  public static function isEmptyForTerseWrite(mixed $data)[write_props]: bool {
    if ($data is IThriftDynamicValue) {
      return $data->isEmptyForTerseWrite();
    }
    return $data === false ||
      $data === 0 ||
      $data === '' ||
      ($data is float && $data == 0.0);
  }

  /**
   * The value class for each primitive kind, which handles raw data of that
   * kind and the operations that create it.
   */
  const dict<ThriftTypeRefKind, class<ThriftDynamicPrimitive<mixed>>>
    PRIMITIVES = dict[
      ThriftTypeRefKind::BOOL => ThriftDynamicBool::class,
      ThriftTypeRefKind::BYTE => ThriftDynamicByte::class,
      ThriftTypeRefKind::I16 => ThriftDynamicI16::class,
      ThriftTypeRefKind::I32 => ThriftDynamicI32::class,
      ThriftTypeRefKind::I64 => ThriftDynamicI64::class,
      ThriftTypeRefKind::FLOAT => ThriftDynamicFloat::class,
      ThriftTypeRefKind::DOUBLE => ThriftDynamicDouble::class,
      ThriftTypeRefKind::STRING => ThriftDynamicString::class,
      ThriftTypeRefKind::BINARY => ThriftDynamicBinary::class,
      ThriftTypeRefKind::ENUM => ThriftDynamicEnum::class,
    ];

  /**
   * The value class for each other kind, which implements the operations
   * that create values of that kind.
   */
  const dict<ThriftTypeRefKind, class<IThriftDynamicValue>> OTHERS = dict[
    ThriftTypeRefKind::LIST => ThriftDynamicList::class,
    ThriftTypeRefKind::SET => IThriftDynamicSet::class,
    ThriftTypeRefKind::MAP => IThriftDynamicMap::class,
    ThriftTypeRefKind::STRUCT => ThriftDynamicStruct::class,
    ThriftTypeRefKind::UNION => ThriftDynamicUnion::class,
    ThriftTypeRefKind::ANY => ThriftDynamicAny::class,
  ];

  /**
   * The value class of `$type`.
   */
  public static function classOf(
    ThriftTypeRef $type,
  )[write_props]: class<IThriftDynamicValue> {
    $kind = $type->kind();
    return self::PRIMITIVES[$kind] ??
      self::OTHERS[$kind] ??
      self::classOf($type->asOpaqueAlias()->targetType());
  }

  /**
   * The value class of `$type`'s raw data, or null when `$type` isn't a
   * primitive or enum type, or an opaque alias of one.
   */
  public static function primitiveClassOf(
    ThriftTypeRef $type,
  )[write_props]: ?class<ThriftDynamicPrimitive<mixed>> {
    $class = self::PRIMITIVES[$type->kind()] ?? null;
    return $class is null && $type is ThriftOpaqueAliasTypeRef
      ? self::primitiveClassOf($type->targetType())
      : $class;
  }

  public static function expectRecord(
    facebook\thrift\type_system\SerializableRecord $record,
    facebook\thrift\type_system\SerializableRecordEnum $kind,
  )[]: void {
    $actual = $record->getType();
    if ($actual !== $kind) {
      throw new ThriftInvalidValueException(
        'tried to access SerializableRecord with inactive kind, actual kind was: '.
        facebook\thrift\type_system\SerializableRecordEnum::getNames()[$actual],
      );
    }
  }

  /**
   * Equality of stored data: `-0.0` equals `0.0` and NaN equals nothing.
   */
  public static function equals(mixed $a, mixed $b)[write_props]: bool {
    if ($a is IThriftDynamicValue) {
      return $b is IThriftDynamicValue && $a->isEqualTo($b);
    }
    return $a === $b;
  }

  /**
   * A hash of stored data, equal for data `equals` finds equal.
   */
  public static function hash(mixed $data)[write_props]: int {
    if ($data is IThriftDynamicValue) {
      return $data->hash();
    }
    if ($data is string) {
      return PHP\xxhash3($data);
    }
    if ($data is int) {
      return PHP\xxhash3(PHP\pack('q', $data));
    }
    if ($data is float) {
      return PHP\xxhash3(PHP\pack('e', $data == 0.0 ? 0.0 : $data));
    }
    return PHP\xxhash3(PHP\pack('q', ($data as bool) ? 1 : 0));
  }

  /**
   * The first of `$positions` whose value in `$values` equals `$value`, or
   * null.
   */
  public static function positionOf(
    vec<IThriftDynamicValue> $values,
    vec<int> $positions,
    IThriftDynamicValue $value,
  )[write_props]: ?int {
    foreach ($positions as $at) {
      if ($values[$at]->isEqualTo($value)) {
        return $at;
      }
    }
    return null;
  }

  /**
   * Positions in `$values` by hash, as `positionOf` takes them.
   */
  internal static function bucketsOf(
    vec<IThriftDynamicValue> $values,
  )[write_props]: dict<int, vec<int>> {
    $buckets = dict[];
    foreach ($values as $position => $value) {
      $hash = $value->hash();
      $buckets[$hash] ??= vec[];
      $buckets[$hash][] = $position;
    }
    return $buckets;
  }

  /**
   * `$values` without the one at `$at`.
   */
  internal static function withoutPosition<T>(
    vec<T> $values,
    int $at,
  )[]: vec<T> {
    $kept = vec[];
    foreach ($values as $position => $value) {
      if ($position !== $at) {
        $kept[] = $value;
      }
    }
    return $kept;
  }

  /**
   * Combines ints, such as child hashes, into one 64-bit hash.
   */
  public static function hashCombine(vec<int> $values)[]: int {
    return PHP\xxhash3(PHP\pack('q*', ...$values));
  }
}

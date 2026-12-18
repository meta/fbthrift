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
    $class = self::primitiveClass($type);
    return $class::acceptData($type, $value);
  }

  /**
   * A stored element as a value: objects are values already, raw primitives
   * get wrapped. `$data` is what `accept` or `defaultOf` gave for `$type`, so
   * a value object in it already has that type.
   */
  public static function wrap(
    ThriftTypeRef $type,
    mixed $data,
  )[write_props]: IThriftDynamicValue {
    if ($data is IThriftDynamicValue) {
      return $data;
    }
    $class = self::primitiveClass($type);
    return $class::wrap($type, $data);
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
   * Set elements and map keys go in insertion order; C++ sorts them for
   * protocols that ask for a stable order, which values don't do yet.
   */
  public static function expectInsertionOrder(TProtocol $protocol)[]: void {
    if ($protocol->writesKeysInStableOrder()) {
      throw new ThriftInvalidValueException(
        'Writing set elements and map keys in stable order is not supported',
      );
    }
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
  const dict<ThriftTypeRefKind, class<IThriftDynamicValue>> COMPOSITES = dict[
    ThriftTypeRefKind::LIST => ThriftDynamicList::class,
    ThriftTypeRefKind::SET => IThriftDynamicSet::class,
    ThriftTypeRefKind::MAP => IThriftDynamicMap::class,
    ThriftTypeRefKind::STRUCT => ThriftDynamicStruct::class,
    ThriftTypeRefKind::UNION => ThriftDynamicUnion::class,
  ];

  /**
   * The wire type protocols write for each kind, as C++ `ToTTypeFn` gives it.
   */
  const dict<ThriftTypeRefKind, TType> WIRE_TYPES = dict[
    ThriftTypeRefKind::BOOL => TType::BOOL,
    ThriftTypeRefKind::BYTE => TType::BYTE,
    ThriftTypeRefKind::I16 => TType::I16,
    ThriftTypeRefKind::I32 => TType::I32,
    ThriftTypeRefKind::I64 => TType::I64,
    ThriftTypeRefKind::FLOAT => TType::FLOAT,
    ThriftTypeRefKind::DOUBLE => TType::DOUBLE,
    ThriftTypeRefKind::STRING => TType::STRING,
    ThriftTypeRefKind::BINARY => TType::STRING,
    ThriftTypeRefKind::ANY => TType::STRUCT,
    ThriftTypeRefKind::ENUM => TType::I32,
    ThriftTypeRefKind::LIST => TType::LST,
    ThriftTypeRefKind::SET => TType::SET,
    ThriftTypeRefKind::MAP => TType::MAP,
    ThriftTypeRefKind::STRUCT => TType::STRUCT,
    ThriftTypeRefKind::UNION => TType::STRUCT,
  ];

  /**
   * An opaque alias is written as its target.
   */
  public static function wireType(ThriftTypeRef $type)[write_props]: TType {
    while ($type is ThriftOpaqueAliasTypeRef) {
      $type = $type->targetType();
    }
    return self::WIRE_TYPES[$type->kind()];
  }

  /**
   * The value class of `$type`.
   */
  public static function classOf(
    ThriftTypeRef $type,
  )[]: class<IThriftDynamicValue> {
    $kind = $type->kind();
    $class = self::PRIMITIVES[$kind] ?? self::COMPOSITES[$kind] ?? null;
    if ($class is null) {
      throw new ThriftInvalidValueException(
        "Values of type '".$type->typeName()."' aren't supported yet",
      );
    }
    return $class;
  }

  /**
   * The value class of `$type`'s raw data: `$type` is a primitive or enum
   * type.
   */
  public static function primitiveClass(
    ThriftTypeRef $type,
  )[]: class<ThriftDynamicPrimitive<mixed>> {
    $class = self::PRIMITIVES[$type->kind()] ?? null;
    if ($class is null) {
      throw new ThriftInvalidValueException(
        "A value of type '".$type->typeName()."' can't be given as raw data",
      );
    }
    return $class;
  }

  /**
   * The stored data of `$type`'s default.
   */
  public static function defaultOf(ThriftTypeRef $type)[write_props]: mixed {
    $class = self::classOf($type);
    return $class::defaultData($type);
  }

  /**
   * The stored data `$record` holds for `$type`.
   */
  public static function fromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: mixed {
    $class = self::classOf($type);
    return $class::dataFromRecord($type, $record);
  }

  /**
   * The `SerializableRecord` of stored data of `$type`.
   */
  public static function toRecord(
    ThriftTypeRef $type,
    mixed $data,
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $class = self::classOf($type);
    return $class::dataToRecord($type, $data);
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
   * Whether set elements or map keys of `$type` are their own dict keys:
   * integers, enums, strings and binaries. Others are found by hash.
   */
  public static function isNativeKey(ThriftTypeRef $type)[]: bool {
    $class = self::PRIMITIVES[$type->kind()] ?? null;
    return $class is nonnull && $class::NATIVE_KEY;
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
      return self::hashCombine(vec[$data]);
    }
    if ($data is float) {
      return PHP\xxhash3(PHP\pack('e', $data == 0.0 ? 0.0 : $data));
    }
    return self::hashCombine(vec[($data as bool) ? 1 : 0]);
  }

  /**
   * The first of `$positions` whose data in `$data` equals `$value`, or null.
   */
  public static function positionOf(
    vec<mixed> $data,
    vec<int> $positions,
    mixed $value,
  )[write_props]: ?int {
    foreach ($positions as $at) {
      if (self::equals($data[$at], $value)) {
        return $at;
      }
    }
    return null;
  }

  /**
   * Combines ints, such as child hashes, into one 64-bit hash.
   */
  public static function hashCombine(vec<int> $values)[]: int {
    return PHP\xxhash3(PHP\pack('q*', ...$values));
  }

  /**
   * Checks the wire type a protocol gives for a container's elements, keys
   * or values. `$size` is null for protocols that write no sizes, and then
   * nothing is checked.
   */
  public static function expectElementWireType(
    string $context,
    ThriftTypeRef $type,
    ?TType $wire_type,
    ?int $size,
  )[write_props]: void {
    if ($size is nonnull && $size > 0) {
      self::expectWireType($context, self::wireType($type), $wire_type);
    }
  }

  public static function expectWireType(
    string $context,
    TType $expected,
    ?TType $actual,
  )[]: void {
    if ($actual is null || $actual === TType::VOID || $actual === $expected) {
      return;
    }
    throw new ThriftInvalidValueException(
      'type mismatch in '.
      $context.
      ': '.
      self::wireTypeName($expected).
      ' vs '.
      self::wireTypeName($actual),
    );
  }

  /**
   * The name C++ `debugStringForTType` gives a wire type.
   */
  private static function wireTypeName(TType $type)[]: string {
    return $type === TType::LST ? 'LIST' : TType::getNames()[$type];
  }
}

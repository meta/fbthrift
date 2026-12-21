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

use namespace FlibSL\Vec; // @oss-enable

module thrift.dynamic;

/**
 * A map value. Holds each key once and keeps entries in insertion order.
 * Integer, enum, string and binary keys are stored in a native dict; other
 * keys are found by hash and equality, so `-0.0` and `0.0` are the same key
 * and a NaN key is kept but never found, as in C++.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(ThriftDynamicNativeMap::class, ThriftDynamicHashedMap::class),
>>
abstract class IThriftDynamicMap
  extends IThriftDynamicComposite
  implements Countable {
  <<__Override>>
  final public function asMap()[]: IThriftDynamicMap {
    return $this;
  }

  protected ThriftMapTypeRef $mapType;

  internal function __construct(ThriftTypeRef $type)[write_props] {
    parent::__construct($type);
    $this->mapType = ThriftOpaqueAliasTypeRef::resolve($type)->asMap();
  }

  abstract public function count()[]: int;

  /**
   * The value of `$key`, or null when the map doesn't have it.
   */
  abstract public function get(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue;

  final public function contains(IThriftDynamicValue $key)[write_props]: bool {
    return $this->get($key) is nonnull;
  }

  /**
   * The stored key equal to `$key`, or null. It differs from `$key` where
   * equality isn't identity, as `0.0` and `-0.0`.
   */
  abstract public function findKey(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue;

  /**
   * A map with `$key` holding `$value`: in place when the map has the key, at
   * the end otherwise, as C++ `insert`. `$value` is a value of the value type
   * or, for a primitive type, raw Hack data.
   */
  final public function withEntry(
    IThriftDynamicValue $key,
    mixed $value,
  )[write_props]: IThriftDynamicMap {
    return ThriftDynamicMapBuilder::from($this)->set($key, $value)->build();
  }

  /**
   * A map without `$key`, keeping the order of the rest, as C++ `erase`.
   */
  final public function withoutKey(
    IThriftDynamicValue $key,
  )[write_props]: IThriftDynamicMap {
    $found = $this->findKey($key);
    if ($found is null) {
      return $this;
    }
    return ThriftDynamicMapBuilder::from($this)->remove($found)->build();
  }

  /**
   * The stored keys and values, sorted by `compareTo` of their keys.
   */
  abstract internal function sortedData()[write_props]: vec<(mixed, mixed)>;

  /**
   * Entry by entry, a key before its value.
   */
  <<__Override>>
  final protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    $flatten = (vec<(mixed, mixed)> $entries) ==>
      Vec\flat_map($entries, $entry ==> vec[$entry[0], $entry[1]]);
    return self::compareSequences(
      $flatten($this->sortedData()),
      $flatten($other->asMap()->sortedData()),
    );
  }

  /**
   * Entries as key and value pairs, in insertion order.
   */
  abstract public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)>;

  <<__Override>>
  final internal function isEmptyForTerseWrite()[]: bool {
    return $this->count() === 0;
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: IThriftDynamicMap {
    $builder = new ThriftDynamicMapBuilder($type);
    $key_type = $builder->keyType;
    $value_type = $builder->valueType;
    $key_wire_type = null;
    $value_wire_type = null;
    $size = null;
    $protocol->readMapBegin(
      inout $key_wire_type,
      inout $value_wire_type,
      inout $size,
    );
    if ($size is nonnull && $size > 0) {
      self::expectWireType('map key', $key_type->wireType(), $key_wire_type);
      self::expectWireType(
        'map value',
        $value_type->wireType(),
        $value_wire_type,
      );
    }
    $key_class = ThriftDynamicData::classOf($key_type);
    $value_class = ThriftDynamicData::classOf($value_type);
    for (
      $i = 0;
      $size is null ? $protocol->readMapHasNext() : $i < $size;
      $i++
    ) {
      $key = $key_class::readData($key_type, $protocol);
      $builder->setData($key, $value_class::readData($value_type, $protocol));
    }
    $protocol->readMapEnd();
    return $builder->build();
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicMap {
    return (new ThriftDynamicMapBuilder($type))->build();
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: IThriftDynamicMap {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::mapDatum,
    );
    $builder = new ThriftDynamicMapBuilder($type);
    $key_type = $builder->keyType;
    $value_type = $builder->valueType;
    $key_class = ThriftDynamicData::classOf($key_type);
    $value_class = ThriftDynamicData::classOf($value_type);
    foreach ($record->getx_mapDatum() as $entry) {
      $key = $entry->key;
      $value = $entry->value;
      if ($key is null || $value is null) {
        throw new ThriftInvalidValueException(
          'tried to access empty SerializableRecord',
        );
      }
      $builder->setData(
        $key_class::dataFromRecord($key_type, $key),
        $value_class::dataFromRecord($value_type, $value),
      );
    }
    return $builder->build();
  }
}

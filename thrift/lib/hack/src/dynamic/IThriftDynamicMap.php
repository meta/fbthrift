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
 * A map value. Holds each key once and keeps entries in insertion order.
 * Keys given to lookups are values of the key type or, for a
 * primitive key type, raw Hack data. Integer, enum, string
 * and binary keys are stored in a native dict; other keys are found by hash
 * and equality, so `-0.0` and `0.0` are the same key and a NaN key is kept
 * but never found, as in C++.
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

  internal function __construct(private ThriftMapTypeRef $mapType)[] {
    parent::__construct($mapType);
  }

  abstract public function count()[]: int;

  /**
   * The value of `$key`, or null when the map doesn't have it.
   */
  abstract public function get(mixed $key)[write_props]: ?IThriftDynamicValue;

  final public function contains(mixed $key)[write_props]: bool {
    return $this->get($key) is nonnull;
  }

  /**
   * The stored key equal to `$key`, or null. It differs from `$key` where
   * equality isn't identity, as `0.0` and `-0.0`.
   */
  abstract public function findKey(
    mixed $key,
  )[write_props]: ?IThriftDynamicValue;

  /**
   * Entries as key and value pairs, in insertion order.
   */
  abstract public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)>;

  /**
   * The stored key and value data of each entry, in insertion order.
   */
  abstract internal function data()[]: vec<(mixed, mixed)>;

  /**
   * The stored value data of stored key data `$key`, or null when absent.
   */
  abstract internal function dataAt(mixed $key)[write_props]: mixed;

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    if (
      !$other is IThriftDynamicMap ||
      !$this->type()->isEqualIdentityTo($other->type()) ||
      $this->count() !== $other->count()
    ) {
      return false;
    }
    foreach ($this->data() as list($key, $value)) {
      $theirs = $other->dataAt($key);
      if ($theirs is null || !ThriftDynamicData::equals($value, $theirs)) {
        return false;
      }
    }
    return true;
  }

  <<__Override>>
  final public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $key_type = $this->mapType->keyType();
    $value_type = $this->mapType->valueType();
    $key_class = ThriftDynamicData::classOf($key_type);
    $value_class = ThriftDynamicData::classOf($value_type);
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'mapDatum' => Vec\map(
        $this->data(),
        $entry ==>
          facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
            shape(
              'key' => $key_class::dataToRecord($key_type, $entry[0]),
              'value' => $value_class::dataToRecord($value_type, $entry[1]),
            ),
          ),
      ),
    ));
  }

  final protected function mapType()[]: ThriftMapTypeRef {
    return $this->mapType;
  }

  final protected function acceptKey(mixed $key)[write_props]: mixed {
    return ThriftDynamicData::accept($this->mapType->keyType(), $key);
  }

  <<__Override>>
  final protected function computeHash()[write_props]: int {
    // Sorted, so the order entries were added in doesn't change the hash.
    $hashes = Vec\map(
      $this->data(),
      $entry ==> ThriftDynamicData::hashCombine(vec[
        ThriftDynamicData::hash($entry[0]),
        ThriftDynamicData::hash($entry[1]),
      ]),
    );
    return ThriftDynamicData::hashCombine(Vec\sort($hashes));
  }

  <<__Override>>
  final public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    ThriftDynamicData::expectInsertionOrder($protocol);
    $key_type = $this->mapType->keyType();
    $value_type = $this->mapType->valueType();
    $entries = $this->data();
    $key_kind = $key_type->kind();
    if (
      $key_kind === ThriftTypeRefKind::STRING ||
      $key_kind === ThriftTypeRefKind::ENUM
    ) {
      $protocol->writeMapBeginWithAlternativeKeyForm(
        ThriftDynamicData::wireType($key_type),
        ThriftDynamicData::wireType($value_type),
        C\count($entries),
      );
    } else {
      $protocol->writeMapBegin(
        ThriftDynamicData::wireType($key_type),
        ThriftDynamicData::wireType($value_type),
        C\count($entries),
      );
    }
    $key_class = ThriftDynamicData::classOf($key_type);
    $value_class = ThriftDynamicData::classOf($value_type);
    foreach ($entries as list($key, $value)) {
      $key_class::writeData($key_type, $key, $protocol);
      $value_class::writeData($value_type, $value, $protocol);
    }
    $protocol->writeMapEnd();
  }

  <<__Override>>
  final internal function isEmptyForTerseWrite()[]: bool {
    return $this->count() === 0;
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: IThriftDynamicMap {
    $type = $type as ThriftMapTypeRef;
    $key_type = $type->keyType();
    $value_type = $type->valueType();
    $key_wire_type = null;
    $value_wire_type = null;
    $size = null;
    $protocol->readMapBegin(
      inout $key_wire_type,
      inout $value_wire_type,
      inout $size,
    );
    ThriftDynamicData::expectElementWireType(
      'map key',
      $key_type,
      $key_wire_type,
      $size,
    );
    ThriftDynamicData::expectElementWireType(
      'map value',
      $value_type,
      $value_wire_type,
      $size,
    );
    $key_class = ThriftDynamicData::classOf($key_type);
    $value_class = ThriftDynamicData::classOf($value_type);
    $builder = new ThriftDynamicMapBuilder($type);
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
    return (new ThriftDynamicMapBuilder($type as ThriftMapTypeRef))->build();
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: IThriftDynamicMap {
    $type = $type as ThriftMapTypeRef;
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::mapDatum,
    );
    $key_type = $type->keyType();
    $value_type = $type->valueType();
    $builder = new ThriftDynamicMapBuilder($type);
    foreach ($record->getx_mapDatum() as $entry) {
      $key = $entry->key;
      $value = $entry->value;
      if ($key is null || $value is null) {
        throw new ThriftInvalidValueException(
          'tried to access empty SerializableRecord',
        );
      }
      $builder->setData(
        ThriftDynamicData::fromRecord($key_type, $key),
        ThriftDynamicData::fromRecord($value_type, $value),
      );
    }
    return $builder->build();
  }
}

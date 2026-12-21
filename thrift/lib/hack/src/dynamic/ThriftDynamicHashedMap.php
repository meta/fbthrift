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
 * A map with bool, float, double or composite keys: the keys as values and
 * the stored values by position, and the positions of each key hash.
 * `TValue` is the type values are stored as.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(
    ThriftDynamicHashedMapOfPrimitives::class,
    ThriftDynamicHashedMapOfComposites::class,
  ),
>>
internal abstract class ThriftDynamicHashedMap<TValue>
  extends IThriftDynamicMap {

  /**
   * `$keys` and `$values`: keys and stored values by position.
   * `$buckets`: positions by key hash.
   */
  public function __construct(
    ThriftTypeRef $type,
    protected vec<IThriftDynamicValue> $keys,
    protected vec<TValue> $values,
    private dict<int, vec<int>> $buckets,
  )[write_props] {
    parent::__construct($type);
  }

  final internal function storedKeys()[]: vec<IThriftDynamicValue> {
    return $this->keys;
  }

  final internal function storedValues()[]: vec<TValue> {
    return $this->values;
  }

  final internal function storedBuckets()[]: dict<int, vec<int>> {
    return $this->buckets;
  }

  <<__Override>>
  final public function count()[]: int {
    return C\count($this->keys);
  }

  <<__Override>>
  final public function findKey(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($key);
    return $position is null ? null : $this->keys[$position];
  }

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    if (
      !$other is ThriftDynamicHashedMap<_> ||
      !$this->type->isEqualIdentityTo($other->type) ||
      C\count($this->keys) !== C\count($other->keys)
    ) {
      return false;
    }
    foreach ($this->values as $position => $value) {
      $at = $other->positionOf($this->keys[$position]);
      if (
        $at is null || !ThriftDynamicData::equals($value, $other->values[$at])
      ) {
        return false;
      }
    }
    return true;
  }

  <<__Override>>
  final protected function computeHash()[write_props]: int {
    // Sorted, so the order entries were added in doesn't change the hash.
    $hashes = vec[];
    foreach ($this->keys as $position => $key) {
      $hashes[] = ThriftDynamicData::hashCombine(vec[
        $key->hash(),
        ThriftDynamicData::hash($this->values[$position]),
      ]);
    }
    return ThriftDynamicData::hashCombine(Vec\sort($hashes));
  }

  <<__Override>>
  final public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $value_type = $this->mapType->valueType();
    $value_class = ThriftDynamicData::classOf($value_type);
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'mapDatum' => Vec\map_with_key(
        $this->keys,
        (
          $position,
          $key,
        ) ==> facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
          shape(
            'key' => $key->toRecord(),
            'value' =>
              $value_class::dataToRecord($value_type, $this->values[$position]),
          ),
        ),
      ),
    ));
  }

  <<__Override>>
  final internal function sortedData(
  )[write_props]: vec<(IThriftDynamicValue, TValue)> {
    return Vec\map(
      self::sortedPositions($this->keys),
      $position ==> tuple($this->keys[$position], $this->values[$position]),
    );
  }

  <<__Override>>
  final public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $value_type = $this->mapType->valueType();
    $protocol->writeMapBegin(
      $this->mapType->keyType()->wireType(),
      $value_type->wireType(),
      C\count($this->keys),
    );
    $value_class = ThriftDynamicData::classOf($value_type);
    foreach (
      $protocol->writesKeysInStableOrder()
        ? self::sortedPositions($this->keys)
        : Vec\keys($this->keys) as $position
    ) {
      $this->keys[$position]->writeTo($protocol);
      $value_class::writeData($value_type, $this->values[$position], $protocol);
    }
    $protocol->writeMapEnd();
  }

  final protected function positionOf(
    IThriftDynamicValue $key,
  )[write_props]: ?int {
    return ThriftDynamicData::positionOf(
      $this->keys,
      $this->buckets[$key->hash()] ?? vec[],
      $key,
    );
  }
}

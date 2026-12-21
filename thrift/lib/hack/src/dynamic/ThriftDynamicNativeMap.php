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

use namespace FlibSL\{C, Dict, Vec}; // @oss-enable

module thrift.dynamic;

/**
 * A map with integer, enum, string or binary keys: a native dict keyed by
 * the keys themselves. `TValue` is the type values are stored as.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(
    ThriftDynamicNativeMapOfPrimitives::class,
    ThriftDynamicNativeMapOfComposites::class,
  ),
>>
internal abstract class ThriftDynamicNativeMap<TValue>
  extends IThriftDynamicMap {

  /**
   * `$entries`: stored values by key.
   */
  public function __construct(
    ThriftTypeRef $type,
    protected class<ThriftDynamicPrimitive<mixed>> $keyClass,
    protected dict<arraykey, TValue> $entries,
  )[write_props] {
    parent::__construct($type);
  }

  final internal function storedEntries()[]: dict<arraykey, TValue> {
    return $this->entries;
  }

  <<__Override>>
  final public function count()[]: int {
    return C\count($this->entries);
  }

  <<__Override>>
  final public function findKey(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    return C\contains_key(
      $this->entries,
      ThriftDynamicData::accept($this->mapType->keyType(), $key) as arraykey,
    )
      ? $key
      : null;
  }

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    if (
      !$other is ThriftDynamicNativeMap<_> ||
      !$this->type->isEqualIdentityTo($other->type) ||
      C\count($this->entries) !== C\count($other->entries)
    ) {
      return false;
    }
    foreach ($this->entries as $key => $value) {
      $theirs = $other->entries[$key] ?? null;
      if ($theirs is null || !ThriftDynamicData::equals($value, $theirs)) {
        return false;
      }
    }
    return true;
  }

  <<__Override>>
  final protected function computeHash()[write_props]: int {
    // Sorted, so the order entries were added in doesn't change the hash.
    $hashes = vec[];
    foreach ($this->entries as $key => $value) {
      $hashes[] = ThriftDynamicData::hashCombine(vec[
        ThriftDynamicData::hash($key),
        ThriftDynamicData::hash($value),
      ]);
    }
    return ThriftDynamicData::hashCombine(Vec\sort($hashes));
  }

  <<__Override>>
  final public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $key_type = $this->mapType->keyType();
    $value_type = $this->mapType->valueType();
    $key_class = $this->keyClass;
    $value_class = ThriftDynamicData::classOf($value_type);
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'mapDatum' => Vec\map_with_key(
        $this->entries,
        ($key, $value) ==>
          facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
            shape(
              'key' => $key_class::dataToRecord($key_type, $key),
              'value' => $value_class::dataToRecord($value_type, $value),
            ),
          ),
      ),
    ));
  }

  <<__Override>>
  final internal function sortedData()[write_props]: vec<(arraykey, TValue)> {
    return Vec\map(
      Vec\sort(
        Vec\keys($this->entries),
        ($a, $b) ==> self::compareData($a, $b),
      ),
      $key ==> tuple($key, $this->entries[$key]),
    );
  }

  <<__Override>>
  final public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $key_type = $this->mapType->keyType();
    $value_type = $this->mapType->valueType();
    $key_kind = ThriftOpaqueAliasTypeRef::resolve($key_type)->kind();
    if (
      $key_kind === ThriftTypeRefKind::STRING ||
      $key_kind === ThriftTypeRefKind::ENUM
    ) {
      $protocol->writeMapBeginWithAlternativeKeyForm(
        $key_type->wireType(),
        $value_type->wireType(),
        C\count($this->entries),
      );
    } else {
      $protocol->writeMapBegin(
        $key_type->wireType(),
        $value_type->wireType(),
        C\count($this->entries),
      );
    }
    $key_class = $this->keyClass;
    $value_class = ThriftDynamicData::classOf($value_type);
    foreach (
      $protocol->writesKeysInStableOrder()
        ? Dict\from_entries($this->sortedData())
        : $this->entries as $key => $value
    ) {
      $key_class::writeData($key_type, $key, $protocol);
      $value_class::writeData($value_type, $value, $protocol);
    }
    $protocol->writeMapEnd();
  }

}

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
 * A map with bool, float, double or composite keys: key and value data by
 * position, and the positions of each key hash.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicHashedMap extends IThriftDynamicMap {

  /**
   * `$keys` and `$values`: stored data by position. `$buckets`: positions
   * by key hash.
   */
  public function __construct(
    ThriftMapTypeRef $map_type,
    private vec<mixed> $keys,
    private vec<mixed> $values,
    private dict<int, vec<int>> $buckets,
  )[] {
    parent::__construct($map_type);
  }

  <<__Override>>
  public function count()[]: int {
    return C\count($this->keys);
  }

  <<__Override>>
  public function get(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($this->acceptKey($key));
    return $position is null
      ? null
      : ThriftDynamicData::wrap(
          $this->mapType()->valueType(),
          $this->values[$position],
        );
  }

  <<__Override>>
  public function findKey(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($this->acceptKey($key));
    return $position is null
      ? null
      : ThriftDynamicData::wrap(
          $this->mapType()->keyType(),
          $this->keys[$position],
        );
  }

  <<__Override>>
  internal function data()[]: vec<(mixed, mixed)> {
    return Vec\zip($this->keys, $this->values);
  }

  <<__Override>>
  internal function dataAt(dynamic $key)[write_props]: mixed {
    $position = $this->positionOf($key);
    return $position is null ? null : $this->values[$position];
  }

  <<__Override>>
  public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)> {
    $key_type = $this->mapType()->keyType();
    $value_type = $this->mapType()->valueType();
    $entries = vec[];
    foreach ($this->keys as $position => $key) {
      $entries[] = tuple(
        ThriftDynamicData::wrap($key_type, $key),
        ThriftDynamicData::wrap($value_type, $this->values[$position]),
      );
    }
    return $entries;
  }

  private function positionOf(mixed $key)[write_props]: ?int {
    return ThriftDynamicData::positionOf(
      $this->keys,
      $this->buckets[ThriftDynamicData::hash($key)] ?? vec[],
      $key,
    );
  }
}

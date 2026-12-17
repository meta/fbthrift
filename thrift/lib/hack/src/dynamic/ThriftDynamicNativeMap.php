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

use namespace FlibSL\C; // @oss-enable

module thrift.dynamic;

/**
 * A map with integer, enum, string or binary keys: a native dict keyed by
 * the keys themselves.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicNativeMap extends IThriftDynamicMap {

  /**
   * `$entries`: stored value data by key.
   */
  public function __construct(
    ThriftMapTypeRef $map_type,
    private dict<arraykey, mixed> $entries,
  )[] {
    parent::__construct($map_type);
  }

  <<__Override>>
  public function count()[]: int {
    return C\count($this->entries);
  }

  <<__Override>>
  public function get(mixed $key)[write_props]: ?IThriftDynamicValue {
    $key = $this->acceptKey($key) as arraykey;
    return C\contains_key($this->entries, $key)
      ? ThriftDynamicData::wrap(
          $this->mapType()->valueType(),
          $this->entries[$key],
        )
      : null;
  }

  <<__Override>>
  public function findKey(mixed $key)[write_props]: ?IThriftDynamicValue {
    $key = $this->acceptKey($key);
    return C\contains_key($this->entries, $key as arraykey)
      ? ThriftDynamicData::wrap($this->mapType()->keyType(), $key)
      : null;
  }

  <<__Override>>
  internal function data()[]: vec<(mixed, mixed)> {
    $data = vec[];
    foreach ($this->entries as $key => $value) {
      $data[] = tuple($key, $value);
    }
    return $data;
  }

  <<__Override>>
  internal function dataAt(mixed $key)[write_props]: mixed {
    return $this->entries[$key as arraykey] ?? null;
  }

  <<__Override>>
  public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)> {
    $key_type = $this->mapType()->keyType();
    $value_type = $this->mapType()->valueType();
    $entries = vec[];
    foreach ($this->entries as $key => $value) {
      $entries[] = tuple(
        ThriftDynamicData::wrap($key_type, $key),
        ThriftDynamicData::wrap($value_type, $value),
      );
    }
    return $entries;
  }

}

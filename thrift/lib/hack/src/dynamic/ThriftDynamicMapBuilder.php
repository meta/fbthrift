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
 * Builds a map one entry at a time without copying it, for building a map
 * of many entries; `build()` gives the immutable map. A repeated key
 * replaces the earlier value in place.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicMapBuilder {

  private bool $native;
  private dict<arraykey, mixed> $entries = dict[];
  private vec<mixed> $keys = vec[];
  private vec<mixed> $values = vec[];
  private dict<int, vec<int>> $buckets = dict[];

  public function __construct(private ThriftMapTypeRef $type)[write_props] {
    $this->native = ThriftDynamicData::isNativeKey($type->keyType());
  }

  /**
   * `$key` and `$value`: values of the key and value types or, for a
   * primitive type, raw Hack data.
   */
  public function set(mixed $key, mixed $value)[write_props]: this {
    return $this->setData(
      ThriftDynamicData::accept($this->type->keyType(), $key),
      ThriftDynamicData::accept($this->type->valueType(), $value),
    );
  }

  /**
   * `$key` and `$value`: stored data, as `ThriftDynamicData::accept` gives
   * it.
   */
  internal function setData(mixed $key, mixed $value)[write_props]: this {
    if ($this->native) {
      $this->entries[$key as arraykey] = $value;
      return $this;
    }
    $hash = ThriftDynamicData::hash($key);
    $at = ThriftDynamicData::positionOf(
      $this->keys,
      $this->buckets[$hash] ?? vec[],
      $key,
    );
    if ($at is nonnull) {
      $this->values[$at] = $value;
      return $this;
    }
    $this->buckets[$hash] ??= vec[];
    $this->buckets[$hash][] = C\count($this->keys);
    $this->keys[] = $key;
    $this->values[] = $value;
    return $this;
  }

  public function build()[]: IThriftDynamicMap {
    return $this->native
      ? new ThriftDynamicNativeMap($this->type, $this->entries)
      : new ThriftDynamicHashedMap(
          $this->type,
          $this->keys,
          $this->values,
          $this->buckets,
        );
  }
}

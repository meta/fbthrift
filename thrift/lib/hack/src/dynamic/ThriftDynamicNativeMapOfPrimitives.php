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
 * A native map with bool, integer, enum, float, string or binary values: the
 * values as raw data, and their value class.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicNativeMapOfPrimitives
  extends ThriftDynamicNativeMap<mixed> {

  public function __construct(
    ThriftMapTypeRef $map_type,
    class<ThriftDynamicPrimitive<mixed>> $key_class,
    private class<ThriftDynamicPrimitive<mixed>> $valueClass,
    dict<arraykey, mixed> $entries,
  )[] {
    parent::__construct($map_type, $key_class, $entries);
  }

  <<__Override>>
  public function get(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    $key = ThriftDynamicData::accept($this->mapType()->keyType(), $key)
      as arraykey;
    if (!C\contains_key($this->entries, $key)) {
      return null;
    }
    $class = $this->valueClass;
    return new $class($this->mapType()->valueType(), $this->entries[$key]);
  }

  <<__Override>>
  public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)> {
    $key_type = $this->mapType()->keyType();
    $value_type = $this->mapType()->valueType();
    $key_class = $this->keyClass;
    $value_class = $this->valueClass;
    $entries = vec[];
    foreach ($this->entries as $key => $value) {
      $entries[] = tuple(
        new $key_class($key_type, $key),
        new $value_class($value_type, $value),
      );
    }
    return $entries;
  }
}

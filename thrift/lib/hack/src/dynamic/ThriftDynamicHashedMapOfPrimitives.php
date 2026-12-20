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
 * A hashed map with bool, integer, enum, float, string or binary values: the
 * values as raw data, and their value class.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicHashedMapOfPrimitives
  extends ThriftDynamicHashedMap<mixed> {

  public function __construct(
    ThriftMapTypeRef $map_type,
    private class<ThriftDynamicPrimitive<mixed>> $valueClass,
    vec<IThriftDynamicValue> $keys,
    vec<mixed> $values,
    dict<int, vec<int>> $buckets,
  )[] {
    parent::__construct($map_type, $keys, $values, $buckets);
  }

  <<__Override>>
  public function get(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($key);
    if ($position is null) {
      return null;
    }
    $class = $this->valueClass;
    return new $class($this->mapType()->valueType(), $this->values[$position]);
  }

  <<__Override>>
  public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)> {
    $value_type = $this->mapType()->valueType();
    $value_class = $this->valueClass;
    $entries = vec[];
    foreach ($this->keys as $position => $key) {
      $entries[] =
        tuple($key, new $value_class($value_type, $this->values[$position]));
    }
    return $entries;
  }
}

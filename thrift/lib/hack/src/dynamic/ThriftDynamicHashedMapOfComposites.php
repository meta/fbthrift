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
 * A hashed map with list, set, map, struct or union values: the values as
 * values.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicHashedMapOfComposites
  extends ThriftDynamicHashedMap<IThriftDynamicValue> {

  <<__Override>>
  public function get(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($key);
    return $position is null ? null : $this->values[$position];
  }

  <<__Override>>
  public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)> {
    return Vec\zip($this->keys, $this->values);
  }
}

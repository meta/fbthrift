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
 * A native map with list, set, map, struct or union values: the values as
 * values.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicNativeMapOfComposites
  extends ThriftDynamicNativeMap<IThriftDynamicValue> {

  <<__Override>>
  public function get(
    IThriftDynamicValue $key,
  )[write_props]: ?IThriftDynamicValue {
    return $this->entries[
      ThriftDynamicData::accept($this->mapType()->keyType(), $key) as arraykey
    ] ??
      null;
  }

  <<__Override>>
  public function entries(
  )[write_props]: vec<(IThriftDynamicValue, IThriftDynamicValue)> {
    $key_type = $this->mapType()->keyType();
    $key_class = $this->keyClass;
    $entries = vec[];
    foreach ($this->entries as $key => $value) {
      $entries[] = tuple(new $key_class($key_type, $key), $value);
    }
    return $entries;
  }
}

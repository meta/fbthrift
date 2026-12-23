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

module thrift.path;

// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathMapKey extends ThriftPathKeyedComponent {
  const string PREFIX = '{';
  const string SUFFIX = '}';

  public function key()[]: IThriftDynamicValue {
    return $this->selector;
  }

  <<__Override>>
  internal function select(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue {
    $type = $value->type();
    if (!$type is ThriftMapTypeRef) {
      throw ThriftPathBuilder::mismatch('map key', 'non-map', $type);
    }
    $this->checkSelector($type->keyType());
    return $value->asMap()->findKey($this->selector);
  }

  <<__Override>>
  internal function replaceIn(
    IThriftDynamicValue $value,
    IThriftDynamicValue $child,
  )[write_props]: IThriftDynamicValue {
    $map = $value->asMap();
    if (!$child->isEqualTo($this->selector) && $map->contains($child)) {
      throw new ThriftInvalidPathAccessException(
        'replacement map key is already in the map',
      );
    }
    return ThriftDynamicValue::makeMap(
      $value->type() as ThriftMapTypeRef,
      Vec\map(
        $map->entries(),
        $entry ==> $entry[0]->isEqualTo($this->selector)
          ? tuple($child, $entry[1])
          : $entry,
      ),
    );
  }
}

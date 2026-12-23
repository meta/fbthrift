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

module thrift.path;

/**
 * The value of a map entry, selected by its key.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathMapValue extends ThriftPathKeyedComponent {
  const string PREFIX = '[';
  const string SUFFIX = ']';

  public function key()[]: IThriftDynamicValue {
    return $this->selector;
  }

  <<__Override>>
  internal function select(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue {
    $type = $value->type();
    if (!$type is ThriftMapTypeRef) {
      throw ThriftPathBuilder::mismatch('map value', 'non-map', $type);
    }
    $this->checkSelector($type->keyType());
    return $value->asMap()->get($this->selector);
  }

  <<__Override>>
  internal function replaceIn(
    IThriftDynamicValue $value,
    IThriftDynamicValue $child,
  )[write_props]: IThriftDynamicValue {
    return $value->asMap()->withEntry($this->selector, $child);
  }

  <<__Override>>
  internal function replaceAddsAbsent()[]: bool {
    return true;
  }
}

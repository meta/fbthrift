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
final class ThriftPathSetElement extends ThriftPathKeyedComponent {
  const string PREFIX = '{';
  const string SUFFIX = '}';

  public function value()[]: IThriftDynamicValue {
    return $this->selector;
  }

  <<__Override>>
  internal function select(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue {
    $type = $value->type();
    if (!$type is ThriftSetTypeRef) {
      throw ThriftPathBuilder::mismatch('set element', 'non-set', $type);
    }
    $this->checkSelector($type->elementType());
    return $value->asSet()->find($this->selector);
  }

  <<__Override>>
  internal function replaceIn(
    IThriftDynamicValue $value,
    IThriftDynamicValue $child,
  )[write_props]: IThriftDynamicValue {
    $set = $value->asSet();
    if (!$child->isEqualTo($this->selector) && $set->contains($child)) {
      throw new ThriftInvalidPathAccessException(
        'replacement set element is already in the set',
      );
    }
    return ThriftDynamicValue::makeSet(
      $value->type() as ThriftSetTypeRef,
      Vec\map(
        $set->elements(),
        $element ==> $element->isEqualTo($this->selector) ? $child : $element,
      ),
    );
  }
}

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

// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathListElement extends ThriftPathComponent {
  internal function __construct(private int $index)[] {
  }

  public function index()[]: int {
    return $this->index;
  }

  <<__Override>>
  internal function format(
    TMemoryBuffer $buffer,
    TSimpleJSONProtocol $json,
  )[write_props]: void {
    $buffer->write('['.$this->index.']');
  }

  <<__Override>>
  internal function select(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue {
    $type = $value->type();
    if (!$type is ThriftListTypeRef) {
      throw ThriftPathBuilder::mismatch('list element', 'non-list', $type);
    }
    return $value->asList()->get($this->index);
  }

  <<__Override>>
  internal function replaceIn(
    IThriftDynamicValue $value,
    IThriftDynamicValue $child,
  )[write_props]: IThriftDynamicValue {
    return $value->asList()->withElement($this->index, $child);
  }
}

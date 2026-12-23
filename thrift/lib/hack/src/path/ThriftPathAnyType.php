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
 * The value inside an `any`, as `type`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathAnyType extends ThriftPathComponent {
  internal function __construct(private ThriftTypeRef $type)[] {
  }

  public function type()[]: ThriftTypeRef {
    return $this->type;
  }

  <<__Override>>
  internal function format(
    TMemoryBuffer $buffer,
    TSimpleJSONProtocol $json,
  )[write_props]: void {
    $buffer->write('['.$this->type->typeName().']');
  }

  <<__Override>>
  internal function select(
    IThriftDynamicValue $_value,
  )[]: ?IThriftDynamicValue {
    throw new ThriftInvalidPathAccessException(
      'AnyType traversal is not supported',
    );
  }

  <<__Override>>
  internal function replaceIn(
    IThriftDynamicValue $_value,
    IThriftDynamicValue $_child,
  )[]: IThriftDynamicValue {
    throw new ThriftInvalidPathAccessException(
      'AnyType traversal is not supported',
    );
  }
}

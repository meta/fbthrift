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
 * One place where two values differ: its path and the value on each side.
 * A side is null where its value has nothing at the path: an unset optional
 * field, or a missing list element, set element or map entry.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftValueDifference {

  internal function __construct(
    private ThriftPath $path,
    private ?IThriftDynamicValue $left,
    private ?IThriftDynamicValue $right,
  )[] {}

  public function path()[]: ThriftPath {
    return $this->path;
  }

  public function left()[]: ?IThriftDynamicValue {
    return $this->left;
  }

  public function right()[]: ?IThriftDynamicValue {
    return $this->right;
  }

  /**
   * `<path>: <left> != <right>`, values in SimpleJSON and a missing side as
   * `(absent)`, e.g. `MyStruct.users["alice"].scores[1]: 20 != 21`.
   */
  public function toString()[write_props]: string {
    return $this->path->toString().
      ': '.
      self::show($this->left).
      ' != '.
      self::show($this->right);
  }

  private static function show(
    ?IThriftDynamicValue $value,
  )[write_props]: string {
    if ($value is null) {
      return '(absent)';
    }
    $buffer = new TMemoryBuffer();
    $value->writeTo(TSimpleJSONProtocol::cppCompatible($buffer));
    return $buffer->getBuffer();
  }
}

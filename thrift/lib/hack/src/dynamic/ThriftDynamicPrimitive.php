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
 * A bool, integer, enum, float, double, string or binary value. `T` is its Hack type. Containers store `value()` itself.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicPrimitive<T> extends IThriftDynamicValue {

  /**
   * `$value` is checked by the caller; `ThriftDynamicValue` makes checked
   * ones.
   */
  internal function __construct(ThriftTypeRef $type, private T $value)[] {
    parent::__construct($type);
  }

  public function value()[]: T {
    return $this->value;
  }

}

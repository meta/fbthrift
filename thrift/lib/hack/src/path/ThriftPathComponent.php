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
 * One step of a path, equivalent to C++ `Path::Component`. Inspect with `is`.
 */
<<
  __Sealed(
    ThriftPathFieldAccess::class,
    ThriftPathListElement::class,
    ThriftPathKeyedComponent::class,
    ThriftPathAnyType::class,
  ),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftPathComponent {
  /**
   * Appends this step's part of the path string to `$buffer`, keys as
   * SimpleJSON through `$json`, which writes to `$buffer`.
   */
  abstract internal function format(
    TMemoryBuffer $buffer,
    TSimpleJSONProtocol $json,
  )[write_props]: void;

  /**
   * What this step selects in `$value`: null when there is nothing there,
   * and throws `ThriftInvalidPathAccessException` when the step doesn't fit
   * the value.
   */
  abstract internal function select(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue;

  /**
   * `$value` with what this step selects replaced by `$child`.
   */
  abstract internal function replaceIn(
    IThriftDynamicValue $value,
    IThriftDynamicValue $child,
  )[write_props]: IThriftDynamicValue;

  /**
   * Whether `replace` adds what this step selects when it's absent and the
   * step is the last.
   */
  internal function replaceAddsAbsent()[]: bool {
    return false;
  }
}

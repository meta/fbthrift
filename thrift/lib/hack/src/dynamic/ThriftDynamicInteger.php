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
 * A `byte`, `i16`, `i32`, `i64` or enum value.
 */
<<
  __Sealed(
    ThriftDynamicByte::class,
    ThriftDynamicI16::class,
    ThriftDynamicI32::class,
    ThriftDynamicI64::class,
    ThriftDynamicEnum::class,
  ),
  Oncalls('thrift'),
// @oss-disable: >>
abstract class ThriftDynamicInteger extends ThriftDynamicPrimitive<int> {
  const bool NATIVE_KEY = true;

  <<__Override>>
  final internal static function defaultData(ThriftTypeRef $_type)[]: int {
    return 0;
  }

  /**
   * `$value` checked against `$bits`, as the Thrift type `$name`.
   */
  final protected static function inRange(
    int $value,
    int $bits,
    string $name,
  )[]: int {
    if ($bits === 64) {
      return $value;
    }
    $max = (1 << ($bits - 1)) - 1;
    if ($value > $max || $value < -$max - 1) {
      throw new ThriftInvalidValueException(
        'Value '.$value.' is out of range for '.$name,
      );
    }
    return $value;
  }
}

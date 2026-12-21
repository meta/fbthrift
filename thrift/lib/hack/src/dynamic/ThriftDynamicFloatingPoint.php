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

use namespace FlibSL\Math; // @oss-enable

module thrift.dynamic;

/**
 * A `float` or `double` value. Records can't hold NaN or `-0.0`, as C++
 * `SerializableRecord` can't; values can.
 */
<<
  __Sealed(ThriftDynamicFloat::class, ThriftDynamicDouble::class),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftDynamicFloatingPoint
  extends ThriftDynamicPrimitive<float> {
  const bool NATIVE_KEY = false;

  <<__Override>>
  final internal static function defaultData(ThriftTypeRef $_type)[]: float {
    return 0.0;
  }

  final protected static function recordFloat(float $value)[]: float {
    if (Math\is_nan($value)) {
      throw new ThriftInvalidValueException('NaN is not a valid Thrift datum');
    }
    if ($value === 0.0 && ThriftFloatText::bits($value) < 0) {
      throw new ThriftInvalidValueException('-0.0 is not a valid Thrift datum');
    }
    return $value;
  }
}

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
 * A step selected by a value: a set element, a map key, or a map value by
 * its key. It prints as the value's SimpleJSON between `PREFIX` and
 * `SUFFIX`.
 */
<<
  __Sealed(
    ThriftPathSetElement::class,
    ThriftPathMapKey::class,
    ThriftPathMapValue::class,
  ),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftPathKeyedComponent extends ThriftPathComponent {
  abstract const string PREFIX;
  abstract const string SUFFIX;

  internal function __construct(protected IThriftDynamicValue $selector)[] {}

  <<__Override>>
  final internal function format(
    TMemoryBuffer $buffer,
    TSimpleJSONProtocol $json,
  )[write_props]: void {
    $buffer->write(static::PREFIX);
    $this->selector->writeTo($json);
    $buffer->write(static::SUFFIX);
  }

  /**
   * Throws unless the key is a value of `$expected`, the container's key or
   * element type.
   */
  final protected function checkSelector(ThriftTypeRef $expected)[]: void {
    $type = $this->selector->type();
    if (!$type->isEqualIdentityTo($expected)) {
      throw new ThriftInvalidPathAccessException(
        "selector type '".
        ThriftPathBuilder::displayName($type).
        "' does not match container type '".
        ThriftPathBuilder::displayName($expected).
        "'",
      );
    }
  }
}

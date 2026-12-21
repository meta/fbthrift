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

use namespace FlibSL\Str; // @oss-enable

module thrift.dynamic;

/**
 * Values to and from bytes in one protocol, as `TCompactSerializer` and its
 * siblings do for generated classes, with the type given at runtime instead
 * of by a class. Equivalent to C++ `ValueSerializer`, `toBasicJson`, `toJson5`
 * and `fromJson5`. Methods taking a protocol are `[zoned_shallow]`, since
 * Hack's compact and binary protocols are; the JSON5 ones are
 * `[write_props]`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final abstract class ThriftDynamicSerializer {

  public static function serialize(
    IThriftDynamicValue $value,
    ThriftDynamicProtocol $protocol,
  )[zoned_shallow]: string {
    $buffer = new TMemoryBuffer();
    $value->writeTo(self::protocol($protocol, $buffer));
    return $buffer->getBuffer();
  }

  /**
   * Reads one value of `$type` from the start of `$bytes`. Bytes after it are
   * ignored, as generated deserializers ignore them; `fromJson5` rejects
   * them.
   */
  public static function deserialize(
    ThriftTypeRef $type,
    string $bytes,
    ThriftDynamicProtocol $protocol,
  )[zoned_shallow]: IThriftDynamicValue {
    return self::deserializePrefix($type, $bytes, $protocol)[0];
  }

  /**
   * `deserialize`, with the offset where reading stopped, for reading values
   * one after another from one string. For JSON5 it is after the whitespace
   * and comments that follow the value.
   */
  public static function deserializePrefix(
    ThriftTypeRef $type,
    string $bytes,
    ThriftDynamicProtocol $protocol,
  )[zoned_shallow]: (IThriftDynamicValue, int) {
    $buffer = new TMemoryBuffer($bytes);
    $reader = self::protocol($protocol, $buffer);
    $value = ThriftDynamicValue::readFrom($type, $reader);
    return tuple(
      $value,
      $reader is TJson5Protocol
        ? $reader->bytesRead()
        : Str\length($bytes) - $buffer->available(),
    );
  }

  /**
   * Standard JSON that any parser reads, indented by two spaces, with NaN and
   * infinities as quoted strings.
   */
  public static function toBasicJson(
    IThriftDynamicValue $value,
  )[write_props]: string {
    return self::json5Text($value, TJson5Mode::BASIC_JSON);
  }

  /**
   * JSON5, indented by two spaces: unquoted names where they are
   * identifiers, trailing commas, bare NaN and infinities.
   */
  public static function toJson5(
    IThriftDynamicValue $value,
  )[write_props]: string {
    return self::json5Text($value, TJson5Mode::JSON5);
  }

  /**
   * Reads JSON or JSON5 holding exactly one value of `$type`.
   */
  public static function fromJson5(
    ThriftTypeRef $type,
    string $json,
  )[write_props]: IThriftDynamicValue {
    $protocol = new TJson5Protocol(new TMemoryBuffer($json));
    $value = ThriftDynamicValue::readFrom($type, $protocol);
    $protocol->expectEndOfInput();
    return $value;
  }

  private static function json5Text(
    IThriftDynamicValue $value,
    TJson5Mode $mode,
  )[write_props]: string {
    $buffer = new TMemoryBuffer();
    $value->writeTo(new TJson5Protocol($buffer, $mode, 2));
    return $buffer->getBuffer();
  }

  private static function protocol(
    ThriftDynamicProtocol $protocol,
    TMemoryBuffer $buffer,
  )[read_globals, write_props]: TProtocol {
    switch ($protocol) {
      case ThriftDynamicProtocol::COMPACT:
        return new TCompactProtocol($buffer);
      case ThriftDynamicProtocol::BINARY:
        return new TBinaryProtocol($buffer);
      case ThriftDynamicProtocol::JSON5:
        return new TJson5Protocol($buffer);
      case ThriftDynamicProtocol::SIMPLE_JSON:
        return TSimpleJSONProtocol::cppCompatible($buffer);
    }
  }
}

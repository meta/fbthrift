<?hh
// (c) Meta Platforms, Inc. and affiliates. Confidential and proprietary.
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

use namespace FlibSL\{C, Regex, Str}; // @oss-enable

// @oss-disable: <<Oncalls('thrift')>>
enum TJson5Container: int {
  STRUCTURED = 0; // a struct, union or exception
  LIST = 1;
  SET = 2;
  MAP_OBJECT = 3; // a map as an object: `{"a": 1}`
  MAP_KEY_VALUE_ARRAY = 4; // a map as `[{"key": ..., "value": ...}]`
}

/**
 * Thrift values as the JSON or JSON5 text of the Thrift JSON5 protocol:
 * - fields by IDL name, in field id order
 * - enums as `"NAME (value)"`
 * - binary as `{"utf-8": ...}` or `{"base64url": ...}`
 * - maps with string and enum keys as objects, and other maps as
 *   `[{"key": ..., "value": ...}]`
 * - set elements and map keys in `ThriftStableOrder`
 */
// @oss-disable: <<Oncalls('thrift')>>
final class TJson5Protocol extends TProtocol {
  const ctx CReadWriteDefault = [write_props];

  private TJson5Writer $writer;
  // The open containers, in the order they were opened. The last one decides
  // next value is written:
  // - `kind`: the container's type, and for a map, its JSON form.
  // - `expectingMapKey`: in a map, whether the next value is a key, and unused
  //   in other containers. For `{"a": 1}`, it is true before `"a"` and false
  //   before `1`.
  private vec<shape(
    'kind' => TJson5Container,
    'expectingMapKey' => bool,
  )> $containerStack = vec[];

  public function __construct(
    private TMemoryBuffer $buffer,
    TJson5Mode $mode = TJson5Mode::BASIC_JSON,
    int $indent_width = 0,
  )[] {
    $json5 = $mode === TJson5Mode::JSON5;
    $this->writer = new TJson5Writer(
      json5=$json5,
      allowNanInf=$json5,
      indentWidth=$indent_width,
    );
    parent::__construct($buffer);
  }

  // --- Writing ---------------------------------------------------------------

  <<__Override>>
  public function writesFieldsInIdOrder()[]: bool {
    return true;
  }

  <<__Override>>
  public function writesKeysInStableOrder()[]: bool {
    return true;
  }

  <<__Override>>
  public function writeMessageBegin(
    string $_name,
    TMessageType $_type,
    int $_seqid,
  )[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function writeMessageEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function writeStructBegin(string $_name)[write_props]: int {
    return $this->open(TJson5Container::STRUCTURED);
  }

  <<__Override>>
  public function writeStructEnd()[write_props]: int {
    return $this->close();
  }

  <<__Override>>
  public function writeFieldBegin(
    string $field_name,
    TType $_field_type,
    int $_field_id,
  )[write_props]: int {
    $this->writer->writeObjectName($field_name);
    return 0;
  }

  <<__Override>>
  public function writeFieldEnd()[]: int {
    return 0;
  }

  <<__Override>>
  public function writeFieldStop()[]: int {
    return 0;
  }

  <<__Override>>
  public function writeMapBegin(
    TType $_key_type,
    TType $_val_type,
    int $_size,
  )[write_props]: int {
    return $this->open(TJson5Container::MAP_KEY_VALUE_ARRAY);
  }

  <<__Override>>
  public function writeMapBeginWithAlternativeKeyForm(
    TType $_key_type,
    TType $_val_type,
    int $_size,
  )[write_props]: int {
    return $this->open(TJson5Container::MAP_OBJECT);
  }

  <<__Override>>
  public function writeMapEnd()[write_props]: int {
    return $this->close();
  }

  <<__Override>>
  public function writeListBegin(
    TType $_elem_type,
    int $_size,
  )[write_props]: int {
    return $this->open(TJson5Container::LIST);
  }

  <<__Override>>
  public function writeListEnd()[write_props]: int {
    return $this->close();
  }

  <<__Override>>
  public function writeSetBegin(
    TType $_elem_type,
    int $_size,
  )[write_props]: int {
    return $this->open(TJson5Container::SET);
  }

  <<__Override>>
  public function writeSetEnd()[write_props]: int {
    return $this->close();
  }

  <<__Override>>
  public function writeBool(bool $value)[write_props]: int {
    $this->beginValue();
    $this->writer->writeBool($value);
    $this->endValue();
    return 0;
  }

  <<__Override>>
  public function writeByte(int $value)[write_props]: int {
    return $this->writeI64($value);
  }

  <<__Override>>
  public function writeI16(int $value)[write_props]: int {
    return $this->writeI64($value);
  }

  <<__Override>>
  public function writeI32(int $value)[write_props]: int {
    return $this->writeI64($value);
  }

  <<__Override>>
  public function writeI64(int $value)[write_props]: int {
    $this->beginValue();
    $this->writer->writeInt($value);
    $this->endValue();
    return 0;
  }

  <<__Override>>
  public function writeDouble(float $value)[write_props]: int {
    $this->beginValue();
    $this->writer->writeDouble($value);
    $this->endValue();
    return 0;
  }

  <<__Override>>
  public function writeFloat(float $value)[write_props]: int {
    $this->beginValue();
    $this->writer->writeFloat($value);
    $this->endValue();
    return 0;
  }

  <<__Override>>
  public function writeString(string $value)[write_props]: int {
    $this->beginValue();
    if ($this->isObjectKeyNext()) {
      $this->writer->writeObjectName($value);
    } else {
      $this->writer->writeString($value);
    }
    $this->endValue();
    return 0;
  }

  <<__Override>>
  public function writeBinary(string $value)[write_props]: int {
    $this->beginValue();
    $this->writer->writeObjectBegin();
    if (self::isPrintableUtf8($value)) {
      $this->writer->writeObjectName('utf-8');
      $this->writer->writeString($value);
    } else {
      $this->writer->writeObjectName('base64url');
      $this->writer->writeString(self::encodeBase64Url($value));
    }
    $this->writer->writeObjectEnd();
    $this->endValue();
    return 0;
  }

  <<__Override>>
  public function writeEnum(string $enum_class, int $value)[write_props]: int {
    $name = idx(self::idlNames($enum_class), $value);
    return $this->writeString(
      $name is null
        ? Str\format('(%d)', $value)
        : Str\format('%s (%d)', $name, $value),
    );
  }

  // In a map written as a key-value array, `{1: "a"}` is written as
  // `{"key":1,"value":"a"}`: before the key this writes `{"key":`, before the
  // value `"value":`, and `endValue()` closes the entry after the value.
  private function beginValue()[write_props]: void {
    if ($this->lastContainer() === TJson5Container::MAP_KEY_VALUE_ARRAY) {
      if (C\lastx($this->containerStack)['expectingMapKey']) {
        $this->writer->writeObjectBegin();
        $this->writer->writeObjectName('key');
      } else {
        $this->writer->writeObjectName('value');
      }
    }
  }

  private function endValue()[write_props]: void {
    if (C\is_empty($this->containerStack)) {
      $this->buffer->write($this->writer->takeOutput());
    } else if ($this->endsMapEntry()) {
      $this->writer->writeObjectEnd();
    }
  }

  // Switches the map between expecting a key and a value. True after the value
  // of a key-value array entry, whose `}` comes next.
  private function endsMapEntry()[write_props]: bool {
    $container = C\lastx($this->containerStack);
    $ends_entry = !$container['expectingMapKey'];
    $last = C\count($this->containerStack) - 1;
    $this->containerStack[$last]['expectingMapKey'] = $ends_entry;
    return $ends_entry &&
      $container['kind'] === TJson5Container::MAP_KEY_VALUE_ARRAY;
  }

  private function open(TJson5Container $container)[write_props]: int {
    $this->beginValue();
    if (self::usesJsonArray($container)) {
      $this->writer->writeListBegin();
    } else {
      $this->writer->writeObjectBegin();
    }
    $this->push($container);
    return 0;
  }

  private function close()[write_props]: int {
    if (self::usesJsonArray($this->pop())) {
      $this->writer->writeListEnd();
    } else {
      $this->writer->writeObjectEnd();
    }
    $this->endValue();
    return 0;
  }

  private static function encodeBase64Url(string $value)[]: string {
    // `Base64::encode()` can't be used since it is not open source.
    // @lint-ignore PHP_BUILTIN_HACK_STD_LIB_REPLACEMENT
    $base64 = PHP\base64_encode($value);
    return Str\trim_right(
      Str\replace_every($base64, dict['+' => '-', '/' => '_']),
      '=',
    );
  }

  // Whether binary is written as readable `{"utf-8": ...}` text rather than
  // base64url. `"\u{E9}\t\n"` is; `"\0"`, `"\x7F"`, `"\u{85}"` (C1) and
  // `"\xFF"` (invalid UTF-8) are not.
  private static function isPrintableUtf8(string $value)[]: bool {
    $error = null;
    PHP\json_encode_pure($value, inout $error); // fails on invalid UTF-8
    return $error is null &&
      !Regex\matches($value, re"/(?![\\x08\\t\\n\\f\\r])\\p{Cc}/u");
  }

  // --- Reading ---------------------------------------------------------------

  <<__Override>>
  public function readMessageBegin(
    inout string $_name,
    inout int $_type,
    inout int $_seqid,
  )[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readMessageEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readStructBegin(inout ?string $_name)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readStructEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readFieldBegin(
    inout ?string $_name,
    inout ?TType $_field_type,
    inout ?int $_field_id,
  )[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readFieldEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readMapBegin(
    inout ?TType $_key_type,
    inout ?TType $_val_type,
    inout ?int $_size,
  )[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readMapEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readListBegin(
    inout ?TType $_elem_type,
    inout ?int $_size,
  )[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readListEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readSetBegin(
    inout ?TType $_elem_type,
    inout ?int $_size,
  )[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readSetEnd()[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readBool(inout bool $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readByte(inout int $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readI16(inout int $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readI32(inout int $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readI64(inout int $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readDouble(inout float $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readFloat(inout float $_value)[]: int {
    throw self::notSupported();
  }

  <<__Override>>
  public function readString(inout string $_value)[]: int {
    throw self::notSupported();
  }

  // Throws unless the value read so far is the whole input.
  public function expectEndOfInput()[]: void {
    throw self::notSupported();
  }

  // --- Shared by writing and reading -----------------------------------------

  private function push(TJson5Container $kind)[write_props]: void {
    $this->containerStack[] = shape('kind' => $kind, 'expectingMapKey' => true);
  }

  private function pop()[write_props]: TJson5Container {
    $stack = $this->containerStack;
    $kind = C\pop_backx(inout $stack)['kind'];
    $this->containerStack = $stack;
    return $kind;
  }

  // The kind of the last open container; null at the top level.
  private function lastContainer()[]: ?TJson5Container {
    return C\last($this->containerStack)['kind'] ?? null;
  }

  private function isObjectKeyNext()[]: bool {
    return $this->lastContainer() === TJson5Container::MAP_OBJECT &&
      C\lastx($this->containerStack)['expectingMapKey'];
  }

  private static function usesJsonArray(TJson5Container $container)[]: bool {
    return $container === TJson5Container::LIST ||
      $container === TJson5Container::SET ||
      $container === TJson5Container::MAP_KEY_VALUE_ARRAY;
  }

  // The text uses IDL names, as the other languages do: for
  // `@hack.Name{name = "Rouge"} RED = 1`, `dict[1 => 'RED']`, since
  // `@hack.Name` changes only the Hack name.
  <<__Memoize>>
  private static function idlNames(string $enum_class)[]: dict<int, string> {
    $metadata = Classnames::assert(
      $enum_class.'_TEnumStaticMetadata',
      nameof IThriftEnumStaticMetadata,
    );
    return HH\classname_to_class($metadata) |> $$::getEnumMetadata()->elements;
  }

  private static function notSupported()[]: TProtocolException {
    return new TProtocolException(
      'TJson5Protocol does not support this',
      TProtocolException::NOT_IMPLEMENTED,
    );
  }
}

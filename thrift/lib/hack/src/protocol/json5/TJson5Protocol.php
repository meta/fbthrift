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

use namespace FlibSL\{C, Math, Regex, Str}; // @oss-enable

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
 *
 * Reads the JSON or JSON5 text that protocol accepts.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class TJson5Protocol extends TProtocol {
  const ctx CReadWriteDefault = [write_props];

  const bool USES_FIELD_NAMES = true;

  private TJson5Writer $writer;
  // The innermost open container, which decides how the next value is written
  // or read: its type, and for a map, its JSON form; null at the top level.
  private ?TJson5Container $container = null;
  // In a map, whether the next value is a key, and unused in other containers.
  // For `{"a": 1}`, it is true before `"a"` and false before `1`.
  private bool $expectingMapKey = true;
  // `$container` and `$expectingMapKey` of the containers around it, outermost
  // first.
  private vec<(TJson5Container, bool)> $outerContainers = vec[];
  private ?TJson5Reader $reader = null;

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
    return $this->writeEnumWithNames(self::idlNames($enum_class), $value);
  }

  /**
   * `writeEnum` for writers that hold an enum's names instead of its generated
   * class, such as dynamic values; `$names` maps each value to its IDL name.
   */
  public function writeEnumWithNames(
    dict<int, string> $names,
    int $value,
  )[write_props]: int {
    $name = idx($names, $value);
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
    if ($this->container === TJson5Container::MAP_KEY_VALUE_ARRAY) {
      if ($this->expectingMapKey) {
        $this->writer->writeObjectBegin();
        $this->writer->writeObjectName('key');
      } else {
        $this->writer->writeObjectName('value');
      }
    }
  }

  private function endValue()[write_props]: void {
    if ($this->container is null) {
      $this->buffer->write($this->writer->takeOutput());
    } else if ($this->endsMapEntry()) {
      $this->writer->writeObjectEnd();
    }
  }

  // Switches the map between expecting a key and a value. True after the value
  // of a key-value array entry, whose `}` comes next.
  private function endsMapEntry()[write_props]: bool {
    $ends_entry = !$this->expectingMapKey;
    $this->expectingMapKey = $ends_entry;
    return
      $ends_entry && $this->container === TJson5Container::MAP_KEY_VALUE_ARRAY;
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
  public function readStructBegin(inout ?string $_name)[write_props]: int {
    $this->beginReadingContainer();
    return $this->openForReading(TJson5Container::STRUCTURED);
  }

  <<__Override>>
  public function readStructEnd()[write_props]: int {
    return $this->closeForReading();
  }

  // A member that is null counts as absent.
  <<__Override>>
  public function readFieldBegin(
    inout ?string $name,
    inout ?TType $field_type,
    inout ?int $field_id,
  )[write_props]: int {
    $reader = $this->reader();
    while ($reader->peek() !== TJson5Token::OBJECT_END) {
      list($name, $field_id) = self::parseIdentifier($reader->readObjectName());
      if ($field_id is nonnull) {
        self::checkRange($field_id, Math\INT16_MIN, Math\INT16_MAX);
      }
      if ($reader->peek() !== TJson5Token::NULL) {
        // `$field_type` is normally used by `skip()`, but JSON5's `skip()` does
        // not need it, so it is just `VOID`.
        $field_type = TType::VOID;
        return 0;
      }
      $reader->readNull();
    }
    $field_type = TType::STOP;
    return 0;
  }

  <<__Override>>
  public function readFieldEnd()[]: int {
    return 0;
  }

  // Either form: an object, or a list of key-value objects.
  <<__Override>>
  public function readMapBegin(
    inout ?TType $_key_type,
    inout ?TType $_val_type,
    inout ?int $size,
  )[write_props]: int {
    $size = null;
    $this->beginReadingContainer();
    return $this->openForReading(
      $this->reader()->peek() === TJson5Token::OBJECT_BEGIN
        ? TJson5Container::MAP_OBJECT
        : TJson5Container::MAP_KEY_VALUE_ARRAY,
    );
  }

  <<__Override>>
  public function readMapHasNext()[write_props]: bool {
    return $this->hasNextElement();
  }

  <<__Override>>
  public function readMapEnd()[write_props]: int {
    return $this->closeForReading();
  }

  <<__Override>>
  public function readListBegin(
    inout ?TType $_elem_type,
    inout ?int $size,
  )[write_props]: int {
    $size = null;
    $this->beginReadingContainer();
    return $this->openForReading(TJson5Container::LIST);
  }

  <<__Override>>
  public function readListHasNext()[write_props]: bool {
    return $this->hasNextElement();
  }

  <<__Override>>
  public function readListEnd()[write_props]: int {
    return $this->closeForReading();
  }

  <<__Override>>
  public function readSetBegin(
    inout ?TType $_elem_type,
    inout ?int $size,
  )[write_props]: int {
    $size = null;
    $this->beginReadingContainer();
    return $this->openForReading(TJson5Container::SET);
  }

  <<__Override>>
  public function readSetHasNext()[write_props]: bool {
    return $this->hasNextElement();
  }

  <<__Override>>
  public function readSetEnd()[write_props]: int {
    return $this->closeForReading();
  }

  <<__Override>>
  public function readBool(inout bool $value)[write_props]: int {
    $value = $this->readScalar(TJson5Reader::parseBool<>);
    return 0;
  }

  <<__Override>>
  public function readByte(inout int $value)[write_props]: int {
    $value = $this->readInteger();
    self::checkRange($value, -0x80, 0x7F);
    return 0;
  }

  <<__Override>>
  public function readI16(inout int $value)[write_props]: int {
    $value = $this->readInteger();
    self::checkRange($value, Math\INT16_MIN, Math\INT16_MAX);
    return 0;
  }

  <<__Override>>
  public function readI32(inout int $value)[write_props]: int {
    $value = $this->readInteger();
    self::checkRange($value, Math\INT32_MIN, Math\INT32_MAX);
    return 0;
  }

  <<__Override>>
  public function readI64(inout int $value)[write_props]: int {
    $value = $this->readInteger();
    return 0;
  }

  <<__Override>>
  public function readDouble(inout float $value)[write_props]: int {
    $this->beginReadingValue();
    $reader = $this->reader();
    $value = $this->isObjectKeyNext()
      ? TJson5Reader::parseDouble(new TJson5Value($reader->readObjectName()))
      : $reader->readDouble();
    $this->endReadingValue();
    return 0;
  }

  <<__Override>>
  public function readFloat(inout float $value)[write_props]: int {
    $value = $this->readScalar(TJson5Reader::parseFloat<>);
    return 0;
  }

  <<__Override>>
  public function readString(inout string $value)[write_props]: int {
    $this->beginReadingValue();
    $value = $this->readText();
    $this->endReadingValue();
    return 0;
  }

  // An object naming its encoding, or a bare base64 or base64url string, which
  // is base64url if it holds `-` or `_`.
  <<__Override>>
  public function readBinary(inout string $value)[write_props]: int {
    $this->beginReadingValue();
    $reader = $this->reader();
    if (
      !$this->isObjectKeyNext() && $reader->peek() === TJson5Token::OBJECT_BEGIN
    ) {
      $reader->readObjectBegin();
      $encoding = $reader->readObjectName();
      $encoded = $reader->readString();
      $reader->readObjectEnd();
      $value = self::toBinary($encoding, $encoded);
    } else {
      $encoded = $this->readText();
      $value = self::toBinary(
        Regex\matches($encoded, re"/[-_]/") ? 'base64url' : 'base64',
        $encoded,
      );
    }
    $this->endReadingValue();
    return 0;
  }

  <<__Override>>
  public function readEnum(
    string $enum_class,
    inout int $value,
  )[write_props]: int {
    return $this->readEnumWithNames(self::idlNames($enum_class), inout $value);
  }

  // Unlike other scalars, a bare enum must be its value: `{"n": NaN}` is
  // rejected even for an enum with an element named `NaN`, while `{"n": 1}`
  // and `{"n": "NaN"}` are accepted.
  /**
   * `readEnum` for readers that hold an enum's names instead of its generated
   * class, such as dynamic values; `$names` maps each value to its IDL name.
   */
  public function readEnumWithNames(
    dict<int, string> $names,
    inout int $value,
  )[write_props]: int {
    $this->beginReadingValue();
    $reader = $this->reader();
    if ($this->isObjectKeyNext() || $reader->peek() === TJson5Token::STRING) {
      $value = self::parseEnum($this->readText(), $names);
    } else {
      $value = TJson5Reader::parseInt($reader->readValue());
      self::checkRange($value, Math\INT32_MIN, Math\INT32_MAX);
    }
    $this->endReadingValue();
    return 0;
  }

  // Skips one value by its structure, whatever `$type` is.
  <<__Override>>
  public function skip(TType $type)[write_props]: int {
    $reader = $this->reader();
    switch ($reader->peek()) {
      case TJson5Token::OBJECT_BEGIN:
        $reader->readObjectBegin();
        while ($reader->peek() !== TJson5Token::OBJECT_END) {
          $reader->readObjectName();
          $this->skip($type);
        }
        $reader->readObjectEnd();
        break;
      case TJson5Token::LIST_BEGIN:
        $reader->readListBegin();
        while ($reader->peek() !== TJson5Token::LIST_END) {
          $this->skip($type);
        }
        $reader->readListEnd();
        break;
      case TJson5Token::STRING:
        $reader->readString();
        break;
      case TJson5Token::NUMBER:
      case TJson5Token::NULL:
        $reader->readValue();
        break;
      case TJson5Token::LIST_END:
      case TJson5Token::OBJECT_END:
      case TJson5Token::END:
        self::throwError('expected value');
    }
    return 0;
  }

  /**
   * Bytes of input read so far. The reader takes the whole buffer when it
   * starts, so the buffer's position doesn't tell.
   */
  public function bytesRead()[]: int {
    return $this->reader?->position() ?? 0;
  }

  // Throws unless the value read so far is the whole input.
  public function expectEndOfInput()[write_props]: void {
    if (!$this->reader()->isAtEnd()) {
      self::throwError('unexpected content after the value');
    }
  }

  // Created on the first read: a protocol used for writing has no input.
  private function reader()[write_props]: TJson5Reader {
    $reader = $this->reader;
    if ($reader is null) {
      $reader =
        new TJson5Reader($this->buffer->readAll($this->buffer->available()));
      $this->reader = $reader;
    }
    return $reader;
  }

  // Starts reading a value: in a map written as a key-value array, reads
  // `{"key":` before a key and `"value":` before a value.
  private function beginReadingValue()[write_props]: void {
    if ($this->container !== TJson5Container::MAP_KEY_VALUE_ARRAY) {
      return;
    }
    $reader = $this->reader();
    $expecting_key = $this->expectingMapKey;
    if ($expecting_key) {
      $reader->readObjectBegin();
    }
    if ($reader->readObjectName() !== ($expecting_key ? 'key' : 'value')) {
      self::throwError('expected key and value in map array form');
    }
  }

  // A member name is a string, so a struct or container key must use the array
  // form: in `{"k": [1], 2}` for a `map<list<i32>, i32>`, `"k"` can't be the
  // key, and `[1]` must not be read as one.
  private function beginReadingContainer()[write_props]: void {
    if ($this->isObjectKeyNext()) {
      self::throwError('struct or container map keys must use the array form');
    }
    $this->beginReadingValue();
  }

  // Reads a number or bool, which may be written bare, quoted, or as a
  // map key's member name: `42`, `"42"` and the `"42"` in `{"42": ...}` all
  // give the text `42`.
  private function readScalar<T>(
    (function(TJson5Value)[write_props]: T) $parse,
  )[write_props]: T {
    $this->beginReadingValue();
    $reader = $this->reader();
    $value = $this->isObjectKeyNext()
      ? new TJson5Value($reader->readObjectName())
      : $reader->readScalar();
    $result = $parse($value);
    $this->endReadingValue();
    return $result;
  }

  // A string, or a map key written as a member name.
  private function readText()[write_props]: string {
    return $this->isObjectKeyNext()
      ? $this->reader()->readObjectName()
      : $this->reader()->readString();
  }

  private function readInteger()[write_props]: int {
    $this->beginReadingValue();
    $reader = $this->reader();
    $value = $this->isObjectKeyNext()
      ? TJson5Reader::parseInt(new TJson5Value($reader->readObjectName()))
      : $reader->readInteger();
    $this->endReadingValue();
    return $value;
  }

  // After the value of a key-value array entry, reads the `}` that closes it.
  private function endReadingValue()[write_props]: void {
    if ($this->container is nonnull && $this->endsMapEntry()) {
      $this->reader()->readObjectEnd();
    }
  }

  private function openForReading(TJson5Container $kind)[write_props]: int {
    if (self::usesJsonArray($kind)) {
      $this->reader()->readListBegin();
    } else {
      $this->reader()->readObjectBegin();
    }
    $this->push($kind);
    return 0;
  }

  private function hasNextElement()[write_props]: bool {
    $next = $this->reader()->peek();
    return $next !== TJson5Token::LIST_END && $next !== TJson5Token::OBJECT_END;
  }

  private function closeForReading()[write_props]: int {
    if (self::usesJsonArray($this->pop())) {
      $this->reader()->readListEnd();
    } else {
      $this->reader()->readObjectEnd();
    }
    $this->endReadingValue();
    return 0;
  }

  /**
   * `"NAME (value)"`, `"NAME"`, `"(value)"` or `"value"`, with the IDL name:
   * - a value without a name is accepted
   * - a name without a value must exist
   * - a name with a value is accepted only if they match, or neither is in the
   *   IDL
   */
  private static function parseEnum(
    string $s,
    dict<int, string> $names,
  )[]: int {
    list($name, $value) = self::parseIdentifier($s);
    $named_value = C\find_key($names, $idl_name ==> $idl_name === $name);
    if ($value is null) {
      if ($named_value is null) {
        self::throwError("enum name '".$s."' does not exist");
      }
      return $named_value;
    }
    self::checkRange($value, Math\INT32_MIN, Math\INT32_MAX);
    if ($name is null) {
      return $value;
    }
    $idl_name = idx($names, $value);
    if (
      ($idl_name is nonnull && $idl_name !== $name) ||
      ($named_value is nonnull && $named_value !== $value)
    ) {
      self::throwError(
        Str\format("enum '%s (%d)' does not match the IDL", $name, $value),
      );
    }
    return $value;
  }

  // `{"utf-8": ...}`, `{"base64": ...}` or `{"base64url": ...}`.
  private static function toBinary(
    string $encoding,
    string $encoded,
  )[]: string {
    if ($encoding === 'utf-8') {
      return $encoded;
    }
    if ($encoding !== 'base64' && $encoding !== 'base64url') {
      self::throwError('unsupported binary encoding: '.$encoding);
    }
    // The alphabet is checked before `-_` are turned into `+/`, so
    // `{"base64": "_w"}` is rejected.
    $other_alphabet = $encoding === 'base64' ? re"/[-_]/" : re"/[+\/]/";
    $data = Str\replace_every($encoded, dict['-' => '+', '_' => '/']);
    if (
      Regex\matches($encoded, $other_alphabet) || !self::isValidBase64($data)
    ) {
      self::throwError('invalid '.$encoding.' binary value');
    }
    // `Base64::decode()` can't be used since it is not open source.
    // @lint-ignore PHP_BUILTIN_HACK_STD_LIB_REPLACEMENT
    return PHP\base64_decode($data, true) as string;
  }

  /**
   * Base64 is groups of 4 characters, then 2 or 3 more, padded to 4 with `=`
   * or not: `"QUJD"`, `"QQ=="` and `"QQ"` are valid; `"Q"`, `"QQ="` and
   * `"QQ==QQ"` are not. Nonzero bits after the last whole byte are ignored.
   *
   * `base64_decode($data, true)` is not enough: it decodes `"Q"`, `"QQ="`,
   * `"QUJD===="` and `"QQ Q"`, which the spec rejects. Nor is one regex over
   * the groups: it exhausts PCRE's JIT stack on a 192 KiB binary.
   */
  <<__TestsBypassVisibility>>
  private static function isValidBase64(string $data)[]: bool {
    $unpadded = Str\trim_right($data, '=');
    $length = Str\length($unpadded);
    $padding = Str\length($data) - $length;
    return !Regex\matches($unpadded, re"/[^A-Za-z0-9+\/]/") &&
      $length % 4 !== 1 &&
      ($padding === 0 || ($padding <= 2 && ($length + $padding) % 4 === 0));
  }

  // `"ONE"` gives `('ONE', null)`, `"ONE (1)"` gives `('ONE', 1)`, and `"(1)"`
  // and `"1"` give `(null, 1)`. Thrift names cannot hold `$`, though JSON5
  // identifiers can.
  private static function parseIdentifier(string $s)[]: (?string, ?int) {
    // Most are a name alone, which this tells far faster than the regex.
    if (
      $s !== '' &&
      PHP\strspn($s, self::NAME_CHARS) === Str\length($s) &&
      !PHP\ctype_digit($s[0])
    ) {
      return tuple($s, null);
    }
    // HSL gives a group that took no part in the match as `''`.
    $match = Regex\first_match(
      $s,
      re"/^(?:
        (?<name> [A-Za-z_][A-Za-z0-9_]* )                  # ONE
      | (?<name_before_value> [A-Za-z_][A-Za-z0-9_]* )?
        [\ \t\n\r]* \( (?<value> .* ) \)                   # ONE (1) or (1)
      | (?<bare_value> .+ )                                # 1
      )\z/sx",
    );
    if ($match is null) {
      self::throwError('empty identifier');
    }
    if ($match['name'] !== '') {
      return tuple($match['name'], null);
    }
    $value = TJson5Reader::parseInt(new TJson5Value(
      $match['bare_value'] === '' ? $match['value'] : $match['bare_value'],
    ));
    $name = $match['name_before_value'];
    return tuple($name === '' ? null : $name, $value);
  }

  const string NAME_CHARS =
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_';

  private static function checkRange(int $value, int $min, int $max)[]: void {
    if ($value > $max || $value < $min) {
      self::throwError('integer out of range: '.$value);
    }
  }

  private static function throwError(string $message)[]: noreturn {
    throw new TProtocolException(
      'TJson5Protocol: '.$message,
      TProtocolException::INVALID_DATA,
    );
  }

  // --- Shared by writing and reading -----------------------------------------

  private function push(TJson5Container $kind)[write_props]: void {
    $container = $this->container;
    if ($container is nonnull) {
      $this->outerContainers[] = tuple($container, $this->expectingMapKey);
    }
    $this->container = $kind;
    $this->expectingMapKey = true;
  }

  private function pop()[write_props]: TJson5Container {
    $kind = $this->container as nonnull;
    $outer = $this->outerContainers;
    if (C\is_empty($outer)) {
      $this->container = null;
    } else {
      list($this->container, $this->expectingMapKey) =
        C\pop_backx(inout $outer);
      $this->outerContainers = $outer;
    }
    return $kind;
  }

  private function isObjectKeyNext()[]: bool {
    return $this->container === TJson5Container::MAP_OBJECT &&
      $this->expectingMapKey;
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

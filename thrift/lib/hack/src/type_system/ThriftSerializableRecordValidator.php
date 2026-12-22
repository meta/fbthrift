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

use namespace FlibSL\{C, Dict, Math, Str, Vec}; // @oss-enable

module thrift.type_system;

/**
 * Checks `SerializableRecord`s, the untyped values that custom defaults,
 * annotations and conformance requests carry. Equivalent to the checks C++
 * `SerializableRecord::fromThrift` makes.
 */
// @oss-disable: <<Oncalls('thrift')>>
final abstract class ThriftSerializableRecordValidator {

  /**
   * Throws `ThriftInvalidRecordException` for a record no Thrift value can
   * hold: one that is empty or holds NaN, `-0.0` (rejected, not read as
   * `0.0`), text C++ `ensureUTF8OrThrow` rejects, or a repeated set element
   * or map key. A `float32Datum` is checked as the 32-bit float C++ holds,
   * and a map entry's key and value are both checked before the key is
   * looked up, as C++ checks them. Records arrive as plain Thrift structs, so
   * nothing else checks them. Checks the record alone, not against a type; a
   * value read from the record checks the type.
   */
  public static function validate(
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: void {
    switch ($record->getType()) {
      case facebook\thrift\type_system\SerializableRecordEnum::float32Datum:
        self::floatKey(
          ThriftFloatText::toBinary32($record->getx_float32Datum()),
        );
        return;
      case facebook\thrift\type_system\SerializableRecordEnum::float64Datum:
        self::floatKey($record->getx_float64Datum());
        return;
      case facebook\thrift\type_system\SerializableRecordEnum::textDatum:
        self::textKey($record->getx_textDatum());
        return;
      case facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum:
        foreach ($record->getx_fieldSetDatum() as $value) {
          self::validate($value);
        }
        return;
      case facebook\thrift\type_system\SerializableRecordEnum::listDatum:
        foreach ($record->getx_listDatum() as $element) {
          self::validate($element);
        }
        return;
      // Only set elements and map keys need keys, to find repeats.
      case facebook\thrift\type_system\SerializableRecordEnum::setDatum:
        self::setKeys($record->getx_setDatum());
        return;
      case facebook\thrift\type_system\SerializableRecordEnum::mapDatum:
        self::mapKeys(
          $record->getx_mapDatum(),
          $value ==> {
            self::validate($value);
            return '';
          },
        );
        return;
      case facebook\thrift\type_system\SerializableRecordEnum::_EMPTY_:
        throw
          new ThriftInvalidRecordException('SerializedRecord cannot be empty');
      case facebook\thrift\type_system\SerializableRecordEnum::boolDatum:
      case facebook\thrift\type_system\SerializableRecordEnum::int8Datum:
      case facebook\thrift\type_system\SerializableRecordEnum::int16Datum:
      case facebook\thrift\type_system\SerializableRecordEnum::int32Datum:
      case facebook\thrift\type_system\SerializableRecordEnum::int64Datum:
      case facebook\thrift\type_system\SerializableRecordEnum::byteArrayDatum:
        return;
    }
  }

  /**
   * The keys of a set's elements. Throws on a repeat.
   */
  private static function setKeys(
    vec<facebook\thrift\type_system\SerializableRecord> $elements,
  )[]: keyset<string> {
    $keys = keyset[];
    foreach ($elements as $element) {
      $key = self::recordKey($element);
      if (C\contains_key($keys, $key)) {
        throw new ThriftInvalidRecordException('Duplicate element in setDatum');
      }
      $keys[] = $key;
    }
    return $keys;
  }

  /**
   * `$value_key` of each value by its key's key. Checks an entry's key and
   * value before looking the key up, as C++ does; throws on a repeated key.
   */
  private static function mapKeys(
    vec<facebook\thrift\type_system\SerializableRecordMapEntry> $entries,
    (function(
      facebook\thrift\type_system\SerializableRecord,
    )[]: string) $value_key,
  )[]: dict<string, string> {
    $by_key = dict[];
    foreach ($entries as $entry) {
      $key = self::recordKey(
        $entry->key ??
          facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
      );
      $value = $value_key(
        $entry->value ??
          facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
      );
      if (C\contains_key($by_key, $key)) {
        throw new ThriftInvalidRecordException('Duplicate element in mapDatum');
      }
      $by_key[$key] = $value;
    }
    return $by_key;
  }

  /**
   * A string equal for two records exactly when they hold the same datum:
   * same kind and value, sets and maps in any order at every depth.
   * Throws as `validate` does. Built only for set elements and map keys.
   */
  private static function recordKey(
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: string {
    $kind = $record->getType();
    $key = (string)$kind.':';
    switch ($kind) {
      case facebook\thrift\type_system\SerializableRecordEnum::boolDatum:
        return $key.($record->getx_boolDatum() ? '1' : '0');
      case facebook\thrift\type_system\SerializableRecordEnum::int8Datum:
        return $key.$record->getx_int8Datum();
      case facebook\thrift\type_system\SerializableRecordEnum::int16Datum:
        return $key.$record->getx_int16Datum();
      case facebook\thrift\type_system\SerializableRecordEnum::int32Datum:
        return $key.$record->getx_int32Datum();
      case facebook\thrift\type_system\SerializableRecordEnum::int64Datum:
        return $key.$record->getx_int64Datum();
      case facebook\thrift\type_system\SerializableRecordEnum::float32Datum:
        return $key.
          self::floatKey(
            ThriftFloatText::toBinary32($record->getx_float32Datum()),
          );
      case facebook\thrift\type_system\SerializableRecordEnum::float64Datum:
        return $key.self::floatKey($record->getx_float64Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::textDatum:
        return $key.self::textKey($record->getx_textDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::byteArrayDatum:
        return $key.$record->getx_byteArrayDatum();
      case facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum:
        $pieces = vec[];
        foreach (
          Dict\sort_by_key($record->getx_fieldSetDatum()) as $id => $value
        ) {
          $pieces[] = (string)$id;
          $pieces[] = self::recordKey($value);
        }
        return $key.self::frames($pieces);
      case facebook\thrift\type_system\SerializableRecordEnum::listDatum:
        return $key.
          self::frames(
            Vec\map($record->getx_listDatum(), $e ==> self::recordKey($e)),
          );
      case facebook\thrift\type_system\SerializableRecordEnum::setDatum:
        return $key.
          self::frames(Vec\sort(vec(self::setKeys($record->getx_setDatum()))));
      case facebook\thrift\type_system\SerializableRecordEnum::mapDatum:
        $pieces = vec[];
        foreach (
          Dict\sort_by_key(
            self::mapKeys($record->getx_mapDatum(), $v ==> self::recordKey($v)),
          ) as $entry_key => $value_key
        ) {
          $pieces[] = $entry_key;
          $pieces[] = $value_key;
        }
        return $key.self::frames($pieces);
      case facebook\thrift\type_system\SerializableRecordEnum::_EMPTY_:
        throw
          new ThriftInvalidRecordException('SerializedRecord cannot be empty');
    }
  }

  private static function floatKey(float $value)[]: string {
    if (Math\is_nan($value)) {
      throw new ThriftInvalidRecordException('NaN is not a valid Thrift datum');
    }
    if ($value === 0.0 && ThriftFloatText::bits($value) < 0) {
      throw
        new ThriftInvalidRecordException('-0.0 is not a valid Thrift datum');
    }
    return PHP\pack('E', $value);
  }

  /**
   * Equivalent to C++ `ensureUTF8OrThrow`, which accepts some sequences a
   * strict decoder rejects, such as overlong encodings.
   */
  private static function textKey(string $value)[]: string {
    $length = Str\length($value);
    $i = 0;
    while ($i < $length) {
      $size = self::utf8SequenceSize($value, $i, $length);
      if ($size === 0) {
        throw new ThriftInvalidRecordException(
          "UTF-8 validation failed for '".$value."'",
        );
      }
      $i += $size;
    }
    return $value;
  }

  /**
   * The length of the UTF-8 sequence starting at `$i`, or 0 if it's invalid.
   */
  private static function utf8SequenceSize(
    string $value,
    int $i,
    int $length,
  )[]: int {
    $byte = PHP\ord($value[$i]);
    if ($byte <= 0x7f) {
      return 1;
    }
    if (($byte & 0xe0) === 0xc0) {
      $size = 2;
    } else if (($byte & 0xf0) === 0xe0) {
      $size = 3;
    } else if (($byte & 0xf8) === 0xf0) {
      $size = 4;
    } else {
      return 0;
    }
    if (
      $size === 3 &&
      $byte === 0xed &&
      $i + 1 < $length &&
      (PHP\ord($value[$i + 1]) & 0xa0) === 0xa0
    ) {
      return 0;
    }
    for ($j = 1; $j < $size; $j++) {
      if ($i + $j >= $length || (PHP\ord($value[$i + $j]) & 0xc0) !== 0x80) {
        return 0;
      }
    }
    return $size;
  }

  private static function frames(vec<string> $pieces)[]: string {
    return Str\join(Vec\map($pieces, $p ==> Str\length($p).':'.$p), '');
  }
}

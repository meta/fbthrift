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

use namespace FlibSL\{C, Dict, Str, Vec}; // @oss-enable

module thrift.type_system;

/**
 * SHA-256 digests of type systems, definitions and type ids, equal to C++
 * `TypeSystemHasher`'s, so two languages can tell whether they hold the same
 * schema by comparing 32 bytes. Equal schemas get equal digests whatever
 * order their types, annotations, set elements and map entries come in;
 * source info isn't part of a digest, since file paths differ between
 * builds.
 *
 * Each value is written as bytes into a SHA-256 input: integers little-endian
 * at their width, floats as their IEEE 754 bits, strings and byte arrays
 * after their length as a u32. Sets and annotation maps are written as their
 * count and their elements' digests in byte order; map records as their
 * count and each entry's key and value bytes, in the byte order of the keys'
 * digests.
 *
 * As in C++, field-set and list records, enum values and type system entries
 * are written without a count, so some different schemas get the same
 * digest: field-set records `{1: {2: x}}` and `{1: {}, 2: x}`, list records
 * `[[a], b]` and `[[a, b]]`, and, in `STRUCTURAL` mode, where annotations
 * add no bytes, an enum whose value names and numbers spell out the next
 * entry's URI and kind. Fixing it changes the encoding, so C++ goes first.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftTypeSystemHasher {

  // C++ `kTypeSystemDigestVersion`; changes only with the C++ encoding.
  const int VERSION = 2;

  public function __construct(
    private ThriftTypeSystemDigestMode $mode = ThriftTypeSystemDigestMode::FULL,
  )[] {}

  /**
   * Every type the type system knows. Throws for one that can't list its
   * types.
   */
  public function digestTypeSystem(
    ThriftTypeSystem $type_system,
  )[write_props]: string {
    $uris = $type_system->getKnownUris();
    if ($uris is null) {
      throw new ThriftInvalidTypeException(
        'TypeSystem does not support getKnownUris',
      );
    }
    $definitions = dict[];
    foreach ($uris as $uri) {
      $definitions[$uri] = self::definitionOf($type_system, $uri);
    }
    return $this->definitionsDigest($definitions);
  }

  public function digestSerializableTypeSystem(
    facebook\thrift\type_system\SerializableTypeSystem $type_system,
  )[]: string {
    return $this->definitionsDigest(Dict\map(
      $type_system->types,
      $entry ==> $entry->definition ??
        facebook\thrift\type_system\SerializableTypeDefinition::withDefaultValues(),
    ));
  }

  /**
   * The type `$uri` names in `$type_system`, digested from its definition.
   */
  public function digestTypeByUri(
    ThriftTypeSystem $type_system,
    string $uri,
  )[write_props]: string {
    return $this->digestDefinition(self::definitionOf($type_system, $uri));
  }

  public function digestDefinition(
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  )[]: string {
    return self::sha256($this->definitionBytes($definition));
  }

  public function digestTypeId(
    facebook\thrift\type_system\TypeId $type_id,
  )[]: string {
    return self::sha256(self::typeIdBytes($type_id));
  }

  private static function definitionOf(
    ThriftTypeSystem $type_system,
    string $uri,
  )[write_props]: facebook\thrift\type_system\SerializableTypeDefinition {
    $definition = $type_system->getDefinitionEntry($uri)?->definition;
    if ($definition is null) {
      throw new ThriftInvalidTypeException(
        "Type with URI '".$uri."' is not defined in this TypeSystem.",
      );
    }
    return $definition;
  }

  /**
   * A type system's digest from its definitions by URI, in URI byte order.
   */
  private function definitionsDigest(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinition>
      $definitions,
  )[]: string {
    $bytes = self::u8(self::VERSION);
    foreach (self::sortedStrings(Vec\keys($definitions)) as $uri) {
      $bytes .= self::str($uri).$this->definitionBytes($definitions[$uri]);
    }
    return self::sha256($bytes);
  }

  private function definitionBytes(
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  )[]: string {
    $kind = $definition->getType();
    $bytes = self::enumValue($kind);
    switch ($kind) {
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef:
        $struct = $definition->getx_structDef();
        return $bytes.
          $this->structuredBytes(
            $struct->fields,
            $struct->isSealed,
            $struct->annotations,
          );
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::unionDef:
        $union = $definition->getx_unionDef();
        return $bytes.
          $this->structuredBytes(
            $union->fields,
            $union->isSealed,
            $union->annotations,
          );
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef:
        $enum = $definition->getx_enumDef();
        // The first of values with the same datum, as C++ keeps it.
        $by_datum = dict[];
        foreach ($enum->values as $value) {
          $by_datum[$value->datum] ??= $value;
        }
        foreach (Dict\sort_by_key($by_datum) as $value) {
          $bytes .= self::str($value->name).
            self::i32($value->datum).
            $this->annotationsBytes($value->annotations);
        }
        return $bytes.$this->annotationsBytes($enum->annotations);
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::opaqueAliasDef:
        $alias = $definition->getx_opaqueAliasDef();
        return $bytes.
          self::optionalTypeIdBytes($alias->targetType).
          $this->annotationsBytes($alias->annotations);
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_:
        throw new ThriftInvalidTypeException(
          'TypeSystemHasher: unhandled SerializableTypeDefinition variant',
        );
    }
  }

  private function structuredBytes(
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
    bool $is_sealed,
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  )[]: string {
    $bytes = '';
    // The first of fields with the same id, as C++ keeps it.
    $by_id = dict[];
    foreach ($fields as $field) {
      $by_id[$field->identity?->id ?? 0] ??= $field;
    }
    foreach (Dict\sort_by_key($by_id) as $field) {
      $bytes .= $this->fieldBytes(
        $field->identity?->id ?? 0,
        $field->identity?->name ?? '',
        $field->presence ??
          facebook\thrift\type_system\PresenceQualifier::DEFAULT_INITIALIZED,
        $field->type,
        $field->customDefaultPartialRecord,
        $field->annotations,
      );
    }
    return $bytes.self::bool($is_sealed).$this->annotationsBytes($annotations);
  }

  private function fieldBytes(
    int $id,
    string $name,
    facebook\thrift\type_system\PresenceQualifier $presence,
    ?facebook\thrift\type_system\TypeId $type_id,
    ?facebook\thrift\type_system\SerializableRecord $custom_default,
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  )[]: string {
    $bytes = self::i16($id).
      self::str($name).
      self::enumValue($presence).
      self::optionalTypeIdBytes($type_id);
    if (
      $this->mode === ThriftTypeSystemDigestMode::FULL &&
      $custom_default is nonnull
    ) {
      $bytes .= self::recordBytes($custom_default);
    }
    return $bytes.$this->annotationsBytes($annotations);
  }

  private function annotationsBytes(
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  )[]: string {
    if ($this->mode !== ThriftTypeSystemDigestMode::FULL) {
      return '';
    }
    return self::unordered(Vec\map_with_key(
      $annotations,
      ($uri, $record) ==> self::str($uri).self::recordBytes($record),
    ));
  }

  private static function typeIdBytes(
    facebook\thrift\type_system\TypeId $type_id,
  )[]: string {
    $kind = $type_id->getType();
    $bytes = self::enumValue($kind);
    switch ($kind) {
      case facebook\thrift\type_system\TypeIdEnum::userDefinedType:
        return $bytes.self::str($type_id->getx_userDefinedType());
      case facebook\thrift\type_system\TypeIdEnum::listType:
        return $bytes.
          self::optionalTypeIdBytes($type_id->getx_listType()->elementType);
      case facebook\thrift\type_system\TypeIdEnum::setType:
        return $bytes.
          self::optionalTypeIdBytes($type_id->getx_setType()->elementType);
      case facebook\thrift\type_system\TypeIdEnum::mapType:
        $map = $type_id->getx_mapType();
        return $bytes.
          self::optionalTypeIdBytes($map->keyType).
          self::optionalTypeIdBytes($map->valueType);
      // Primitives: the kind alone tells them apart.
      case facebook\thrift\type_system\TypeIdEnum::boolType:
      case facebook\thrift\type_system\TypeIdEnum::byteType:
      case facebook\thrift\type_system\TypeIdEnum::i16Type:
      case facebook\thrift\type_system\TypeIdEnum::i32Type:
      case facebook\thrift\type_system\TypeIdEnum::i64Type:
      case facebook\thrift\type_system\TypeIdEnum::floatType:
      case facebook\thrift\type_system\TypeIdEnum::doubleType:
      case facebook\thrift\type_system\TypeIdEnum::stringType:
      case facebook\thrift\type_system\TypeIdEnum::binaryType:
      case facebook\thrift\type_system\TypeIdEnum::anyType:
        return $bytes;
      case facebook\thrift\type_system\TypeIdEnum::_EMPTY_:
        return self::u8(0);
    }
  }

  private static function optionalTypeIdBytes(
    ?facebook\thrift\type_system\TypeId $type_id,
  )[]: string {
    return $type_id is null ? self::u8(0) : self::typeIdBytes($type_id);
  }

  private static function recordBytes(
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: string {
    $kind = $record->getType();
    $bytes = self::enumValue($kind);
    switch ($kind) {
      case facebook\thrift\type_system\SerializableRecordEnum::boolDatum:
        return $bytes.self::bool($record->getx_boolDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::int8Datum:
        return $bytes.self::u8($record->getx_int8Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::int16Datum:
        return $bytes.self::i16($record->getx_int16Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::int32Datum:
        return $bytes.self::i32($record->getx_int32Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::int64Datum:
        return $bytes.PHP\pack('P', $record->getx_int64Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::float32Datum:
        return $bytes.PHP\pack('g', $record->getx_float32Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::float64Datum:
        return $bytes.PHP\pack('e', $record->getx_float64Datum());
      case facebook\thrift\type_system\SerializableRecordEnum::textDatum:
        return $bytes.self::str($record->getx_textDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::byteArrayDatum:
        return $bytes.self::str($record->getx_byteArrayDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum:
        foreach (Dict\sort_by_key($record->getx_fieldSetDatum()) as $id => $v) {
          $bytes .= self::i16($id).self::recordBytes($v);
        }
        return $bytes;
      case facebook\thrift\type_system\SerializableRecordEnum::listDatum:
        foreach ($record->getx_listDatum() as $element) {
          $bytes .= self::recordBytes($element);
        }
        return $bytes;
      case facebook\thrift\type_system\SerializableRecordEnum::setDatum:
        return $bytes.
          self::unordered(
            Vec\map($record->getx_setDatum(), $e ==> self::recordBytes($e)),
          );
      case facebook\thrift\type_system\SerializableRecordEnum::mapDatum:
        // Entries go in the order of their keys' digests, each as its key's
        // and value's bytes, not as a digest.
        $entries = Vec\map(
          $record->getx_mapDatum(),
          $entry ==> {
            $key = self::recordBytes(
              $entry->key ??
                facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
            );
            $value = self::recordBytes(
              $entry->value ??
                facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
            );
            return tuple(self::sha256($key), $key.$value);
          },
        );
        $bytes .= self::u32(C\count($entries));
        foreach (
          Vec\sort($entries, ($a, $b) ==> Str\compare($a[0], $b[0])) as $entry
        ) {
          $bytes .= $entry[1];
        }
        return $bytes;
      case facebook\thrift\type_system\SerializableRecordEnum::_EMPTY_:
        throw new ThriftInvalidTypeException(
          'TypeSystemHasher: unhandled SerializableRecordUnion variant',
        );
    }
  }

  /**
   * Elements whose order doesn't matter: their count, then their digests in
   * byte order.
   */
  private static function unordered(vec<string> $elements)[]: string {
    return self::u32(C\count($elements)).
      Str\join(
        self::sortedStrings(Vec\map($elements, $e ==> self::sha256($e))),
        '',
      );
  }

  // Byte order, never `<`: HHVM compares numeric strings as numbers.
  private static function sortedStrings(vec<string> $strings)[]: vec<string> {
    return Vec\sort($strings, ($a, $b) ==> Str\compare($a, $b));
  }

  private static function sha256(string $bytes)[]: string {
    return non_crypto_sha256($bytes, true);
  }

  private static function bool(bool $value)[]: string {
    return $value ? "\x01" : "\x00";
  }

  private static function u8(int $value)[]: string {
    return PHP\pack('C', $value & 0xff);
  }

  private static function i16(int $value)[]: string {
    return PHP\pack('v', $value);
  }

  private static function enumValue(arraykey $value)[]: string {
    return self::i32($value as int);
  }

  private static function i32(int $value)[]: string {
    return PHP\pack('V', $value);
  }

  private static function u32(int $value)[]: string {
    return PHP\pack('V', $value);
  }

  private static function str(string $value)[]: string {
    return self::u32(Str\length($value)).$value;
  }
}

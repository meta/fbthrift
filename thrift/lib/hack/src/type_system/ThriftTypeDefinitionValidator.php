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
 * The checks C++ makes when it reads definitions, with its messages:
 * `validateDefinition` when a definition is added, and the reference checks of
 * `TypeSystemImpl::insertDefinitions` when a type system is built.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal abstract final class ThriftTypeDefinitionValidator {

  public static function validateDefinition(
    string $uri,
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  )[]: void {
    switch ($definition->getType()) {
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef:
        $fields = $definition->getx_structDef()->fields;
        self::validateIdentitiesAreUnique($uri, $fields);
        self::validateTerseFieldsHaveNoCustomDefault($uri, $fields);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::unionDef:
        $fields = $definition->getx_unionDef()->fields;
        self::validateIdentitiesAreUnique($uri, $fields);
        self::validateFieldsAreOptional($uri, $fields);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef:
        self::validateEnumMappingsAreUnique(
          $uri,
          $definition->getx_enumDef()->values,
        );
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::opaqueAliasDef:
        $target = $definition->getx_opaqueAliasDef()->targetType;
        if (
          $target is nonnull &&
          $target->getType() ===
            facebook\thrift\type_system\TypeIdEnum::userDefinedType
        ) {
          throw new ThriftInvalidTypeException(
            "Opaque alias '".
            $uri.
            "' cannot have target type of a user-defined type '".
            $target->getx_userDefinedType().
            "'",
          );
        }
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_:
        break;
    }
  }

  /**
   * Every URI a definition refers to, in a field or alias type or as an
   * annotation, is defined here or in the base; annotations are structs;
   * source identifiers are unique.
   */
  public static function validateReferences(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
  )[write_props]: void {
    $source_identifiers = dict[];
    foreach ($entries as $entry) {
      $definition = $entry->definition;
      if ($definition is nonnull) {
        self::validateDefinitionReferences($entries, $base, $definition);
      }
      $source = $entry->sourceInfo;
      if ($source is null) {
        continue;
      }
      $locator = $source->locator;
      $source_identifiers[$locator] ??= keyset[];
      if (C\contains_key($source_identifiers[$locator], $source->name)) {
        throw new ThriftInvalidTypeException(
          "Duplicate source identifier name '".
          $source->name.
          "' at location '".
          $source->locator.
          "'",
        );
      }
      $source_identifiers[$locator][] = $source->name;
    }
  }

  private static function validateIdentitiesAreUnique(
    string $uri,
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
  )[]: void {
    $ids = keyset[];
    $names = keyset[];
    foreach ($fields as $field) {
      // An unset identity reads as id 0 and an empty name, as in C++.
      $id = $field->identity?->id ?? 0;
      $name = $field->identity?->name ?? '';
      if (C\contains_key($ids, $id)) {
        throw new ThriftInvalidTypeException(
          "Duplicate field id '".$id."' in structured type '".$uri."'",
        );
      }
      $ids[] = $id;
      if (C\contains_key($names, $name)) {
        throw new ThriftInvalidTypeException(
          "Duplicate field name '".$name."' in structured type '".$uri."'",
        );
      }
      $names[] = $name;
    }
  }

  private static function validateTerseFieldsHaveNoCustomDefault(
    string $uri,
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
  )[]: void {
    foreach ($fields as $field) {
      $default = $field->customDefaultPartialRecord;
      if (
        $field->presence ===
          facebook\thrift\type_system\PresenceQualifier::TERSE &&
        $default is nonnull &&
        !self::isKnownIntrinsicDefault($default)
      ) {
        throw new ThriftInvalidTypeException(
          "terse field '".
          ($field->identity?->name ?? '').
          "' cannot have a custom default value in struct '".
          $uri.
          "'",
        );
      }
    }
  }

  private static function validateFieldsAreOptional(
    string $uri,
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
  )[]: void {
    foreach ($fields as $field) {
      if (
        $field->presence !==
          facebook\thrift\type_system\PresenceQualifier::OPTIONAL
      ) {
        throw new ThriftInvalidTypeException(
          "field '".
          ($field->identity?->name ?? '').
          "' must be optional in union '".
          $uri.
          "'",
        );
      }
    }
  }

  private static function validateEnumMappingsAreUnique(
    string $uri,
    vec<facebook\thrift\type_system\SerializableEnumValueDefinition> $values,
  )[]: void {
    $names = keyset[];
    $datums = keyset[];
    foreach ($values as $value) {
      if (C\contains_key($names, $value->name)) {
        throw new ThriftInvalidTypeException(
          "Duplicate name '".$value->name."' in enum '".$uri."'",
        );
      }
      $names[] = $value->name;
      if (C\contains_key($datums, $value->datum)) {
        throw new ThriftInvalidTypeException(
          "Duplicate value '".$value->datum."' in enum '".$uri."'",
        );
      }
      $datums[] = $value->datum;
    }
  }

  /**
   * As the Thrift compiler, a partial record for a structured type is the
   * intrinsic default only when it is empty.
   */
  private static function isKnownIntrinsicDefault(
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: bool {
    switch ($record->getType()) {
      case facebook\thrift\type_system\SerializableRecordEnum::boolDatum:
        return !$record->getx_boolDatum();
      case facebook\thrift\type_system\SerializableRecordEnum::int8Datum:
        return $record->getx_int8Datum() === 0;
      case facebook\thrift\type_system\SerializableRecordEnum::int16Datum:
        return $record->getx_int16Datum() === 0;
      case facebook\thrift\type_system\SerializableRecordEnum::int32Datum:
        return $record->getx_int32Datum() === 0;
      case facebook\thrift\type_system\SerializableRecordEnum::int64Datum:
        return $record->getx_int64Datum() === 0;
      case facebook\thrift\type_system\SerializableRecordEnum::float32Datum:
        return $record->getx_float32Datum() == 0.0;
      case facebook\thrift\type_system\SerializableRecordEnum::float64Datum:
        return $record->getx_float64Datum() == 0.0;
      case facebook\thrift\type_system\SerializableRecordEnum::textDatum:
        return $record->getx_textDatum() === '';
      case facebook\thrift\type_system\SerializableRecordEnum::byteArrayDatum:
        return $record->getx_byteArrayDatum() === '';
      case facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum:
        return C\is_empty($record->getx_fieldSetDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::listDatum:
        return C\is_empty($record->getx_listDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::setDatum:
        return C\is_empty($record->getx_setDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::mapDatum:
        return C\is_empty($record->getx_mapDatum());
      case facebook\thrift\type_system\SerializableRecordEnum::_EMPTY_:
        return false;
    }
  }

  private static function validateDefinitionReferences(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  )[write_props]: void {
    switch ($definition->getType()) {
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef:
        $struct = $definition->getx_structDef();
        self::validateFieldReferences($entries, $base, $struct->fields);
        self::validateAnnotations($entries, $base, $struct->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::unionDef:
        $union = $definition->getx_unionDef();
        self::validateFieldReferences($entries, $base, $union->fields);
        self::validateAnnotations($entries, $base, $union->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef:
        $enum = $definition->getx_enumDef();
        foreach ($enum->values as $value) {
          self::validateAnnotations($entries, $base, $value->annotations);
        }
        self::validateAnnotations($entries, $base, $enum->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::opaqueAliasDef:
        $alias = $definition->getx_opaqueAliasDef();
        self::validateTypeId($entries, $base, $alias->targetType);
        self::validateAnnotations($entries, $base, $alias->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_:
        break;
    }
  }

  private static function validateFieldReferences(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
  )[write_props]: void {
    foreach ($fields as $field) {
      self::validateTypeId($entries, $base, $field->type);
      $default = $field->customDefaultPartialRecord;
      if ($default is nonnull) {
        self::recordKey($default);
      }
      self::validateAnnotations($entries, $base, $field->annotations);
    }
  }

  private static function validateTypeId(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
    ?facebook\thrift\type_system\TypeId $id,
  )[write_props]: void {
    if ($id is null) {
      throw new ThriftInvalidTypeException('TypeId is empty.');
    }
    switch ($id->getType()) {
      case facebook\thrift\type_system\TypeIdEnum::userDefinedType:
        self::validateUri($entries, $base, $id->getx_userDefinedType());
        break;
      case facebook\thrift\type_system\TypeIdEnum::_EMPTY_:
        throw new ThriftInvalidTypeException('TypeId is empty.');
      default:
        foreach (self::containerChildren($id) as $child) {
          if ($child is null) {
            throw
              new ThriftInvalidTypeException('Container TypeId has no child.');
          }
          self::validateTypeId($entries, $base, $child);
        }
        break;
    }
  }

  /**
   * The element, key and value types of a container type, null where unset;
   * none for any other type.
   */
  public static function containerChildren(
    facebook\thrift\type_system\TypeId $id,
  )[]: vec<?facebook\thrift\type_system\TypeId> {
    switch ($id->getType()) {
      case facebook\thrift\type_system\TypeIdEnum::listType:
        return vec[$id->getx_listType()->elementType];
      case facebook\thrift\type_system\TypeIdEnum::setType:
        return vec[$id->getx_setType()->elementType];
      case facebook\thrift\type_system\TypeIdEnum::mapType:
        $map = $id->getx_mapType();
        return vec[$map->keyType, $map->valueType];
      default:
        return vec[];
    }
  }

  private static function validateUri(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
    string $uri,
  )[write_props]: facebook\thrift\type_system\SerializableTypeDefinitionEntry {
    $entry = $entries[$uri] ?? $base?->getDefinitionEntry($uri);
    if ($entry is null) {
      throw new ThriftInvalidTypeException(
        "Definition for uri '".$uri."' was not found",
      );
    }
    return $entry;
  }

  private static function validateAnnotations(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  )[write_props]: void {
    foreach ($annotations as $uri => $value) {
      if (
        self::validateUri($entries, $base, $uri)->definition?->getType() !==
          facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef
      ) {
        throw new ThriftInvalidTypeException(
          "Definition for uri '".$uri."' for annotation is not struct.",
        );
      }
      if (
        $value->getType() !==
          facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum
      ) {
        throw new ThriftInvalidTypeException(
          "Value for uri '".$uri."' for annotation is not a struct.",
        );
      }
      self::recordKey($value);
    }
  }

  /**
   * A string equal for two records exactly when they hold the same datum:
   * same kind and value, sets and maps in any order at every depth.
   * Throws for what no Thrift value can hold, which custom defaults and
   * annotation values must not contain either: an empty record, NaN, `-0.0`
   * (rejected, not read as `0.0`), text C++ `ensureUTF8OrThrow` rejects, and
   * a set element or map key that appears twice (sets and maps are stored as
   * lists, so nothing else prevents it). A `float32Datum` is checked as the
   * 32-bit float C++ holds, and a map entry's key and value are both checked
   * before the key is looked up, in the order C++ checks them. Checks the
   * record alone, not against the field's type, as C++
   * `SerializableRecord::fromThrift` does; a value read from the record
   * checks the type.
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
        $elements = keyset[];
        foreach ($record->getx_setDatum() as $element) {
          $element_key = self::recordKey($element);
          if (C\contains_key($elements, $element_key)) {
            throw
              new ThriftInvalidTypeException('Duplicate element in setDatum');
          }
          $elements[] = $element_key;
        }
        return $key.self::frames(Vec\sort(vec($elements)));
      case facebook\thrift\type_system\SerializableRecordEnum::mapDatum:
        $entries = dict[];
        foreach ($record->getx_mapDatum() as $entry) {
          $entry_key = self::recordKey(
            $entry->key ??
              facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
          );
          $value_key = self::recordKey(
            $entry->value ??
              facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
          );
          if (C\contains_key($entries, $entry_key)) {
            throw
              new ThriftInvalidTypeException('Duplicate element in mapDatum');
          }
          $entries[$entry_key] = $value_key;
        }
        $pieces = vec[];
        foreach (Dict\sort_by_key($entries) as $entry_key => $value_key) {
          $pieces[] = $entry_key;
          $pieces[] = $value_key;
        }
        return $key.self::frames($pieces);
      case facebook\thrift\type_system\SerializableRecordEnum::_EMPTY_:
        throw
          new ThriftInvalidTypeException('SerializedRecord cannot be empty');
    }
  }

  private static function floatKey(float $value)[]: string {
    if (Math\is_nan($value)) {
      throw new ThriftInvalidTypeException('NaN is not a valid Thrift datum');
    }
    if ($value === 0.0 && ThriftFloatText::bits($value) < 0) {
      throw new ThriftInvalidTypeException('-0.0 is not a valid Thrift datum');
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
        throw new ThriftInvalidTypeException(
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

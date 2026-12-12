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

use namespace FlibSL\C; // @oss-enable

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
   * annotation, is defined; annotations are structs; source identifiers are
   * unique.
   */
  public static function validateReferences(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
  )[]: void {
    $source_identifiers = dict[];
    foreach ($entries as $entry) {
      $definition = $entry->definition;
      if ($definition is nonnull) {
        self::validateDefinitionReferences($entries, $definition);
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
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  )[]: void {
    switch ($definition->getType()) {
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef:
        $struct = $definition->getx_structDef();
        self::validateFieldReferences($entries, $struct->fields);
        self::validateAnnotations($entries, $struct->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::unionDef:
        $union = $definition->getx_unionDef();
        self::validateFieldReferences($entries, $union->fields);
        self::validateAnnotations($entries, $union->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef:
        $enum = $definition->getx_enumDef();
        foreach ($enum->values as $value) {
          self::validateAnnotations($entries, $value->annotations);
        }
        self::validateAnnotations($entries, $enum->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::opaqueAliasDef:
        $alias = $definition->getx_opaqueAliasDef();
        self::validateTypeId($entries, $alias->targetType);
        self::validateAnnotations($entries, $alias->annotations);
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_:
        break;
    }
  }

  private static function validateFieldReferences(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
  )[]: void {
    foreach ($fields as $field) {
      self::validateTypeId($entries, $field->type);
      self::validateAnnotations($entries, $field->annotations);
    }
  }

  private static function validateTypeId(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?facebook\thrift\type_system\TypeId $id,
  )[]: void {
    if ($id is null) {
      throw new ThriftInvalidTypeException('TypeId is empty.');
    }
    switch ($id->getType()) {
      case facebook\thrift\type_system\TypeIdEnum::userDefinedType:
        self::validateUri($entries, $id->getx_userDefinedType());
        break;
      case facebook\thrift\type_system\TypeIdEnum::listType:
        self::validateChild($entries, $id->getx_listType()->elementType);
        break;
      case facebook\thrift\type_system\TypeIdEnum::setType:
        self::validateChild($entries, $id->getx_setType()->elementType);
        break;
      case facebook\thrift\type_system\TypeIdEnum::mapType:
        $map = $id->getx_mapType();
        self::validateChild($entries, $map->keyType);
        self::validateChild($entries, $map->valueType);
        break;
      case facebook\thrift\type_system\TypeIdEnum::_EMPTY_:
        throw new ThriftInvalidTypeException('TypeId is empty.');
      default:
        break;
    }
  }

  private static function validateChild(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?facebook\thrift\type_system\TypeId $id,
  )[]: void {
    if ($id is null) {
      throw new ThriftInvalidTypeException('Container TypeId has no child.');
    }
    self::validateTypeId($entries, $id);
  }

  private static function validateUri(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    string $uri,
  )[]: facebook\thrift\type_system\SerializableTypeDefinitionEntry {
    $entry = $entries[$uri] ?? null;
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
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  )[]: void {
    foreach ($annotations as $uri => $value) {
      if (
        self::validateUri($entries, $uri)->definition?->getType() !==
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
    }
  }
}

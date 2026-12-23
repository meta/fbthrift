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

module thrift.type_system;

/**
 * Builds the generated definitions `ThriftTypeSystemBuilder::addType` takes,
 * equivalent to C++ `TypeSystemBuilder::DefinitionHelper`. Fills in what
 * every definition needs, so code that defines types stays short.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftTypeDefinitionHelper {

  public static function field(
    named int $id,
    named string $name,
    named facebook\thrift\type_system\PresenceQualifier $presence,
    named facebook\thrift\type_system\TypeId $type_id,
    named ?facebook\thrift\type_system\SerializableRecord $custom_default =
      null,
    named dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations = dict[],
  )[]: facebook\thrift\type_system\SerializableFieldDefinition {
    return facebook\thrift\type_system\SerializableFieldDefinition::fromShape(
      shape(
        'identity' => facebook\thrift\type_system\FieldIdentity::fromShape(
          shape('id' => $id, 'name' => $name),
        ),
        'presence' => $presence,
        'type' => $type_id,
        'customDefaultPartialRecord' => $custom_default,
        'annotations' => $annotations,
      ),
    );
  }

  public static function struct(
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
    named bool $is_sealed = false,
    named dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations = dict[],
  )[]: facebook\thrift\type_system\SerializableTypeDefinition {
    return facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
      shape(
        'structDef' =>
          facebook\thrift\type_system\SerializableStructDefinition::fromShape(
            shape(
              'fields' => $fields,
              'isSealed' => $is_sealed,
              'annotations' => $annotations,
            ),
          ),
      ),
    );
  }

  public static function union(
    vec<facebook\thrift\type_system\SerializableFieldDefinition> $fields,
    named bool $is_sealed = false,
    named dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations = dict[],
  )[]: facebook\thrift\type_system\SerializableTypeDefinition {
    return facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
      shape(
        'unionDef' =>
          facebook\thrift\type_system\SerializableUnionDefinition::fromShape(
            shape(
              'fields' => $fields,
              'isSealed' => $is_sealed,
              'annotations' => $annotations,
            ),
          ),
      ),
    );
  }

  public static function enumValue(
    string $name,
    int $value,
    named dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations = dict[],
  )[]: facebook\thrift\type_system\SerializableEnumValueDefinition {
    return
      facebook\thrift\type_system\SerializableEnumValueDefinition::fromShape(
        shape(
          'name' => $name,
          'datum' => $value,
          'annotations' => $annotations,
        ),
      );
  }

  public static function enum(
    vec<facebook\thrift\type_system\SerializableEnumValueDefinition> $values,
    named dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations = dict[],
  )[]: facebook\thrift\type_system\SerializableTypeDefinition {
    return facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
      shape(
        'enumDef' =>
          facebook\thrift\type_system\SerializableEnumDefinition::fromShape(
            shape('values' => $values, 'annotations' => $annotations),
          ),
      ),
    );
  }

  /**
   * A distinct user type with the schema of a built-in type.
   */
  public static function opaqueAlias(
    facebook\thrift\type_system\TypeId $target_type,
    named dict<string, facebook\thrift\type_system\SerializableRecord>
      $annotations = dict[],
  )[]: facebook\thrift\type_system\SerializableTypeDefinition {
    return facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
      shape(
        'opaqueAliasDef' =>
          facebook\thrift\type_system\SerializableOpaqueAliasDefinition::fromShape(
            shape('targetType' => $target_type, 'annotations' => $annotations),
          ),
      ),
    );
  }

  /**
   * The IDL file and name a definition comes from.
   */
  public static function sourceInfo(
    string $location,
    string $name,
  )[]: facebook\thrift\type_system\SerializableThriftSourceInfo {
    return facebook\thrift\type_system\SerializableThriftSourceInfo::fromShape(
      shape('locator' => $location, 'name' => $name),
    );
  }
}

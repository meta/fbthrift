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
 * Defines types in code, equivalent to C++ `TypeSystemBuilder`. It collects
 * generated definitions, not type objects: serialized schemas, generated
 * `FBTHRIFT_TYPE_DEFINITION` constants and this builder all produce
 * definitions, and one path creates types from them (checking all but
 * generated `FBTHRIFT_TYPE_DEFINITION` constants, which are trusted), so built types behave exactly like shipped ones.
 * Definitions name other types by URI, so types can be added in any order
 * and refer to themselves, and `toSerializable()` returns them as data.
 * `build()` hands the definitions over without serializing them.
 *
 *   $ts = (new ThriftTypeSystemBuilder())
 *     ->addType(
 *       'meta.com/x/Point',
 *       ThriftTypeDefinitionHelper::struct(vec[
 *         ThriftTypeDefinitionHelper::field(
 *           id = 1,
 *           name = 'x',
 *           presence = PresenceQualifier::UNQUALIFIED,
 *           type_id = ThriftTypeIds::i32(),
 *         ),
 *       ]),
 *     )
 *     ->build();
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftTypeSystemBuilder {

  private dict<
    string,
    facebook\thrift\type_system\SerializableTypeDefinitionEntry,
  > $entries = dict[];

  public function __construct()[] {}

  public function addType(
    string $uri,
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
    ?facebook\thrift\type_system\SerializableThriftSourceInfo $source_info =
      null,
  )[write_props]: this {
    ThriftTypeDefinitionValidator::validateDefinition(
      $uri,
      ThriftTypeDefinitionValidator::expectDefinition($definition),
    );
    if (C\contains_key($this->entries, $uri)) {
      throw new ThriftInvalidTypeException(
        "Duplicate definition for Uri '".$uri."'",
      );
    }
    $this->entries[$uri] =
      facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
        shape('definition' => $definition, 'sourceInfo' => $source_info),
      );
    return $this;
  }

  public function addTypes(
    facebook\thrift\type_system\SerializableTypeSystem $serialized,
  )[write_props]: this {
    foreach ($serialized->types as $uri => $entry) {
      $this->addType(
        $uri,
        $entry->definition ??
          facebook\thrift\type_system\SerializableTypeDefinition::withDefaultValues(),
        $entry->sourceInfo,
      );
    }
    return $this;
  }

  public function toSerializable(
  )[]: facebook\thrift\type_system\SerializableTypeSystem {
    return facebook\thrift\type_system\SerializableTypeSystem::fromShape(
      shape('types' => $this->entries),
    );
  }

  public function build()[write_props]: ThriftSerializedTypeSystem {
    return ThriftSerializedTypeSystem::fromCheckedEntries($this->entries, null);
  }

  /**
   * The added types layered on `$base`: lookups fall back to the base, and
   * added types may refer to its types. Layering only adds: an added type
   * can't share a URI or source identifier with a type in the base.
   */
  public function buildLayeredOn(
    ThriftTypeSystem $base,
  )[write_props]: ThriftSerializedTypeSystem {
    foreach ($this->entries as $uri => $entry) {
      if ($base->getDefinitionEntry($uri) is nonnull) {
        throw new ThriftInvalidTypeException(
          "Type '".
          $uri.
          "' conflicts with existing definition in base TypeSystem",
        );
      }
      $source = $entry->sourceInfo;
      if (
        $source is nonnull &&
        $base->getUserDefinedTypeBySourceIdentifier(
          shape('location' => $source->locator, 'name' => $source->name),
        ) is nonnull
      ) {
        throw new ThriftInvalidTypeException(
          "Source identifier '".
          $source->name.
          "' at location '".
          $source->locator.
          "' conflicts with existing definition in base TypeSystem",
        );
      }
    }
    return
      ThriftSerializedTypeSystem::fromCheckedEntries($this->entries, $base);
  }

  /**
   * A standalone type system with only `$root_uris` and the types they
   * depend on in `$source`: field, element, key and value types, alias
   * targets and annotation types. Standard annotations
   * (`facebook.com/thrift/annotation/`) that `$source` doesn't define are
   * skipped, since type systems rarely define them, but the copied
   * definitions still refer to them. Every other type the result refers to,
   * including a standard annotation `$source` defines, is kept.
   */
  public static function buildPrunedFrom(
    ThriftTypeSystem $source,
    vec<string> $root_uris,
    named bool $include_source_info = true,
  )[write_props]: ThriftSerializedTypeSystem {
    $entries = dict[];
    foreach ($root_uris as $uri) {
      self::collectDependencies($source, $uri, inout $entries);
    }
    if (!$include_source_info) {
      $entries = Dict\map(
        $entries,
        $entry ==>
          facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
            shape('definition' => $entry->definition),
          ),
      );
    }
    return ThriftSerializedTypeSystem::fromTrustedEntries($entries);
  }

  private static function collectDependencies(
    ThriftTypeSystem $source,
    string $uri,
    inout dict<
      string,
      facebook\thrift\type_system\SerializableTypeDefinitionEntry,
    > $entries,
  )[write_props]: void {
    if (C\contains_key($entries, $uri)) {
      return;
    }
    $entry = $source->getDefinitionEntry($uri);
    $definition = $entry?->definition;
    if ($entry is null || $definition is null) {
      throw new ThriftInvalidTypeException(
        "Type with URI '".$uri."' is not defined in this TypeSystem.",
      );
    }
    // Recorded before its dependencies, so a cycle back to it stops above.
    $entries[$uri] = $entry;
    $annotations = vec[];
    $type_ids = vec[];
    switch ($definition->getType()) {
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef:
        $struct = $definition->getx_structDef();
        $annotations[] = $struct->annotations;
        foreach ($struct->fields as $field) {
          $type_ids[] = $field->type;
          $annotations[] = $field->annotations;
        }
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::unionDef:
        $union = $definition->getx_unionDef();
        $annotations[] = $union->annotations;
        foreach ($union->fields as $field) {
          $type_ids[] = $field->type;
          $annotations[] = $field->annotations;
        }
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef:
        $enum = $definition->getx_enumDef();
        $annotations[] = $enum->annotations;
        foreach ($enum->values as $value) {
          $annotations[] = $value->annotations;
        }
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::opaqueAliasDef:
        $alias = $definition->getx_opaqueAliasDef();
        $annotations[] = $alias->annotations;
        $type_ids[] = $alias->targetType;
        break;
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_:
        break;
    }
    foreach ($annotations as $by_uri) {
      foreach ($by_uri as $annotation_uri => $_) {
        if (
          !Str\starts_with(
            $annotation_uri,
            'facebook.com/thrift/annotation/',
          ) ||
          $source->getDefinitionEntry($annotation_uri) is nonnull
        ) {
          self::collectDependencies($source, $annotation_uri, inout $entries);
        }
      }
    }
    foreach ($type_ids as $type_id) {
      foreach (self::userDefinedUris($type_id) as $type_uri) {
        self::collectDependencies($source, $type_uri, inout $entries);
      }
    }
  }

  private static function userDefinedUris(
    ?facebook\thrift\type_system\TypeId $id,
  )[]: vec<string> {
    if ($id is null) {
      return vec[];
    }
    if (
      $id->getType() === facebook\thrift\type_system\TypeIdEnum::userDefinedType
    ) {
      return vec[$id->getx_userDefinedType()];
    }
    return Vec\flat_map(
      ThriftTypeDefinitionValidator::containerChildren($id),
      self::userDefinedUris<>,
    );
  }
}

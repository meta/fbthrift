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

use namespace FlibSL\{Dict, Keyset}; // @oss-enable

module thrift.type_system;

/**
 * The types of a `SerializableTypeSystem`: the form C++ uses to ship a type
 * system as data, read and checked as the C++ `TypeSystemBuilder` reads it.
 * Optionally layered on a base type system, whose types it adds to.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftSerializedTypeSystem extends ThriftTypeSystem {

  private function __construct(
    private dict<
      string,
      facebook\thrift\type_system\SerializableTypeDefinitionEntry,
    > $entries,
    private ?ThriftTypeSystem $base,
  )[] {}

  public static function fromStruct(
    facebook\thrift\type_system\SerializableTypeSystem $serialized,
  )[write_props]: ThriftSerializedTypeSystem {
    foreach ($serialized->types as $uri => $entry) {
      $definition = $entry->definition;
      if (
        $definition is null ||
        $definition->getType() ===
          facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_
      ) {
        throw new ThriftInvalidTypeException(
          'Invalid SerializableTypeDefinition::Type: __EMPTY__',
        );
      }
      ThriftTypeDefinitionValidator::validateDefinition($uri, $definition);
    }
    return self::fromCheckedEntries($serialized->types, null);
  }

  /**
   * From a compact-serialized `SerializableTypeSystem`.
   */
  public static function fromBytes(
    string $compact,
  )[write_props]: ThriftSerializedTypeSystem {
    return self::fromStruct(
      TCompactSerializer::deserialize(
        $compact,
        facebook\thrift\type_system\SerializableTypeSystem::withDefaultValues(),
      ),
    );
  }

  /**
   * From entries that each passed `validateDefinition`: runs the checks C++
   * makes when it builds a type system.
   */
  internal static function fromCheckedEntries(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
  )[write_props]: ThriftSerializedTypeSystem {
    ThriftTypeDefinitionValidator::validateReferences($entries, $base);
    return new ThriftSerializedTypeSystem($entries, $base);
  }

  /**
   * From entries copied out of a type system that already passed every check,
   * as C++ `buildPrunedFrom` does.
   */
  internal static function fromTrustedEntries(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
  )[]: ThriftSerializedTypeSystem {
    return new ThriftSerializedTypeSystem($entries, null);
  }

  /**
   * The types defined here, not the base's, as data to ship, sorted by URI as
   * C++ orders them. Annotations and field sets inside a definition keep the
   * order they were added in. The entries are this type system's own objects;
   * don't modify them.
   */
  public function toSerializable(
  )[]: facebook\thrift\type_system\SerializableTypeSystem {
    return facebook\thrift\type_system\SerializableTypeSystem::fromShape(
      shape('types' => Dict\sort_by_key($this->entries)),
    );
  }

  <<__Memoize, __Override>>
  public function getUserDefinedType(
    string $uri,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    $definition = $this->entries[$uri]->definition ?? null;
    if ($definition is null) {
      return $this->base?->getUserDefinedType($uri);
    }
    return $this->createUserDefinedType($uri, $definition);
  }

  <<__Override>>
  public function getKnownUris()[]: ?keyset<string> {
    $uris = Keyset\keys($this->entries);
    $base = $this->base;
    if ($base is null) {
      return $uris;
    }
    $base_uris = $base->getKnownUris();
    return $base_uris is null ? null : Keyset\union($uris, $base_uris);
  }

  <<__Override>>
  public function getUserDefinedTypeBySourceIdentifier(
    ThriftSourceIdentifier $source,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    $uri = $this->sourceIndex()[$source['location']][$source['name']] ?? null;
    if ($uri is null) {
      return $this->base?->getUserDefinedTypeBySourceIdentifier($source);
    }
    return $this->getUserDefinedType($uri);
  }

  <<__Override>>
  public function getSourceIdentifierForUserDefinedType(
    ThriftUserDefinedTypeRef $type,
  )[]: ?ThriftSourceIdentifier {
    $entry = $this->entries[$type->uri()] ?? null;
    if ($entry is null) {
      return $this->base?->getSourceIdentifierForUserDefinedType($type);
    }
    $source = $entry->sourceInfo;
    return $source is null
      ? null
      : shape('location' => $source->locator, 'name' => $source->name);
  }

  <<__Override>>
  public function getUserDefinedTypesAtLocation(
    string $location,
  )[write_props]: dict<string, ThriftUserDefinedTypeRef> {
    $types = Dict\filter_nulls(Dict\map(
      $this->sourceIndex()[$location] ?? dict[],
      $uri ==> $this->getUserDefinedType($uri),
    ));
    $base = $this->base;
    // `buildLayeredOn` rejects a source identifier the base has, so no name
    // here overwrites one from the base.
    return $base is null
      ? $types
      : Dict\merge($base->getUserDefinedTypesAtLocation($location), $types);
  }

  <<__Override>>
  internal function getDefinitionEntry(
    string $uri,
  )[write_props]: ?facebook\thrift\type_system\SerializableTypeDefinitionEntry {
    return $this->entries[$uri] ?? $this->base?->getDefinitionEntry($uri);
  }

  /**
   * Location to name to URI, for the entries with source information.
   */
  <<__Memoize>>
  private function sourceIndex()[]: dict<string, dict<string, string>> {
    $index = dict[];
    foreach ($this->entries as $uri => $entry) {
      $source = $entry->sourceInfo;
      if ($source is nonnull) {
        $index[$source->locator] ??= dict[];
        $index[$source->locator][$source->name] = $uri;
      }
    }
    return $index;
  }
}

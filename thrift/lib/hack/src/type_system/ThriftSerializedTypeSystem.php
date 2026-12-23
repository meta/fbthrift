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

use namespace FlibSL\Dict; // @oss-enable

module thrift.type_system;

/**
 * The types of a `SerializableTypeSystem`, a type system as data: schemas
 * shipped between processes and languages, and everything
 * `ThriftTypeSystemBuilder` builds. Definitions are checked when it's
 * created, except in pruned copies (`fromTrustedEntries`), which trust their
 * source's entries; types are created on first lookup. Optionally layered
 * on a base type system, whose types it adds to.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftSerializedTypeSystem extends ThriftEntryTypeSystem {

  public static function fromStruct(
    facebook\thrift\type_system\SerializableTypeSystem $serialized,
  )[write_props]: ThriftSerializedTypeSystem {
    foreach ($serialized->types as $uri => $entry) {
      ThriftTypeDefinitionValidator::validateDefinition(
        $uri,
        ThriftTypeDefinitionValidator::expectDefinition($entry->definition),
      );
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
   * From entries that each passed `validateDefinition`: runs the checks that
   * need every definition, such as referenced types being defined, as C++
   * `TypeSystemImpl::insertDefinitions` does.
   */
  internal static function fromCheckedEntries(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
    ?ThriftTypeSystem $base,
  )[write_props]: ThriftSerializedTypeSystem {
    ThriftTypeDefinitionValidator::validateReferences($entries, $base);
    return new self($entries, $base);
  }

  /**
   * From entries copied out of a type system that already checked them, as
   * C++ `buildPrunedFrom` does; they aren't checked again.
   */
  internal static function fromTrustedEntries(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinitionEntry>
      $entries,
  )[]: ThriftSerializedTypeSystem {
    return new self($entries, null);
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

  <<__Memoize, __Override>>
  protected function sourceIndex()[]: dict<string, dict<string, string>> {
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

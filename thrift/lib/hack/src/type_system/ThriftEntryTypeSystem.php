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
 * A type system that holds a `SerializableTypeDefinitionEntry` per URI,
 * optionally layered on a base whose types it adds to. Lookups by URI and by
 * source identifier read the entries and fall back to the base.
 */
<<
  __Sealed(
    ThriftAccumulatingTypeSystem::class,
    ThriftSerializedTypeSystem::class,
  ),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftEntryTypeSystem extends ThriftTypeSystem {

  protected function __construct(
    protected dict<
      string,
      facebook\thrift\type_system\SerializableTypeDefinitionEntry,
    > $entries,
    protected ?ThriftTypeSystem $base,
  )[] {}

  /**
   * Location to name to URI, for the entries with source information.
   */
  abstract protected function sourceIndex(
  )[]: dict<string, dict<string, string>>;

  <<__Override>>
  final public function getKnownUris()[]: ?keyset<string> {
    $uris = Keyset\keys($this->entries);
    $base = $this->base;
    if ($base is null) {
      return $uris;
    }
    $base_uris = $base->getKnownUris();
    return $base_uris is null ? null : Keyset\union($uris, $base_uris);
  }

  <<__Override>>
  final public function getUserDefinedTypeBySourceIdentifier(
    ThriftSourceIdentifier $source,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    $uri = $this->sourceIndex()[$source['location']][$source['name']] ?? null;
    if ($uri is null) {
      return $this->base?->getUserDefinedTypeBySourceIdentifier($source);
    }
    return $this->getUserDefinedType($uri);
  }

  <<__Override>>
  final public function getSourceIdentifierForUserDefinedType(
    ThriftUserDefinedTypeRef $type,
  )[write_props]: ?ThriftSourceIdentifier {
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
  final public function getUserDefinedTypesAtLocation(
    string $location,
  )[write_props]: dict<string, ThriftUserDefinedTypeRef> {
    $types = Dict\filter_nulls(Dict\map(
      $this->sourceIndex()[$location] ?? dict[],
      $uri ==> $this->getUserDefinedType($uri),
    ));
    $base = $this->base;
    // A name here wins over the same name in the base.
    return $base is null
      ? $types
      : Dict\merge($base->getUserDefinedTypesAtLocation($location), $types);
  }

  <<__Override>>
  final internal function getDefinitionEntry(
    string $uri,
  )[write_props]: ?facebook\thrift\type_system\SerializableTypeDefinitionEntry {
    return $this->entries[$uri] ?? $this->base?->getDefinitionEntry($uri);
  }
}

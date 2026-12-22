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
 * A type system that grows: schemas folded in over time, from several
 * sources, keep one flat set of definitions, where layering a type system
 * per batch would make every lookup walk a chain of layers. Equivalent to
 * C++ `AccumulatingTypeSystem`.
 *
 * Definitions never change once added, so types already looked up stay valid
 * and interned. A URI that arrives again is compared by digest
 * (`ThriftTypeSystemHasher` in `$digestMode`): an equal definition is
 * dropped, an unequal one throws or is dropped, as `$resolution` says. A new
 * definition may refer to types of its own batch, of earlier batches and of
 * the base, not to types only a later batch adds. A batch that fails any
 * check leaves the type system as it was.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftAccumulatingTypeSystem extends ThriftEntryTypeSystem {

  // Digests in `$digestMode` of known definitions, here or in the base,
  // computed when their URI first arrives again.
  private dict<string, string> $digests = dict[];
  // Types created so far. Not `__Memoize`: that would keep a miss for a URI a
  // later batch adds.
  private dict<string, ThriftUserDefinedTypeRef> $types = dict[];
  // Kept up to date as batches are added, for `sourceIndex()`.
  private dict<string, dict<string, string>> $sourceIndex = dict[];

  private ThriftTypeSystemDigestMode $digestMode;

  public function __construct(
    named ThriftTypeSystemDigestMode $digest_mode =
      ThriftTypeSystemDigestMode::FULL,
    private named ThriftTypeSystemMergeResolution $resolution =
      ThriftTypeSystemMergeResolution::ERROR,
    named ?ThriftTypeSystem $base = null,
  )[] {
    parent::__construct(dict[], $base);
    $this->digestMode = $digest_mode;
  }

  /**
   * Takes the entries over; don't modify them afterwards.
   */
  public function addTypes(
    facebook\thrift\type_system\SerializableTypeSystem $type_system,
  )[write_props]: void {
    $hasher = null;
    $survivors = dict[];
    foreach ($type_system->types as $uri => $entry) {
      $definition =
        ThriftTypeDefinitionValidator::expectDefinition($entry->definition);
      $existing = $this->entries[$uri]->definition ??
        $this->base?->getDefinitionEntry($uri)?->definition;
      if ($existing is nonnull) {
        if ($this->resolution === ThriftTypeSystemMergeResolution::ERROR) {
          $hasher ??= new ThriftTypeSystemHasher($this->digestMode);
          $existing_digest = $this->digests[$uri] ?? null;
          if ($existing_digest is null) {
            $existing_digest = $hasher->digestDefinition($existing);
            $this->digests[$uri] = $existing_digest;
          }
          if ($existing_digest !== $hasher->digestDefinition($definition)) {
            throw new ThriftTypeSystemMergeConflictException($uri);
          }
        }
        continue;
      }
      ThriftTypeDefinitionValidator::validateDefinition($uri, $definition);
      $survivors[$uri] = $entry;
    }
    if (C\is_empty($survivors)) {
      return;
    }
    ThriftTypeDefinitionValidator::validateReferences($survivors, $this);
    foreach ($survivors as $entry) {
      $source = $entry->sourceInfo;
      if (
        $source is nonnull &&
        // Only this type system's own types: a base type with the same
        // source identifier is shadowed, as in C++.
        C\contains_key(
          $this->sourceIndex[$source->locator] ?? dict[],
          $source->name,
        )
      ) {
        throw new ThriftInvalidTypeException(
          "Duplicate source identifier name '".
          $source->name.
          "' at location '".
          $source->locator.
          "'",
        );
      }
    }
    foreach ($survivors as $uri => $entry) {
      $this->entries[$uri] = $entry;
      $source = $entry->sourceInfo;
      if ($source is nonnull) {
        $this->sourceIndex[$source->locator] ??= dict[];
        $this->sourceIndex[$source->locator][$source->name] = $uri;
      }
    }
  }

  /**
   * Copies every type `$source` knows, with source information. Throws for a
   * type system that can't list its types.
   */
  public function addTypesFrom(ThriftTypeSystem $source)[write_props]: void {
    $uris = $source->getKnownUris();
    if ($uris is null) {
      throw new ThriftInvalidTypeException(
        'Cannot add types from a TypeSystem that does not enumerate its URIs',
      );
    }
    $this->addTypes(
      ThriftTypeSystemBuilder::buildPrunedFrom($source, vec($uris))
        ->toSerializable(),
    );
  }

  /**
   * Takes the entry over; don't modify it afterwards.
   */
  public function addType(
    string $uri,
    facebook\thrift\type_system\SerializableTypeDefinitionEntry $entry,
  )[write_props]: void {
    $this->addTypes(
      facebook\thrift\type_system\SerializableTypeSystem::fromShape(
        shape('types' => dict[$uri => $entry]),
      ),
    );
  }

  /**
   * Copies `$type` and the types it depends on from `$source`.
   */
  public function addTypeFrom(
    ThriftTypeSystem $source,
    ThriftUserDefinedTypeRef $type,
  )[write_props]: void {
    $this->addTypes(
      ThriftTypeSystemBuilder::buildPrunedFrom($source, vec[$type->uri()])
        ->toSerializable(),
    );
  }

  /**
   * The number of types added here, not counting the base's.
   */
  public function size()[]: int {
    return C\count($this->entries);
  }

  public function isEmpty()[]: bool {
    return C\is_empty($this->entries);
  }

  <<__Override>>
  public function getUserDefinedType(
    string $uri,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    $type = $this->types[$uri] ?? null;
    if ($type is nonnull) {
      return $type;
    }
    $definition = $this->entries[$uri]->definition ?? null;
    if ($definition is null) {
      return $this->base?->getUserDefinedType($uri);
    }
    $type = $this->createUserDefinedType($uri, $definition);
    $this->types[$uri] = $type;
    return $type;
  }

  <<__Override>>
  protected function sourceIndex()[]: dict<string, dict<string, string>> {
    return $this->sourceIndex;
  }
}

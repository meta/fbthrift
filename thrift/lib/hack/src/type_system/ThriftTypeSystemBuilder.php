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
 * Defines types in code: the Hack counterpart of the C++ `TypeSystemBuilder`.
 * Produces a `SerializableTypeSystem`, so built types behave exactly like
 * types read from data.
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
    if (
      $definition->getType() ===
        facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_
    ) {
      throw new ThriftInvalidTypeException(
        'Invalid SerializableTypeDefinition::Type: __EMPTY__',
      );
    }
    ThriftTypeDefinitionValidator::validateDefinition($uri, $definition);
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

  public function build()[]: ThriftSerializedTypeSystem {
    return ThriftSerializedTypeSystem::fromStruct($this->toSerializable());
  }
}

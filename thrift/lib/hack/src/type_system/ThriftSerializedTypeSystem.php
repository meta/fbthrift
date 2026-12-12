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
 * The types of a `SerializableTypeSystem`: the form C++ uses to ship a type
 * system as data, read and checked as the C++ `TypeSystemBuilder` reads it.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftSerializedTypeSystem extends ThriftTypeSystem {

  private function __construct(
    private dict<string, facebook\thrift\type_system\SerializableTypeDefinition>
      $definitions,
  )[] {}

  public static function fromStruct(
    facebook\thrift\type_system\SerializableTypeSystem $serialized,
  )[]: ThriftSerializedTypeSystem {
    $definitions = dict[];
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
      $definitions[$uri] = $definition;
    }
    ThriftTypeDefinitionValidator::validateReferences($serialized->types);
    return new ThriftSerializedTypeSystem($definitions);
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

  <<__Memoize, __Override>>
  public function getUserDefinedType(string $uri)[]: ?ThriftUserDefinedTypeRef {
    $definition = $this->definitions[$uri] ?? null;
    return $definition is null
      ? null
      : $this->createUserDefinedType($uri, $definition);
  }
}

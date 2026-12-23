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
 * The generated types linked into the request, equivalent to C++
 * `SchemaRegistry`: code holding a URI or a generated class gets its full type.
 * A URI is found through `ThriftTypeRegistry`, and its type is read from the
 * generated class's `FBTHRIFT_TYPE_DEFINITION` (on
 * `<Enum>_TEnumStaticMetadata` for an enum). There is one per request, from
 * `get()`, so each entry is decoded once and every caller shares its types.
 *
 * Only types of packages that carry type definitions, for now a few Thrift
 * fixtures, are found. A struct with a field of another package's type is
 * found, but reading its fields throws unless that package carries them too.
 * Entries carry their source, so `getSourceIdentifierForUserDefinedType` works;
 * lookups by source or location find nothing until the planned index from IDL
 * files to their types lands.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftLinkedTypeSystem extends ThriftTypeSystem {

  private function __construct()[] {}

  <<__Memoize(#MakeICInaccessible)>>
  public static function get(): ThriftLinkedTypeSystem {
    return new ThriftLinkedTypeSystem();
  }

  /**
   * The type of a generated struct, union or exception class.
   */
  public function forStructClass(
    classname<IThriftStruct> $cls,
  )[write_props]: ThriftStructuredTypeRef {
    $type = $this->typeOfClass($cls);
    if (!$type is ThriftStructuredTypeRef) {
      throw new ThriftInvalidTypeException(
        'Class '.$cls.' has no structured type in this TypeSystem.',
      );
    }
    return $type;
  }

  public function forStruct<reify T as IThriftStruct>(
  )[write_props]: ThriftStructuredTypeRef {
    return $this->forStructClass(HH\ReifiedGenerics\get_classname<T>());
  }

  /**
   * The type of a generated enum.
   */
  public function forEnum(
    classname<mixed> $enum,
  )[write_props]: ThriftEnumTypeRef {
    $type = $this->typeOfClass($enum);
    if (!$type is ThriftEnumTypeRef) {
      throw new ThriftInvalidTypeException(
        'Enum '.$enum.' has no enum type in this TypeSystem.',
      );
    }
    return $type;
  }

  // Memoized apart from the entry so every reference to a URI, a struct's
  // reference to itself included, resolves to the same type object.
  <<__Memoize, __Override>>
  public function getUserDefinedType(
    string $uri,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    $definition = $this->getDefinitionEntry($uri)?->definition;
    return $definition is null
      ? null
      : $this->createUserDefinedType($uri, $definition);
  }

  <<__Override>>
  public function getKnownUris()[]: ?keyset<string> {
    return null;
  }

  <<__Override>>
  public function getUserDefinedTypeBySourceIdentifier(
    ThriftSourceIdentifier $_source,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    return null;
  }

  <<__Override>>
  public function getSourceIdentifierForUserDefinedType(
    ThriftUserDefinedTypeRef $type,
  )[write_props]: ?ThriftSourceIdentifier {
    $source = $this->getDefinitionEntry($type->uri())?->sourceInfo;
    return $source is null
      ? null
      : shape('location' => $source->locator, 'name' => $source->name);
  }

  <<__Override>>
  public function getUserDefinedTypesAtLocation(
    string $_location,
  )[write_props]: dict<string, ThriftUserDefinedTypeRef> {
    return dict[];
  }

  /**
   * The entry the generated class for `$uri` carries. Null if no generated
   * class has the URI or its package carries no type definitions; throws
   * `ThriftInvalidTypeException` if the class's constant isn't valid base64.
   */
  <<__Memoize, __Override>>
  internal function getDefinitionEntry(
    string $uri,
  )[write_props]: ?facebook\thrift\type_system\SerializableTypeDefinitionEntry {
    $cls = ThriftTypeRegistry::getHackTypeForUri($uri);
    $holder = $cls is null
      ? null
      : (
          Classnames::coerce($cls, nameof IThriftTypeDefinition) ??
          self::enumMetadataClass($cls)
        );
    if ($holder is null) {
      return null;
    }
    $class = HH\classname_to_class($holder);
    $bytes = Base64::decodeOpt($class::FBTHRIFT_TYPE_DEFINITION);
    if ($bytes is null) {
      throw new ThriftInvalidTypeException(
        'Class '.$holder.' has an invalid FBTHRIFT_TYPE_DEFINITION.',
      );
    }
    return TCompactSerializer::deserialize(
      $bytes,
      facebook\thrift\type_system\SerializableTypeDefinitionEntry::withDefaultValues(),
    );
  }

  private function typeOfClass(
    classname<mixed> $cls,
  )[write_props]: ?ThriftUserDefinedTypeRef {
    $uri = ThriftTypeRegistry::getCanonicalUriForHackType($cls);
    return $uri is null ? null : $this->getUserDefinedType($uri);
  }

  private static function enumMetadataClass(
    classname<mixed> $enum,
  )[]: ?classname<IThriftTypeDefinition> {
    return Classnames::coerce(
      $enum.'_TEnumStaticMetadata',
      nameof IThriftTypeDefinition,
    );
  }
}

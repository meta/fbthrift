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
 * A set of Thrift types: the Hack counterpart of the C++
 * `type_system::TypeSystem`. Primitive and container types belong to every
 * type system.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract class ThriftTypeSystem {

  /**
   * The user-defined type with this URI, or null if this type system doesn't
   * define it.
   */
  abstract public function getUserDefinedType(
    string $uri,
  )[write_props]: ?ThriftUserDefinedTypeRef;

  /**
   * Every URI this type system defines, or null if they can't be enumerated.
   */
  abstract public function getKnownUris()[]: ?keyset<string>;

  /**
   * The user-defined type defined at this IDL location under this name, if
   * the type system has source information for it.
   */
  abstract public function getUserDefinedTypeBySourceIdentifier(
    ThriftSourceIdentifier $source,
  )[write_props]: ?ThriftUserDefinedTypeRef;

  /**
   * The inverse of `getUserDefinedTypeBySourceIdentifier`.
   */
  abstract public function getSourceIdentifierForUserDefinedType(
    ThriftUserDefinedTypeRef $type,
  )[]: ?ThriftSourceIdentifier;

  /**
   * The user-defined types defined at an IDL location, by name.
   */
  abstract public function getUserDefinedTypesAtLocation(
    string $location,
  )[write_props]: dict<string, ThriftUserDefinedTypeRef>;

  /**
   * The entry a user-defined type was read from. Every backing holds one.
   */
  abstract internal function getDefinitionEntry(
    string $uri,
  )[write_props]: ?facebook\thrift\type_system\SerializableTypeDefinitionEntry;

  /**
   * The type for a definition this type system holds. Types it refers to are
   * resolved in this type system. Only type systems create types.
   */
  final protected function createUserDefinedType(
    string $uri,
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  )[]: ThriftUserDefinedTypeRef {
    switch ($definition->getType()) {
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::structDef:
        return
          new ThriftStructTypeRef($this, $uri, $definition->getx_structDef());
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::unionDef:
        return
          new ThriftUnionTypeRef($this, $uri, $definition->getx_unionDef());
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef:
        return new ThriftEnumTypeRef($this, $uri, $definition->getx_enumDef());
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::opaqueAliasDef:
        return new ThriftOpaqueAliasTypeRef(
          $this,
          $uri,
          $definition->getx_opaqueAliasDef(),
        );
      case facebook\thrift\type_system\SerializableTypeDefinitionEnum::_EMPTY_:
        throw new ThriftInvalidTypeException(
          'Invalid SerializableTypeDefinition::Type: __EMPTY__',
        );
    }
  }

  final public function userDefined(
    string $uri,
  )[write_props]: ThriftUserDefinedTypeRef {
    $type = $this->getUserDefinedType($uri);
    if ($type is null) {
      throw new ThriftInvalidTypeException(
        "Type with URI '".$uri."' is not defined in this TypeSystem.",
      );
    }
    return $type;
  }

  /**
   * The type a `TypeId` names. User-defined types are looked up in this type
   * system.
   */
  final public function resolveTypeId(
    facebook\thrift\type_system\TypeId $id,
  )[write_props]: ThriftTypeRef {
    switch ($id->getType()) {
      case facebook\thrift\type_system\TypeIdEnum::boolType:
        return self::bool();
      case facebook\thrift\type_system\TypeIdEnum::byteType:
        return self::byte();
      case facebook\thrift\type_system\TypeIdEnum::i16Type:
        return self::i16();
      case facebook\thrift\type_system\TypeIdEnum::i32Type:
        return self::i32();
      case facebook\thrift\type_system\TypeIdEnum::i64Type:
        return self::i64();
      case facebook\thrift\type_system\TypeIdEnum::floatType:
        return self::float();
      case facebook\thrift\type_system\TypeIdEnum::doubleType:
        return self::double();
      case facebook\thrift\type_system\TypeIdEnum::stringType:
        return self::string();
      case facebook\thrift\type_system\TypeIdEnum::binaryType:
        return self::binary();
      case facebook\thrift\type_system\TypeIdEnum::anyType:
        return self::any();
      case facebook\thrift\type_system\TypeIdEnum::userDefinedType:
        return $this->userDefined($id->getx_userDefinedType());
      case facebook\thrift\type_system\TypeIdEnum::listType:
        return
          self::listOf($this->resolveChild($id->getx_listType()->elementType));
      case facebook\thrift\type_system\TypeIdEnum::setType:
        return
          self::setOf($this->resolveChild($id->getx_setType()->elementType));
      case facebook\thrift\type_system\TypeIdEnum::mapType:
        $map = $id->getx_mapType();
        return self::mapOf(
          $this->resolveChild($map->keyType),
          $this->resolveChild($map->valueType),
        );
      case facebook\thrift\type_system\TypeIdEnum::_EMPTY_:
        throw new ThriftInvalidTypeException('TypeId is empty.');
    }
  }

  private function resolveChild(
    ?facebook\thrift\type_system\TypeId $id,
  )[write_props]: ThriftTypeRef {
    if ($id is null) {
      throw new ThriftInvalidTypeException('Container TypeId has no child.');
    }
    return $this->resolveTypeId($id);
  }

  final public static function bool()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::BOOL;
  }

  final public static function byte()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::BYTE;
  }

  final public static function i16()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::I16;
  }

  final public static function i32()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::I32;
  }

  final public static function i64()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::I64;
  }

  final public static function float()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::FLOAT;
  }

  final public static function double()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::DOUBLE;
  }

  final public static function string()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::STRING;
  }

  final public static function binary()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::BINARY;
  }

  final public static function any()[write_props]: ThriftPrimitiveTypeRef {
    return ThriftPrimitiveTypes::ANY;
  }

  final public static function listOf(
    ThriftTypeRef $element,
  )[]: ThriftListTypeRef {
    return new ThriftListTypeRef($element);
  }

  final public static function setOf(
    ThriftTypeRef $element,
  )[]: ThriftSetTypeRef {
    return new ThriftSetTypeRef($element);
  }

  final public static function mapOf(
    ThriftTypeRef $key,
    ThriftTypeRef $value,
  )[]: ThriftMapTypeRef {
    return new ThriftMapTypeRef($key, $value);
  }
}

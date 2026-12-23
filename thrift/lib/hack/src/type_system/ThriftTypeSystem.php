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

use namespace FlibSL\{C, Regex}; // @oss-enable

module thrift.type_system;

/**
 * A set of Thrift types, equivalent to C++ `type_system::TypeSystem`, and the
 * one place types are looked up by URI. A URI's type is one object, created on
 * first lookup, so a recursive field's type is the struct itself and each
 * definition is read once. Primitive and container types belong to every type
 * system.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract class ThriftTypeSystem {

  /**
   * The URI of the standard `AnyStruct`, which names `any` in an `any` type.
   */
  const string ANY_STRUCT_URI = 'facebook.com/thrift/type/Any';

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
  )[write_props]: ?ThriftSourceIdentifier;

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
        return new ThriftEnumTypeRef($uri, $definition->getx_enumDef());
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
   * The type an `any` names (the `type` of an `AnyStruct`), for loading the
   * value an `any` holds; equivalent to C++ `resolveAnyType`. User-defined
   * types are looked up by URI in this type system; exceptions and typedefs
   * resolve as the types their URIs name. As in C++, the name's tag isn't
   * checked against the kind of type the URI names, so a URI naming an
   * opaque alias resolves to it even though `toAnyType` rejects that alias.
   *
   * Throws `ThriftInvalidTypeException` for a type C++ `Type::isValid`
   * rejects (an empty name, a container without its parameters, or a struct,
   * union, enum or exception named other than by a valid Thrift URI), for a
   * typedef named other than by URI, and for a URI this type system doesn't
   * define.
   */
  final public function resolveAnyType(
    apache_thrift_type_rep_TypeStruct $type,
  )[write_props]: ThriftTypeRef {
    if (!self::isValidAnyType($type)) {
      throw new ThriftInvalidTypeException(
        'resolveType received abstract/incomplete type as argument',
      );
    }
    return $this->resolveValidAnyType($type);
  }

  /**
   * Whether `$type` names a type fully, as C++ `Type::isValid`: containers
   * have their parameters and named types a valid URI.
   */
  public static function isValidAnyType(
    apache_thrift_type_rep_TypeStruct $type,
  )[]: bool {
    $name = $type->name;
    if ($name is null) {
      return false;
    }
    $param_count = 0;
    switch ($name->getType()) {
      case apache_thrift_type_standard_TypeNameEnum::listType:
      case apache_thrift_type_standard_TypeNameEnum::setType:
        $param_count = 1;
        break;
      case apache_thrift_type_standard_TypeNameEnum::mapType:
        $param_count = 2;
        break;
      default:
        break;
    }
    if (
      C\count($type->params) !== $param_count ||
      !C\every($type->params, $param ==> self::isValidAnyType($param))
    ) {
      return false;
    }
    switch ($name->getType()) {
      case apache_thrift_type_standard_TypeNameEnum::_EMPTY_:
        return false;
      case apache_thrift_type_standard_TypeNameEnum::enumType:
        return self::isValidAnyTypeUri($name->getx_enumType());
      case apache_thrift_type_standard_TypeNameEnum::structType:
        return self::isValidAnyTypeUri($name->getx_structType());
      case apache_thrift_type_standard_TypeNameEnum::unionType:
        return self::isValidAnyTypeUri($name->getx_unionType());
      case apache_thrift_type_standard_TypeNameEnum::exceptionType:
        return self::isValidAnyTypeUri($name->getx_exceptionType());
      // As in C++, a typedef's URI is checked only when it's resolved.
      case apache_thrift_type_standard_TypeNameEnum::typedefType:
        return true;
      default:
        return true;
    }
  }

  /**
   * A URI the C++ `validateUniversalName` accepts: a domain of at least two
   * labels, at least one path segment, and a type name.
   */
  private static function isValidAnyTypeUri(
    apache_thrift_type_standard_TypeUri $uri,
  )[]: bool {
    return $uri->getType() === apache_thrift_type_standard_TypeUriEnum::uri &&
      Regex\matches(
        $uri->getx_uri(),
        re"#^[0-9a-z]+(?:\.[0-9a-z]+)+(?:/[0-9a-z_]+)+/[0-9A-Za-z_]+\z#",
      );
  }

  private function resolveValidAnyType(
    apache_thrift_type_rep_TypeStruct $type,
  )[write_props]: ThriftTypeRef {
    $name = $type->name as nonnull;
    $params = $type->params;
    switch ($name->getType()) {
      case apache_thrift_type_standard_TypeNameEnum::_EMPTY_:
        invariant_violation('isValidAnyType rejects empty names');
      case apache_thrift_type_standard_TypeNameEnum::boolType:
        return self::bool();
      case apache_thrift_type_standard_TypeNameEnum::byteType:
        return self::byte();
      case apache_thrift_type_standard_TypeNameEnum::i16Type:
        return self::i16();
      case apache_thrift_type_standard_TypeNameEnum::i32Type:
        return self::i32();
      case apache_thrift_type_standard_TypeNameEnum::i64Type:
        return self::i64();
      case apache_thrift_type_standard_TypeNameEnum::floatType:
        return self::float();
      case apache_thrift_type_standard_TypeNameEnum::doubleType:
        return self::double();
      case apache_thrift_type_standard_TypeNameEnum::stringType:
        return self::string();
      case apache_thrift_type_standard_TypeNameEnum::binaryType:
        return self::binary();
      case apache_thrift_type_standard_TypeNameEnum::enumType:
        return $this->resolveAnyTypeUri($name->getx_enumType());
      case apache_thrift_type_standard_TypeNameEnum::structType:
        return $this->resolveAnyTypeUri($name->getx_structType());
      case apache_thrift_type_standard_TypeNameEnum::unionType:
        return $this->resolveAnyTypeUri($name->getx_unionType());
      case apache_thrift_type_standard_TypeNameEnum::exceptionType:
        return $this->resolveAnyTypeUri($name->getx_exceptionType());
      case apache_thrift_type_standard_TypeNameEnum::typedefType:
        return $this->resolveAnyTypeUri($name->getx_typedefType());
      case apache_thrift_type_standard_TypeNameEnum::listType:
        return self::listOf($this->resolveValidAnyType(C\onlyx($params)));
      case apache_thrift_type_standard_TypeNameEnum::setType:
        return self::setOf($this->resolveValidAnyType(C\onlyx($params)));
      case apache_thrift_type_standard_TypeNameEnum::mapType:
        return self::mapOf(
          $this->resolveValidAnyType(C\firstx($params)),
          $this->resolveValidAnyType(C\lastx($params)),
        );
    }
  }

  /**
   * The `any` type naming `$type`, for storing a value in an `any`;
   * equivalent to C++ `toAnyType`. User-defined types are named by URI, and
   * `any` by the URI of the standard `AnyStruct`.
   *
   * Throws `ThriftInvalidTypeException` for an opaque alias, as C++ does.
   */
  final public static function toAnyType(
    ThriftTypeRef $type,
  )[]: apache_thrift_type_rep_TypeStruct {
    $void = apache_thrift_type_standard_Void::Unused;
    $params = vec[];
    if ($type is ThriftListTypeRef) {
      $name = shape('listType' => $void);
      $params[] = self::toAnyType($type->elementType());
    } else if ($type is ThriftSetTypeRef) {
      $name = shape('setType' => $void);
      $params[] = self::toAnyType($type->elementType());
    } else if ($type is ThriftMapTypeRef) {
      $name = shape('mapType' => $void);
      $params[] = self::toAnyType($type->keyType());
      $params[] = self::toAnyType($type->valueType());
    } else if ($type is ThriftOpaqueAliasTypeRef) {
      throw new ThriftInvalidTypeException(
        'Opaque aliases are not supported in toAnyType conversion',
      );
    } else if ($type is ThriftUserDefinedTypeRef) {
      $uri = apache_thrift_type_standard_TypeUri::fromShape(
        shape('uri' => $type->uri()),
      );
      $name = $type is ThriftUnionTypeRef
        ? shape('unionType' => $uri)
        : (
            $type is ThriftEnumTypeRef
              ? shape('enumType' => $uri)
              : shape('structType' => $uri)
          );
    } else {
      $name = self::primitiveAnyTypeName($type->kind());
    }
    return apache_thrift_type_rep_TypeStruct::fromShape(shape(
      'name' => apache_thrift_type_standard_TypeName::fromShape($name),
      'params' => $params,
    ));
  }

  private static function primitiveAnyTypeName(
    ThriftTypeRefKind $kind,
  )[]: apache_thrift_type_standard_TypeName::TConstructorShape {
    $void = apache_thrift_type_standard_Void::Unused;
    switch ($kind) {
      case ThriftTypeRefKind::BOOL:
        return shape('boolType' => $void);
      case ThriftTypeRefKind::BYTE:
        return shape('byteType' => $void);
      case ThriftTypeRefKind::I16:
        return shape('i16Type' => $void);
      case ThriftTypeRefKind::I32:
        return shape('i32Type' => $void);
      case ThriftTypeRefKind::I64:
        return shape('i64Type' => $void);
      case ThriftTypeRefKind::FLOAT:
        return shape('floatType' => $void);
      case ThriftTypeRefKind::DOUBLE:
        return shape('doubleType' => $void);
      case ThriftTypeRefKind::STRING:
        return shape('stringType' => $void);
      case ThriftTypeRefKind::BINARY:
        return shape('binaryType' => $void);
      case ThriftTypeRefKind::ANY:
        return shape(
          'structType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('uri' => self::ANY_STRUCT_URI),
          ),
        );
      default:
        invariant_violation('toAnyType names other kinds itself');
    }
  }

  private function resolveAnyTypeUri(
    apache_thrift_type_standard_TypeUri $uri,
  )[write_props]: ThriftTypeRef {
    if ($uri->getType() !== apache_thrift_type_standard_TypeUriEnum::uri) {
      throw
        new ThriftInvalidTypeException('resolveType received invalid type uri');
    }
    $value = $uri->getx_uri();
    return $value === self::ANY_STRUCT_URI
      ? self::any()
      : $this->userDefined($value);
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

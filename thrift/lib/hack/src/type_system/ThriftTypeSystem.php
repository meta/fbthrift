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
  abstract public function getUserDefinedType(string $uri)[]: ?ThriftTypeRef;

  final public function userDefined(string $uri)[]: ThriftTypeRef {
    $type = $this->getUserDefinedType($uri);
    if ($type is null) {
      throw new ThriftInvalidTypeException(
        "Type with URI '".$uri."' is not defined in this TypeSystem.",
      );
    }
    return $type;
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

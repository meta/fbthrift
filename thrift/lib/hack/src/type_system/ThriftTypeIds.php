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
 * Builds the generated `TypeId`s that name types in definitions: the Hack
 * counterpart of the C++ `TypeIds`.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftTypeIds {

  public static function bool()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'boolType' => facebook\thrift\type_system\BoolTypeId::withDefaultValues(),
    ));
  }

  public static function byte()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'byteType' => facebook\thrift\type_system\ByteTypeId::withDefaultValues(),
    ));
  }

  public static function i16()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'i16Type' => facebook\thrift\type_system\I16TypeId::withDefaultValues(),
    ));
  }

  public static function i32()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'i32Type' => facebook\thrift\type_system\I32TypeId::withDefaultValues(),
    ));
  }

  public static function i64()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'i64Type' => facebook\thrift\type_system\I64TypeId::withDefaultValues(),
    ));
  }

  public static function float()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'floatType' =>
        facebook\thrift\type_system\FloatTypeId::withDefaultValues(),
    ));
  }

  public static function double()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'doubleType' =>
        facebook\thrift\type_system\DoubleTypeId::withDefaultValues(),
    ));
  }

  public static function string()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'stringType' =>
        facebook\thrift\type_system\StringTypeId::withDefaultValues(),
    ));
  }

  public static function binary()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'binaryType' =>
        facebook\thrift\type_system\BinaryTypeId::withDefaultValues(),
    ));
  }

  public static function any()[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'anyType' => facebook\thrift\type_system\AnyTypeId::withDefaultValues(),
    ));
  }

  public static function uri(
    string $uri,
  )[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(
      shape('userDefinedType' => $uri),
    );
  }

  public static function list(
    facebook\thrift\type_system\TypeId $element,
  )[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'listType' => facebook\thrift\type_system\ListTypeId::fromShape(
        shape('elementType' => $element),
      ),
    ));
  }

  public static function set(
    facebook\thrift\type_system\TypeId $element,
  )[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'setType' => facebook\thrift\type_system\SetTypeId::fromShape(
        shape('elementType' => $element),
      ),
    ));
  }

  public static function map(
    facebook\thrift\type_system\TypeId $key,
    facebook\thrift\type_system\TypeId $value,
  )[]: facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'mapType' => facebook\thrift\type_system\MapTypeId::fromShape(
        shape('keyType' => $key, 'valueType' => $value),
      ),
    ));
  }
}

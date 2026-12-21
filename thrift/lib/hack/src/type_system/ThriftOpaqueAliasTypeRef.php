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
 * A user-defined type with the representation of another type.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftOpaqueAliasTypeRef extends ThriftUserDefinedTypeRef {

  <<__Override>>
  final public function asOpaqueAlias()[]: ThriftOpaqueAliasTypeRef {
    return $this;
  }

  const dict<facebook\thrift\type_system\TypeIdEnum, TType> TARGET_WIRE_TYPES =
    dict[
      facebook\thrift\type_system\TypeIdEnum::boolType => TType::BOOL,
      facebook\thrift\type_system\TypeIdEnum::byteType => TType::BYTE,
      facebook\thrift\type_system\TypeIdEnum::i16Type => TType::I16,
      facebook\thrift\type_system\TypeIdEnum::i32Type => TType::I32,
      facebook\thrift\type_system\TypeIdEnum::i64Type => TType::I64,
      facebook\thrift\type_system\TypeIdEnum::floatType => TType::FLOAT,
      facebook\thrift\type_system\TypeIdEnum::doubleType => TType::DOUBLE,
      facebook\thrift\type_system\TypeIdEnum::stringType => TType::STRING,
      facebook\thrift\type_system\TypeIdEnum::binaryType => TType::STRING,
      facebook\thrift\type_system\TypeIdEnum::anyType => TType::STRUCT,
      facebook\thrift\type_system\TypeIdEnum::listType => TType::LST,
      facebook\thrift\type_system\TypeIdEnum::setType => TType::SET,
      facebook\thrift\type_system\TypeIdEnum::mapType => TType::MAP,
    ];

  private facebook\thrift\type_system\TypeId $targetId;

  internal function __construct(
    // Resolves the target type when `targetType()` is called, so an alias can
    // refer to a type defined later.
    private ThriftTypeSystem $typeSystem,
    string $uri,
    facebook\thrift\type_system\SerializableOpaqueAliasDefinition $definition,
  )[] {
    $target_id = $definition->targetType;
    if ($target_id is null) {
      throw new ThriftInvalidTypeException(
        "Opaque alias '".$uri."' has no target type.",
      );
    }
    $this->targetId = $target_id;
    parent::__construct(
      ThriftTypeRefKind::OPAQUE_ALIAS,
      self::targetWireType($uri, $target_id),
      $uri,
      $definition->annotations,
    );
  }

  // Type systems never change a definition once it's added, so the target
  // never changes.
  private ?ThriftTypeRef $target = null;

  /**
   * `$type`, or its target when it is an opaque alias.
   */
  public static function resolve(
    ThriftTypeRef $type,
  )[write_props]: ThriftTypeRef {
    return $type is ThriftOpaqueAliasTypeRef ? $type->targetType() : $type;
  }

  public function targetType()[write_props]: ThriftTypeRef {
    $target = $this->target;
    if ($target is nonnull) {
      return $target;
    }
    $target = $this->typeSystem->resolveTypeId($this->targetId);
    $this->target = $target;
    return $target;
  }

  /**
   * Read from the target's id rather than its type, which could refer back to
   * this alias (`A = list<A>`). The validator rejects a user-defined target.
   */
  private static function targetWireType(
    string $uri,
    facebook\thrift\type_system\TypeId $target,
  )[]: TType {
    $id_type = $target->getType();
    $wire_type = self::TARGET_WIRE_TYPES[$id_type] ?? null;
    if ($wire_type is nonnull) {
      return $wire_type;
    }
    if ($id_type === facebook\thrift\type_system\TypeIdEnum::_EMPTY_) {
      throw new ThriftInvalidTypeException('TypeId is empty.');
    }
    throw new ThriftInvalidTypeException(
      "Opaque alias '".
      $uri.
      "' cannot have target type of a user-defined type '".
      $target->getx_userDefinedType().
      "'",
    );
  }
}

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

module thrift.dynamic;

/**
 * Converts generated objects and values to `IThriftDynamicValue`s and back,
 * equivalent to C++ `toDynamicValue` and `fromDynamicValue`
 * (`ValueConversion.h`).
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftDynamicBridge {

  /**
   * The object's existing serializer writes to a protocol that builds the
   * value, so adapters, field wrappers and object-key containers
   * (`ThriftSet`, `ThriftMap`) apply as when it writes bytes.
   *
   * - Fields the serializer skips (null unqualified fields, terse fields at
   *   their default) take their defaults, as C++ holds them.
   * - As in C++, fields the type doesn't define are skipped, so a union whose
   *   active field it doesn't define is empty. Source and target URIs need not
   *   match; fields are matched by id and checked against the target type.
   * - As in C++, an i32 and an enum don't convert to each other, nor a binary
   *   into a string; a string may fill a binary.
   * - As in C++, a struct and a union don't convert to each other.
   * - An `AnyStruct` becomes an `any` value wherever an `any`, or an opaque
   *   alias of one, is expected, at any depth. C++ converts an `AnyStruct`
   *   only at the root.
   */
  public static function toDynamicValue(
    ThriftStructuredTypeRef $type,
    IThriftStruct $object,
  )[write_props]: IThriftDynamicValue {
    $protocol = new ThriftDynamicValueProtocol($type);
    $object->write($protocol);
    return $protocol->result();
  }

  /**
   * The value of `$data`, a generated Hack value of type `$type`: a scalar,
   * an enum, a `vec`, `keyset` or `dict`, or a struct or union object. The
   * generated serializers' writer for `$type` drives the conversion, as an
   * object's own serializer drives `toDynamicValue`. User-defined types need
   * their generated classes. The writer casts `$data` to `$type`. Opaque
   * aliases, at the root or inside containers, convert as their targets and
   * keep their types. Sets and maps keyed by values that aren't Hack array
   * keys are `ThriftSet`s and `ThriftMap`s, as generated classes hold them.
   * An alias that refers to itself (`A = list<A>`) throws
   * `ThriftInvalidTypeException`: its spec would be infinite.
   */
  public static function toDynamicValueOf(
    ThriftTypeRef $type,
    mixed $data,
  )[write_props]: IThriftDynamicValue {
    $spec = self::specOf($type);
    $protocol = new ThriftDynamicValueProtocol($type);
    ThriftSerializationHelper::writeStructHelper(
      $protocol,
      $spec['type'],
      $data,
      $spec,
    );
    return $protocol->result();
  }

  /**
   * The generated object a struct or union value describes, as C++
   * `fromDynamicValue`. The object reads the value through its own serializer,
   * so adapters and field wrappers apply as when it reads bytes. As in C++, a
   * struct and a union don't convert to each other, at any depth, and only an
   * `any` value converts to the class `AnyStruct`. Fields are matched by id;
   * fields the class doesn't define, or defines with another wire type, are
   * skipped (C++ throws for the latter). Enum values the enum doesn't declare
   * are lost, since generated enums can't hold them: a field reads as null, and
   * a list or set element or a map entry is dropped. In a field, an `AnyStruct`
   * is filled whole from an `any` value, which C++ doesn't do, or field by
   * field from a struct value, as C++ reads a nested `AnyStruct`: generated
   * Hack holds an `any` field and a field of the `AnyStruct` struct type alike.
   */
  public static function fromDynamicValue<T as IThriftStruct>(
    IThriftDynamicValue $value,
    classname<T> $class,
  )[write_props]: T {
    $object = HH\classname_to_class($class) |> $$::withDefaultValues();
    if (
      $object is apache_thrift_type_AnyStruct && !$value is ThriftDynamicAny
    ) {
      throw new ThriftInvalidValueException(
        "Read any where the value's type is '".$value->type()->typeName()."'",
      );
    }
    $object->read(ThriftDynamicValueProtocol::reading($value));
    return $object;
  }

  /**
   * The generated Hack value a value describes: the reverse of
   * `toDynamicValueOf`, with the same limits. Undeclared enum values are lost
   * as in `fromDynamicValue`, and one at the root reads as null.
   */
  public static function fromDynamicValueOf(
    IThriftDynamicValue $value,
  )[write_props]: mixed {
    $spec = self::specOf($value->type());
    $data = null;
    $has_wrapper = false;
    ThriftSerializationHelper::readStructHelper(
      ThriftDynamicValueProtocol::reading($value),
      $spec['type'],
      inout $data,
      $spec,
      inout $has_wrapper,
    );
    return $data;
  }

  /**
   * The spec of `$type`'s data, built from the `any` name of `$type` with
   * every opaque alias replaced by its target: an alias holds its target's
   * data.
   */
  private static function specOf(
    ThriftTypeRef $type,
  )[write_props]: ThriftStructTypes::TGenericSpec {
    return ThriftTypeStructAdapter::fromThrift(
      ThriftTypeSystem::toAnyType(self::withoutAliases($type)),
    )
      ->toTypeSpec();
  }

  private static function withoutAliases(
    ThriftTypeRef $type,
    keyset<string> $aliases = keyset[],
  )[write_props]: ThriftTypeRef {
    if ($type is ThriftOpaqueAliasTypeRef) {
      $uri = $type->uri();
      if (C\contains_key($aliases, $uri)) {
        throw new ThriftInvalidTypeException(
          "Opaque alias '".$uri."' refers to itself",
        );
      }
      $aliases[] = $uri;
      $type = $type->targetType();
    }
    if ($type is ThriftListTypeRef) {
      $element = $type->elementType();
      $target = self::withoutAliases($element, $aliases);
      return $target === $element ? $type : ThriftTypeSystem::listOf($target);
    }
    if ($type is ThriftSetTypeRef) {
      $element = $type->elementType();
      $target = self::withoutAliases($element, $aliases);
      return $target === $element ? $type : ThriftTypeSystem::setOf($target);
    }
    if ($type is ThriftMapTypeRef) {
      $key = $type->keyType();
      $value = $type->valueType();
      $key_target = self::withoutAliases($key, $aliases);
      $value_target = self::withoutAliases($value, $aliases);
      return $key_target === $key && $value_target === $value
        ? $type
        : ThriftTypeSystem::mapOf($key_target, $value_target);
    }
    return $type;
  }
}

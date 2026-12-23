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

use namespace FlibSL\{C, Dict, Str, Vec}; // @oss-enable

module thrift.dynamic;

/**
 * Makes `IThriftDynamicValue`s. Containers, structs and unions take their
 * elements, entries and fields as values of the element, key, value or field
 * type or, where that
 * type is primitive, as raw Hack data: `makeList($list_of_i32, vec[1, 2])` is
 * the same list as one made from `makeI32` values.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftDynamicValue {

  public static function makeBool(bool $value)[write_props]: ThriftDynamicBool {
    return new ThriftDynamicBool(ThriftTypeSystem::bool(), $value);
  }

  public static function makeByte(int $value)[write_props]: ThriftDynamicByte {
    $type = ThriftTypeSystem::byte();
    return new ThriftDynamicByte(
      $type,
      ThriftDynamicByte::acceptData($type, $value),
    );
  }

  public static function makeI16(int $value)[write_props]: ThriftDynamicI16 {
    $type = ThriftTypeSystem::i16();
    return
      new ThriftDynamicI16($type, ThriftDynamicI16::acceptData($type, $value));
  }

  public static function makeI32(int $value)[write_props]: ThriftDynamicI32 {
    $type = ThriftTypeSystem::i32();
    return
      new ThriftDynamicI32($type, ThriftDynamicI32::acceptData($type, $value));
  }

  public static function makeI64(int $value)[write_props]: ThriftDynamicI64 {
    return new ThriftDynamicI64(ThriftTypeSystem::i64(), $value);
  }

  /**
   * Rounded to 32 bits, the width of a Thrift `float`.
   */
  public static function makeFloat(
    float $value,
  )[write_props]: ThriftDynamicFloat {
    return new ThriftDynamicFloat(
      ThriftTypeSystem::float(),
      ThriftDynamicFloat::toFloat32($value),
    );
  }

  public static function makeDouble(
    float $value,
  )[write_props]: ThriftDynamicDouble {
    return new ThriftDynamicDouble(ThriftTypeSystem::double(), $value);
  }

  public static function makeString(
    string $value,
  )[write_props]: ThriftDynamicString {
    return new ThriftDynamicString(ThriftTypeSystem::string(), $value);
  }

  public static function makeBinary(
    string $value,
  )[write_props]: ThriftDynamicBinary {
    return new ThriftDynamicBinary(ThriftTypeSystem::binary(), $value);
  }

  /**
   * Any 32-bit value, including values the enum doesn't define, so a value
   * written with a newer schema survives a round trip.
   */
  public static function makeEnum(
    ThriftEnumTypeRef $type,
    int $value,
  )[]: ThriftDynamicEnum {
    return new ThriftDynamicEnum(
      $type,
      ThriftDynamicEnum::acceptData($type, $value),
    );
  }

  /**
   * A value's type must be the element type itself, not only a type whose
   * data looks the same: an `i32` value doesn't fit a list of an enum.
   */
  public static function makeList(
    ThriftListTypeRef $type,
    vec<mixed> $elements,
  )[write_props]: ThriftDynamicList {
    $element_type = $type->elementType();
    return ThriftDynamicList::fromData(
      $type,
      Vec\map(
        $elements,
        $element ==> ThriftDynamicData::accept($element_type, $element),
      ),
    );
  }

  /**
   * Repeated elements are dropped, keeping the first, since a set holds each
   * element once. Elements keep their order.
   */
  public static function makeSet(
    ThriftSetTypeRef $type,
    vec<mixed> $elements,
  )[write_props]: IThriftDynamicSet {
    $builder = new ThriftDynamicSetBuilder($type);
    foreach ($elements as $element) {
      $builder->add($element);
    }
    return $builder->build();
  }

  /**
   * A repeated key replaces the earlier value in place, since a map holds
   * each key once. Entries keep their order.
   */
  public static function makeMap(
    ThriftMapTypeRef $type,
    vec<(mixed, mixed)> $entries,
  )[write_props]: IThriftDynamicMap {
    $builder = new ThriftDynamicMapBuilder($type);
    foreach ($entries as list($key, $value)) {
      $builder->set($key, $value);
    }
    return $builder->build();
  }

  /**
   * Fields not in `$fields` take their defaults; optional fields stay unset.
   */
  public static function makeStruct(
    ThriftStructTypeRef $type,
    dict<string, mixed> $fields = dict[],
  )[write_props]: ThriftDynamicStruct {
    $supplied = dict[];
    foreach ($fields as $name => $value) {
      $field = $type->tryAtName($name);
      if ($field is null) {
        throw new ThriftInvalidValueException(
          "Field '".$name."' not found in struct",
        );
      }
      $supplied[$field->id()] =
        ThriftDynamicData::accept($field->type(), $value);
    }
    return
      new ThriftDynamicStruct($type, self::structDefaults($type, $supplied));
  }

  /**
   * A union with `$name` active. `makeDefault` gives an empty union.
   */
  public static function makeUnion(
    ThriftUnionTypeRef $type,
    string $name,
    mixed $value,
  )[write_props]: ThriftDynamicUnion {
    $field = $type->tryAtName($name);
    if ($field is null) {
      throw
        new ThriftInvalidValueException("Field '".$name."' not found in union");
    }
    return new ThriftDynamicUnion(
      $type,
      tuple($field->id(), ThriftDynamicData::accept($field->type(), $value)),
    );
  }

  /**
   * A value of an opaque alias type, holding `$target`, a value of the alias
   * target or raw data of a primitive target. Accessors read it as the
   * target type, its representation.
   */
  public static function makeOpaqueAlias(
    ThriftOpaqueAliasTypeRef $type,
    mixed $target,
  )[write_props]: IThriftDynamicValue {
    $data = ThriftDynamicData::accept($type->targetType(), $target);
    if ($data is IThriftDynamicValue) {
      return $data->withType($type);
    }
    $class = ThriftDynamicData::primitiveClassOf($type);
    invariant($class is nonnull, 'Raw data is stored only for primitives');
    return new $class($type, $data);
  }

  /**
   * An `any` holding a copy of `$any`. Throws when `$any` has a payload but no
   * valid type or no protocol, as C++ `Any`.
   */
  public static function makeAny(
    apache_thrift_type_AnyStruct $any,
  )[write_props]: ThriftDynamicAny {
    $bytes = TCompactSerializer::serialize($any);
    return new ThriftDynamicAny(
      ThriftTypeSystem::any(),
      TCompactSerializer::deserialize(
        $bytes,
        apache_thrift_type_AnyStruct::withDefaultValues(),
      ),
      $bytes,
    );
  }

  /**
   * An `any` holding `$value` serialized with `$protocol` (compact, binary or
   * SimpleJSON), equivalent to C++ `Any::store`.
   */
  public static function makeAnyOf(
    IThriftDynamicValue $value,
    apache_thrift_type_standard_StandardProtocol $protocol =
      apache_thrift_type_standard_StandardProtocol::Compact,
  )[zoned_shallow]: ThriftDynamicAny {
    $buffer = new TMemoryBuffer();
    $writer = ThriftDynamicAny::standardProtocol($protocol, $buffer);
    if ($writer is null) {
      throw new ThriftInvalidValueException(
        'Unsupported protocol for Any serialization',
      );
    }
    $value->writeTo($writer);
    return new ThriftDynamicAny(
      ThriftTypeSystem::any(),
      apache_thrift_type_AnyStruct::fromShape(shape(
        'type' => ThriftTypeStructAdapter::fromThrift(
          ThriftTypeSystem::toAnyType($value->type()),
        ),
        'protocol' => apache_thrift_type_rep_ProtocolUnion::fromShape(
          shape('standard' => $protocol),
        ),
        'data' => $buffer->getBuffer(),
      )),
    );
  }

  /**
   * The zero or empty value of a type, as a field holds it when nothing sets
   * it: 0 for an enum, an empty container, a struct of defaults, an empty
   * union or `any`.
   */
  public static function makeDefault(
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicValue {
    $class = ThriftDynamicData::classOf($type);
    $data = $class::defaultData($type);
    if ($data is IThriftDynamicValue) {
      return $data;
    }
    $primitive = ThriftDynamicData::primitiveClassOf($type);
    invariant($primitive is nonnull, 'Raw data is stored only for primitives');
    return new $primitive($type, $data);
  }

  /**
   * Reads a value of `$type`, equivalent to C++ `deserializeValue`. Missing
   * fields keep their defaults; unknown fields are skipped. A repeated set
   * element is dropped, and a repeated map key keeps its first key and takes
   * the last value, as C++ `insert` does.
   */
  public static function readFrom(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: IThriftDynamicValue {
    $class = ThriftDynamicData::classOf($type);
    $data = $class::readData($type, $protocol);
    if ($data is IThriftDynamicValue) {
      return $data;
    }
    $primitive = ThriftDynamicData::primitiveClassOf($type);
    invariant($primitive is nonnull, 'Raw data is stored only for primitives');
    return new $primitive($type, $data);
  }

  /**
   * The value a `SerializableRecord` denotes as `$type`. Gives custom
   * defaults and annotation values their type. Throws
   * `ThriftInvalidRecordException` for a record no value can hold (empty,
   * as is a map entry's missing key or value, NaN, `-0.0`, text that isn't
   * UTF-8, a repeated set element or map key), as C++ rejects such records
   * when it reads them, and `ThriftInvalidValueException` for one that
   * doesn't fit `$type`: a record of another kind or, as in C++ `fromRecord`
   * for unions (`Union.h`), a union record with an unknown field id or more
   * than one field. A field's custom default is converted only when a struct
   * record leaves the field out, so an invalid one throws only then; C++
   * converts every custom default whenever it makes a struct.
   */
  public static function fromRecord(
    facebook\thrift\type_system\SerializableRecord $record,
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicValue {
    ThriftSerializableRecordValidator::validate($record);
    $class = ThriftDynamicData::classOf($type);
    $data = $class::dataFromRecord($type, $record);
    if ($data is IThriftDynamicValue) {
      return $data;
    }
    $primitive = ThriftDynamicData::primitiveClassOf($type);
    invariant($primitive is nonnull, 'Raw data is stored only for primitives');
    return new $primitive($type, $data);
  }

  /**
   * The annotation values of a definition (`annotations()` of a type, field
   * or enum value), keyed by URI and each typed by the definition of its URI
   * in `$type_system`, as C++ `deserializeAnnotations`. Records are read as
   * `fromRecord` reads them, so a union record with an unknown field id or
   * more than one field throws, where C++ skips unknown ids and keeps
   * whichever of several fields it reads last.
   */
  public static function fromAnnotationRecords(
    dict<string, facebook\thrift\type_system\SerializableRecord> $records,
    ThriftTypeSystem $type_system,
  )[write_props]: dict<string, IThriftDynamicValue> {
    return Dict\map_with_key(
      $records,
      ($uri, $record) ==>
        self::fromRecord($record, $type_system->userDefined($uri)),
    );
  }

  /**
   * Struct annotation values as the records definitions store, keyed by URI;
   * the first value of a URI wins, as C++ `serializeAnnotations`. Thrift's
   * own annotations (`facebook.com/thrift/annotation/`) are left out:
   * serialized type systems don't carry their definitions.
   */
  public static function toAnnotationRecords(
    vec<IThriftDynamicValue> $annotations,
  )[write_props]: dict<string, facebook\thrift\type_system\SerializableRecord> {
    $records = dict[];
    foreach ($annotations as $annotation) {
      $uri = $annotation->type()->asStruct()->uri();
      if (!Str\starts_with($uri, 'facebook.com/thrift/annotation/')) {
        $records[$uri] ??= $annotation->toRecord();
      }
    }
    return $records;
  }

  /**
   * `$supplied` field data by id, with every other non-optional field at its
   * custom or intrinsic default, in field order.
   */
  internal static function structDefaults(
    ThriftStructTypeRef $type,
    dict<int, mixed> $supplied = dict[],
  )[write_props]: dict<int, mixed> {
    $data = dict[];
    foreach ($type->fields() as $field) {
      $id = $field->id();
      if (C\contains_key($supplied, $id)) {
        $data[$id] = $supplied[$id];
        continue;
      }
      if (
        $field->presence() ===
          facebook\thrift\type_system\PresenceQualifier::OPTIONAL
      ) {
        continue;
      }
      $field_type = $field->type();
      $class = ThriftDynamicData::classOf($field_type);
      $default = $field->customDefault();
      $data[$id] = $default is null
        ? $class::defaultData($field_type)
        : $class::dataFromRecord($field_type, $default);
    }
    return $data;
  }
}

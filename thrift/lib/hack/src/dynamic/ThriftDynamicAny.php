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

module thrift.dynamic;

/**
 * An `any`: a value of any type, serialized with the type and protocol that
 * read it back. Holds its `AnyStruct`, which nothing else holds:
 * `ThriftDynamicValue::makeAny` copies the one it's given and `anyStruct()`
 * returns a copy.
 *
 * Equality and ordering go by that representation, not by the value held:
 * two `any`s holding equal values stored with different protocols, or with
 * payloads that encode the same value differently, are not equal.
 * Equivalent to C++ `AnyData` equality, which compares the `AnyStruct`s field
 * by field and the payload bytewise. The compact form of an `AnyStruct` is
 * deterministic, so comparing those bytes, computed once, gives the same
 * answer.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicAny extends IThriftDynamicValue {

  /**
   * Holds `$any`, whose compact form is `$bytes` when known. Throws for an
   * `AnyStruct` with a payload but no valid type or no protocol, as C++ `Any`.
   */
  internal function __construct(
    ThriftTypeRef $type,
    private apache_thrift_type_AnyStruct $any,
    private ?string $bytes = null,
  )[] {
    if ($any->data !== '') {
      $any_type = $any->type;
      $protocol = $any->protocol;
      if (
        $any_type is null ||
        !ThriftTypeSystem::isValidAnyType($any_type->toThriftStruct()) ||
        $protocol is null ||
        $protocol->getType() ===
          apache_thrift_type_rep_ProtocolUnionEnum::_EMPTY_
      ) {
        throw new ThriftInvalidValueException(
          'Cannot create Any with invalid data',
        );
      }
    }
    parent::__construct($type);
  }

  <<__Override>>
  public function asAny()[]: ThriftDynamicAny {
    return $this;
  }

  /**
   * The standard `AnyStruct` this holds: type, protocol and value bytes.
   */
  public function anyStruct()[write_props]: apache_thrift_type_AnyStruct {
    return TCompactSerializer::deserialize(
      $this->bytes(),
      apache_thrift_type_AnyStruct::withDefaultValues(),
    );
  }

  /**
   * The value this holds, its type resolved in `$type_system`, as C++
   * `Any::load`. Throws when empty, for a type `$type_system` doesn't define,
   * or for a protocol other than compact, binary and SimpleJSON.
   */
  public function load(
    ThriftTypeSystem $type_system,
  )[zoned_shallow]: IThriftDynamicValue {
    $any = $this->any;
    $any_type = self::typeOf($any);
    return self::loadStruct(
      $any,
      $any_type,
      $type_system->resolveAnyType($any_type),
    );
  }

  /**
   * The value this holds, which must have type `$type`, as C++ `Any::load`
   * with a type. The stored type must be exactly `$type`, not merely one
   * written the same way: an `i32` doesn't load as an enum.
   */
  public function loadAs(
    ThriftTypeRef $type,
  )[zoned_shallow]: IThriftDynamicValue {
    $any = $this->any;
    return self::loadStruct($any, self::typeOf($any), $type);
  }

  <<__Override>>
  public function isEqualTo(IThriftDynamicValue $other)[write_props]: bool {
    return $other is ThriftDynamicAny &&
      $this->type->isEqualIdentityTo($other->type) &&
      $this->bytes() === $other->bytes();
  }
  <<__Override>>
  protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    return ThriftStableOrder::compare(
      shape(
        'type' => TType::STRUCT,
        'class' => apache_thrift_type_AnyStruct::class,
      ),
      $this->any,
      $other->asAny()->any,
    );
  }

  /**
   * Throws: an `any`, or a value holding one, can't be a set element or map
   * key. C++ `DatumHash` doesn't hash `any`s either.
   */
  <<__Override>>
  public function hash()[write_props]: int {
    throw new ThriftInvalidValueException(
      "Values of type '".$this->type->typeName()."' can't be hashed",
    );
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    return self::dataToRecord($this->type, $this);
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $this->any->write($protocol);
  }

  <<__Override>>
  internal function isEmptyForTerseWrite()[]: bool {
    // `AnyStruct` has only unqualified fields, so it's never empty, as in C++.
    return false;
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[write_props]: ThriftDynamicAny {
    return new self($type, apache_thrift_type_AnyStruct::withDefaultValues());
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $_type,
    facebook\thrift\type_system\SerializableRecord $_record,
  )[]: noreturn {
    throw new ThriftInvalidValueException(
      'Unimplemented: fromRecord(TypeRef::Any)',
    );
  }

  <<__Override>>
  internal static function dataToRecord(
    ThriftTypeRef $type,
    mixed $_data,
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    throw new ThriftInvalidValueException(
      "Values of type '".$type->typeName()."' have no record",
    );
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: ThriftDynamicAny {
    $any = apache_thrift_type_AnyStruct::withDefaultValues();
    $any->read($protocol);
    return new self($type, $any);
  }

  <<__Override>>
  internal static function writeData(
    ThriftTypeRef $_type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    ($data as ThriftDynamicAny)->writeTo($protocol);
  }

  private static function typeOf(
    apache_thrift_type_AnyStruct $any,
  )[write_props]: apache_thrift_type_rep_TypeStruct {
    $type = $any->type;
    if ($type is null) {
      throw new ThriftInvalidValueException('Cannot load empty Any');
    }
    return ThriftTypeStructAdapter::toThrift($type);
  }

  private static function loadStruct(
    apache_thrift_type_AnyStruct $any,
    apache_thrift_type_rep_TypeStruct $any_type,
    ThriftTypeRef $type,
  )[zoned_shallow]: IThriftDynamicValue {
    if (
      TCompactSerializer::serialize($any_type) !==
        TCompactSerializer::serialize(ThriftTypeSystem::toAnyType($type))
    ) {
      throw new ThriftInvalidValueException(
        'Type mismatch: Any contains different type than requested',
      );
    }
    $protocol = $any->protocol;
    $reader = null;
    if (
      $protocol is nonnull &&
      $protocol->getType() ===
        apache_thrift_type_rep_ProtocolUnionEnum::standard
    ) {
      $reader = self::standardProtocol(
        $protocol->getx_standard(),
        new TMemoryBuffer($any->data),
      );
    }
    if ($reader is null) {
      throw new ThriftInvalidValueException(
        'Unsupported protocol for Any deserialization',
      );
    }
    return ThriftDynamicValue::readFrom($type, $reader);
  }

  /**
   * A protocol over `$buffer` for a standard protocol an `any` can hold:
   * compact, binary or SimpleJSON, as C++ writes them.
   */
  internal static function standardProtocol(
    apache_thrift_type_standard_StandardProtocol $protocol,
    TMemoryBuffer $buffer,
  )[zoned_shallow]: ?TProtocol {
    switch ($protocol) {
      case apache_thrift_type_standard_StandardProtocol::Compact:
        return new TCompactProtocolAccelerated($buffer);
      case apache_thrift_type_standard_StandardProtocol::Binary:
        return new TBinaryProtocolAccelerated($buffer);
      case apache_thrift_type_standard_StandardProtocol::SimpleJson:
        return TSimpleJSONProtocol::cppCompatible($buffer);
      default:
        return null;
    }
  }

  private function bytes()[write_props]: string {
    $bytes = $this->bytes;
    if ($bytes is null) {
      $bytes = TCompactSerializer::serialize($this->any);
      $this->bytes = $bytes;
    }
    return $bytes;
  }
}

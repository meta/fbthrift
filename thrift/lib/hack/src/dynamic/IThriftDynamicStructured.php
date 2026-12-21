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
 * A struct or union value. Fields are found by name or id; updates take a
 * value of the field's type or, for a primitive field, raw Hack data.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(ThriftDynamicStruct::class, ThriftDynamicUnion::class),
>>
abstract class IThriftDynamicStructured extends IThriftDynamicComposite {
  <<__Override>>
  final public function asStructured()[]: IThriftDynamicStructured {
    return $this;
  }

  internal function __construct(
    protected ThriftStructuredTypeRef $structuredType,
  )[] {
    parent::__construct($structuredType);
  }

  /**
   * A struct field's value, or null for an unset optional field. A union
   * field must be the active one.
   */
  final public function getField(
    string $name,
  )[write_props]: ?IThriftDynamicValue {
    return $this->fieldValue($this->fieldNamed($name));
  }

  final public function getFieldById(
    int $id,
  )[write_props]: ?IThriftDynamicValue {
    return $this->fieldValue($this->fieldWithId($id));
  }

  /**
   * A struct with the field set to `$value`, or a union with it active, as
   * C++ `setField`.
   */
  final public function withField(
    string $name,
    mixed $value,
  )[write_props]: this {
    $field = $this->fieldNamed($name);
    return $this->withFieldData(
      $field,
      ThriftDynamicData::accept($field->type(), $value),
    );
  }

  final public function withFieldById(
    int $id,
    mixed $value,
  )[write_props]: this {
    $field = $this->fieldWithId($id);
    return $this->withFieldData(
      $field,
      ThriftDynamicData::accept($field->type(), $value),
    );
  }

  abstract protected function withFieldData(
    ThriftFieldDefinition $field,
    mixed $data,
  )[write_props]: this;

  /**
   * Always true for non-optional struct fields.
   */
  final public function hasField(string $name)[write_props]: bool {
    return $this->fieldIsSet($this->fieldNamed($name));
  }

  final public function hasFieldById(int $id)[write_props]: bool {
    return $this->fieldIsSet($this->fieldWithId($id));
  }

  abstract protected function fieldValue(
    ThriftFieldDefinition $field,
  )[write_props]: ?IThriftDynamicValue;

  abstract protected function fieldIsSet(
    ThriftFieldDefinition $field,
  )[write_props]: bool;

  /**
   * `$data`, stored for `$field`, as a value.
   */
  final protected static function fieldValueFromData(
    ThriftFieldDefinition $field,
    mixed $data,
  )[write_props]: IThriftDynamicValue {
    if ($data is IThriftDynamicValue) {
      return $data;
    }
    $type = $field->type();
    $class = ThriftDynamicData::primitiveClassOf($type);
    invariant($class is nonnull, 'Raw data is stored only for primitives');
    return new $class($type, $data);
  }

  final protected function fieldNamed(
    string $name,
  )[write_props]: ThriftFieldDefinition {
    $field = $this->structuredType->tryAtName($name);
    if ($field is null) {
      throw new ThriftInvalidValueException(
        "Field '".$name."' not found in ".$this->kindName(),
      );
    }
    return $field;
  }

  final protected function fieldWithId(
    int $id,
  )[write_props]: ThriftFieldDefinition {
    $field = $this->structuredType->tryAtId($id);
    if ($field is null) {
      throw new ThriftInvalidValueException(
        'Field with id '.$id.' not found in '.$this->kindName(),
      );
    }
    return $field;
  }

  private function kindName()[]: string {
    return $this is ThriftDynamicUnion ? 'union' : 'struct';
  }

  /**
   * Reads the next field's header: its definition, or null at the end of the
   * struct (`$wire_type` is `STOP`) or for an unknown field. Name-keyed
   * protocols find fields by name. A field reported without an id (always in
   * SimpleJSON, for `name` keys in JSON5) is found by name only, and a wire
   * type guessed from the JSON that C++ `isJsonTypeCompatible` accepts is
   * reported as `VOID`, so it isn't checked again.
   */
  final protected static function readFieldBegin(
    ThriftStructuredTypeRef $type,
    TProtocol $protocol,
    inout ?TType $wire_type,
  )[$protocol::CReadWriteDefault, write_props]: ?ThriftFieldDefinition {
    $name = null;
    $id = null;
    $protocol->readFieldBegin(inout $name, inout $wire_type, inout $id);
    if ($wire_type === TType::STOP) {
      return null;
    }
    if ($id is null) {
      $field = $name is null ? null : $type->tryAtName($name);
      if (
        $field is nonnull &&
        $wire_type is nonnull &&
        self::isJsonTypeCompatible($wire_type, $field->type()->wireType())
      ) {
        $wire_type = TType::VOID;
      }
      return $field;
    }
    if (!$protocol::USES_FIELD_NAMES || $name is null) {
      return $type->tryAtId($id);
    }
    $by_name = $type->tryAtName($name);
    if ($by_name is null && $type->tryAtId($id) is null) {
      return null;
    }
    if ($by_name?->id() === $id) {
      return $by_name;
    }
    // When both name and id are supplied, reject a mismatch if either
    // resolves, as the generated reader and C++ do. If neither resolves,
    // treat the field as unknown.
    throw new TProtocolException(
      'Field '.$name.' does not have id '.$id,
      TProtocolException::INVALID_DATA,
    );
  }

  final protected static function readFieldData(
    ThriftStructuredTypeRef $type,
    ThriftFieldDefinition $field,
    ?TType $wire_type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: mixed {
    $field_type = $field->type();
    $expected = $field_type->wireType();
    if (
      $wire_type is nonnull &&
      $wire_type !== TType::VOID &&
      $wire_type !== $expected
    ) {
      self::expectWireType(
        "field '".
        $field->name().
        "' on ".
        ($type->isUnion() ? 'union' : 'struct').
        " '".
        $type->uri().
        "'",
        $expected,
        $wire_type,
      );
    }
    $class = ThriftDynamicData::classOf($field_type);
    return $class::readData($field_type, $protocol);
  }

  /**
   * Whether a JSON value whose wire type was guessed from its first character
   * can be read as `$expected`, as C++ `isJsonTypeCompatible`. Strings are
   * also accepted for floating-point fields; C++
   * (`isPeekedJsonValueCompatible`) accepts only the non-finite strings `NaN`
   * and the infinities. This checks the field's outer JSON kind only, not set
   * elements or map entries, which C++ also checks.
   */
  private static function isJsonTypeCompatible(
    TType $guessed,
    TType $expected,
  )[]: bool {
    switch ($guessed) {
      case TType::VOID:
        return true;
      case TType::DOUBLE:
        return $expected === TType::DOUBLE ||
          $expected === TType::FLOAT ||
          $expected === TType::BYTE ||
          $expected === TType::I16 ||
          $expected === TType::I32 ||
          $expected === TType::I64;
      case TType::STRUCT:
        return $expected === TType::STRUCT || $expected === TType::MAP;
      case TType::LST:
        return $expected === TType::LST || $expected === TType::SET;
      case TType::STRING:
        return $expected === TType::STRING ||
          $expected === TType::DOUBLE ||
          $expected === TType::FLOAT;
      default:
        return $guessed === $expected;
    }
  }

  final protected static function writeField(
    ThriftFieldDefinition $field,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $field_type = $field->type();
    $protocol->writeFieldBegin(
      $field->name(),
      $field_type->wireType(),
      $field->id(),
    );
    $class = ThriftDynamicData::classOf($field_type);
    $class::writeData($field_type, $data, $protocol);
    $protocol->writeFieldEnd();
  }
}

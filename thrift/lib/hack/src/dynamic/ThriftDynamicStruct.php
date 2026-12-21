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

use namespace FlibSL\{C, Dict}; // @oss-enable

module thrift.dynamic;

/**
 * A struct value. Every non-optional field holds a value; optional fields
 * may be unset.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicStruct extends IThriftDynamicStructured {
  <<__Override>>
  final public function asStruct()[]: ThriftDynamicStruct {
    return $this;
  }

  /**
   * `$fields`: the set fields' stored data by id, in field order.
   */
  internal function __construct(
    ThriftStructTypeRef $structType,
    private dict<int, mixed> $fields,
  )[] {
    parent::__construct($structType);
  }

  <<__Override>>
  public function isEqualTo(IThriftDynamicValue $other)[write_props]: bool {
    if (
      !$other is ThriftDynamicStruct ||
      !$this->type->isEqualIdentityTo($other->type) ||
      C\count($this->fields) !== C\count($other->fields)
    ) {
      return false;
    }
    foreach ($this->fields as $id => $data) {
      if (
        !C\contains_key($other->fields, $id) ||
        !ThriftDynamicData::equals($data, $other->fields[$id])
      ) {
        return false;
      }
    }
    return true;
  }
  <<__Override>>
  protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    $theirs = $other->asStruct()->fields;
    foreach ($this->structuredType->fieldsInIdOrder() as $field) {
      $id = $field->id();
      $mine = $this->fields[$id] ?? null;
      $other_data = $theirs[$id] ?? null;
      $result = $mine is null || $other_data is null
        ? (int)($mine is nonnull) <=> (int)($other_data is nonnull)
        : self::compareData($mine, $other_data);
      if ($result !== 0) {
        return $result;
      }
    }
    return 0;
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    // `$fields` holds only the set fields, in field order; records list them
    // by id.
    $records = Dict\map_with_key(
      $this->fields,
      ($id, $data) ==> {
        $type = $this->fieldWithId($id)->type();
        $class = ThriftDynamicData::classOf($type);
        return $class::dataToRecord($type, $data);
      },
    );
    return facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('fieldSetDatum' => Dict\sort_by_key($records)),
    );
  }

  /**
   * A struct with optional field `$name` unset, as C++ `clearOptionalField`.
   * Other fields always hold a value.
   */
  public function withoutOptionalField(
    string $name,
  )[write_props]: ThriftDynamicStruct {
    return $this->withoutOptional($this->fieldNamed($name));
  }

  public function withoutOptionalFieldById(
    int $id,
  )[write_props]: ThriftDynamicStruct {
    return $this->withoutOptional($this->fieldWithId($id));
  }

  <<__Override>>
  protected function withFieldData(
    ThriftFieldDefinition $field,
    mixed $data,
  )[write_props]: this {
    $id = $field->id();
    if (C\contains_key($this->fields, $id)) {
      $fields = $this->fields;
      $fields[$id] = $data;
      return new self($this->structuredType->asStruct(), $fields);
    }
    // In field order, as `computeHash` requires.
    $fields = dict[];
    foreach ($this->structuredType->fields() as $defined) {
      $defined_id = $defined->id();
      if ($defined_id === $id) {
        $fields[$id] = $data;
      } else if (C\contains_key($this->fields, $defined_id)) {
        $fields[$defined_id] = $this->fields[$defined_id];
      }
    }
    return new self($this->structuredType->asStruct(), $fields);
  }

  private function withoutOptional(
    ThriftFieldDefinition $field,
  )[write_props]: ThriftDynamicStruct {
    if (
      $field->presence() !==
        facebook\thrift\type_system\PresenceQualifier::OPTIONAL
    ) {
      throw new ThriftInvalidValueException(
        "Field '".$field->name()."' is not optional and cannot be cleared",
      );
    }
    $id = $field->id();
    if (!C\contains_key($this->fields, $id)) {
      return $this;
    }
    $fields = $this->fields;
    unset($fields[$id]);
    return new self($this->structuredType->asStruct(), $fields);
  }

  <<__Override>>
  protected function fieldValue(
    ThriftFieldDefinition $field,
  )[write_props]: ?IThriftDynamicValue {
    $id = $field->id();
    return C\contains_key($this->fields, $id)
      ? self::fieldValueFromData($field, $this->fields[$id])
      : null;
  }

  <<__Override>>
  protected function fieldIsSet(
    ThriftFieldDefinition $field,
  )[write_props]: bool {
    return C\contains_key($this->fields, $field->id());
  }

  <<__Override>>
  protected function computeHash()[write_props]: int {
    // `$fields` is in field order: `ThriftDynamicValue::structDefaults`
    // builds it that way.
    $hashes = vec[];
    foreach ($this->fields as $id => $data) {
      $hashes[] = $id;
      $hashes[] = ThriftDynamicData::hash($data);
    }
    return ThriftDynamicData::hashCombine($hashes);
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $type = $this->structuredType;
    $protocol->writeStructBegin($type->uri());
    foreach (
      $protocol->writesFieldsInIdOrder()
        ? $type->fieldsInIdOrder()
        : $type->fields() as $field
    ) {
      $data = $this->fields[$field->id()] ?? null;
      if (
        $data is null ||
        (
          $field->presence() ===
            facebook\thrift\type_system\PresenceQualifier::TERSE &&
          ThriftDynamicData::isEmptyForTerseWrite($data)
        )
      ) {
        continue;
      }
      self::writeField($field, $data, $protocol);
    }
    $protocol->writeFieldStop();
    $protocol->writeStructEnd();
  }

  <<__Override>>
  internal function isEmptyForTerseWrite()[write_props]: bool {
    foreach ($this->structuredType->fields() as $field) {
      switch ($field->presence()) {
        case facebook\thrift\type_system\PresenceQualifier::OPTIONAL:
          if (C\contains_key($this->fields, $field->id())) {
            return false;
          }
          break;
        case facebook\thrift\type_system\PresenceQualifier::TERSE:
          if (
            !ThriftDynamicData::isEmptyForTerseWrite(
              $this->fields[$field->id()],
            )
          ) {
            return false;
          }
          break;
        default:
          return false;
      }
    }
    return true;
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: ThriftDynamicStruct {
    $type = $type->asStruct();
    $fields = dict[];
    $name = null;
    $protocol->readStructBegin(inout $name);
    $wire_type = null;
    while (true) {
      $field = self::readFieldBegin($type, $protocol, inout $wire_type);
      if ($field is nonnull) {
        $fields[$field->id()] =
          self::readFieldData($type, $field, $wire_type, $protocol);
      } else if ($wire_type === TType::STOP) {
        break;
      } else {
        $protocol->skip($wire_type ?? TType::VOID);
      }
      $protocol->readFieldEnd();
    }
    $protocol->readStructEnd();
    return new self($type, ThriftDynamicValue::structDefaults($type, $fields));
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[write_props]: ThriftDynamicStruct {
    $type = $type->asStruct();
    return new self($type, ThriftDynamicValue::structDefaults($type));
  }

  /**
   * Ids the struct doesn't define are skipped, as in C++ `fromRecord` for
   * structs (`Struct.h`). Unlike C++, a field the record supplies doesn't
   * build its custom default, so a custom default that doesn't fit its field
   * throws only when the record leaves that field out.
   */
  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: ThriftDynamicStruct {
    $type = $type->asStruct();
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum,
    );
    $records = $record->getx_fieldSetDatum();
    $supplied = dict[];
    foreach ($type->fields() as $field) {
      $field_record = $records[$field->id()] ?? null;
      if ($field_record is nonnull) {
        $field_type = $field->type();
        $class = ThriftDynamicData::classOf($field_type);
        $supplied[$field->id()] =
          $class::dataFromRecord($field_type, $field_record);
      }
    }
    return
      new self($type, ThriftDynamicValue::structDefaults($type, $supplied));
  }

}

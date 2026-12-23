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
 * A union value: empty, or one active field.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicUnion extends IThriftDynamicStructured {
  <<__Override>>
  final public function asUnion()[]: ThriftDynamicUnion {
    return $this;
  }

  /**
   * `$active`: the active field's id and stored data, or null when empty.
   */
  internal function __construct(
    private ThriftUnionTypeRef $unionType,
    private ?(int, mixed) $active,
  )[] {
    parent::__construct($unionType);
  }

  public function isEmpty()[]: bool {
    return $this->active is null;
  }

  /**
   * The active field, or null when empty.
   */
  public function activeField()[write_props]: ?ThriftFieldDefinition {
    $active = $this->active;
    return $active is null ? null : $this->unionType->atId($active[0]);
  }

  <<__Override>>
  public function isEqualTo(IThriftDynamicValue $other)[write_props]: bool {
    if (
      !$other is ThriftDynamicUnion ||
      !$this->type->isEqualIdentityTo($other->type)
    ) {
      return false;
    }
    $mine = $this->active;
    $theirs = $other->active;
    if ($mine is null || $theirs is null) {
      return $mine is null && $theirs is null;
    }
    return $mine[0] === $theirs[0] &&
      ThriftDynamicData::equals($mine[1], $theirs[1]);
  }
  <<__Override>>
  protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    $mine = $this->active;
    $theirs = $other->asUnion()->active;
    if ($mine is null || $theirs is null) {
      return (int)($mine is nonnull) <=> (int)($theirs is nonnull);
    }
    if ($mine[0] !== $theirs[0]) {
      // Fields compare in id order and every field before the active one is
      // unset, so the larger active field id orders first.
      return $theirs[0] <=> $mine[0];
    }
    return self::compareData($mine[1], $theirs[1]);
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $active = $this->active;
    if ($active is null) {
      return facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('fieldSetDatum' => dict[]),
      );
    }
    $type = $this->unionType->atId($active[0])->type();
    $class = ThriftDynamicData::classOf($type);
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'fieldSetDatum' =>
        dict[$active[0] => $class::dataToRecord($type, $active[1])],
    ));
  }

  /**
   * An empty union of this union's type, as C++ `Union::clear` leaves it.
   */
  public function withoutActiveField()[]: ThriftDynamicUnion {
    return $this->active is null ? $this : new self($this->unionType, null);
  }

  <<__Override>>
  protected function withFieldData(
    ThriftFieldDefinition $field,
    mixed $data,
  )[]: this {
    return new self($this->unionType, tuple($field->id(), $data));
  }

  <<__Override>>
  protected function fieldValue(
    ThriftFieldDefinition $field,
  )[write_props]: ?IThriftDynamicValue {
    $active = $this->active;
    if ($active is null || $active[0] !== $field->id()) {
      throw new ThriftInvalidValueException(
        "Field '".$field->name()."' is not the active field in union",
      );
    }
    return self::fieldValueFromData($field, $active[1]);
  }

  <<__Override>>
  protected function fieldIsSet(
    ThriftFieldDefinition $field,
  )[write_props]: bool {
    $active = $this->active;
    return $active is nonnull && $active[0] === $field->id();
  }

  <<__Override>>
  protected function computeHash()[write_props]: int {
    $active = $this->active;
    return $active is null
      ? ThriftDynamicData::hashCombine(vec[])
      : ThriftDynamicData::hashCombine(
          vec[$active[0], ThriftDynamicData::hash($active[1])],
        );
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeUnionBegin($this->unionType->uri());
    $active = $this->active;
    if ($active is nonnull) {
      self::writeField(
        $this->unionType->atId($active[0]),
        $active[1],
        $protocol,
      );
    }
    $protocol->writeFieldStop();
    $protocol->writeStructEnd();
  }

  <<__Override>>
  internal function isEmptyForTerseWrite()[]: bool {
    return $this->active is null;
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: ThriftDynamicUnion {
    $type = $type->asUnion();
    $name = null;
    $protocol->readUnionBegin(inout $name);
    $wire_type = null;
    $field = self::readFieldBegin($type, $protocol, inout $wire_type);
    if ($wire_type === TType::STOP) {
      $protocol->readStructEnd();
      return new self($type, null);
    }
    $active = null;
    if ($field is nonnull) {
      $active = tuple(
        $field->id(),
        self::readFieldData($type, $field, $wire_type, $protocol),
      );
    } else {
      $protocol->skip($wire_type ?? TType::VOID);
    }
    $protocol->readFieldEnd();
    // A second field throws even when the first was unknown and skipped, as
    // in C++.
    self::readFieldBegin($type, $protocol, inout $wire_type);
    if ($wire_type !== TType::STOP) {
      throw new TProtocolException(
        'missing stop marker to terminate a union',
        TProtocolException::INVALID_DATA,
      );
    }
    $protocol->readStructEnd();
    return new self($type, $active);
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[]: ThriftDynamicUnion {
    return new self($type->asUnion(), null);
  }

  /**
   * Unlike a struct, an id the union doesn't define is rejected, equivalent
   * to C++ `fromRecord` for unions (`Union.h`).
   */
  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: ThriftDynamicUnion {
    $type = $type->asUnion();
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::fieldSetDatum,
    );
    $records = $record->getx_fieldSetDatum();
    if (C\is_empty($records)) {
      return new self($type, null);
    }
    if (C\count($records) > 1) {
      throw new ThriftInvalidValueException(
        'Union cannot have more than one active field in record',
      );
    }
    $id = C\first_keyx($records);
    $field = $type->tryAtId($id);
    if ($field is null) {
      throw new ThriftInvalidValueException(
        'Unknown field id '.$id.' in union record',
      );
    }
    $field_type = $field->type();
    $class = ThriftDynamicData::classOf($field_type);
    return new self(
      $type,
      tuple($id, $class::dataFromRecord($field_type, $records[$id])),
    );
  }

}

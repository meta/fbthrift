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

use namespace FlibSL\{C, Vec}; // @oss-enable

module thrift.dynamic;

/**
 * A set value. Holds each element once and keeps insertion order. Elements
 * given to lookups are values of the element type or, for a primitive type,
 * raw Hack data. Integer, enum, string and binary elements are stored in a
 * native keyset; others are found by hash and equality, so `-0.0` and `0.0`
 * are the same element and NaN is kept but never found, as in C++.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(ThriftDynamicNativeSet::class, ThriftDynamicHashedSet::class),
>>
abstract class IThriftDynamicSet
  extends IThriftDynamicComposite
  implements Countable {
  <<__Override>>
  final public function asSet()[]: IThriftDynamicSet {
    return $this;
  }

  internal function __construct(private ThriftSetTypeRef $setType)[] {
    parent::__construct($setType);
  }

  abstract public function count()[]: int;

  abstract public function contains(mixed $element)[write_props]: bool;

  /**
   * The stored element equal to `$element`, or null. It differs from
   * `$element` where equality isn't identity, as `0.0` and `-0.0`.
   */
  abstract public function find(
    mixed $element,
  )[write_props]: ?IThriftDynamicValue;

  /**
   * Elements in insertion order.
   */
  abstract public function elements()[write_props]: vec<IThriftDynamicValue>;

  /**
   * The stored elements, in insertion order.
   */
  abstract internal function data()[]: vec<mixed>;

  /**
   * Whether the set has stored element data `$element`.
   */
  abstract internal function containsData(mixed $element)[write_props]: bool;

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    if (
      !$other is IThriftDynamicSet ||
      !$this->type()->isEqualIdentityTo($other->type()) ||
      $this->count() !== $other->count()
    ) {
      return false;
    }
    foreach ($this->data() as $element) {
      if (!$other->containsData($element)) {
        return false;
      }
    }
    return true;
  }

  <<__Override>>
  final public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $type = $this->setType->elementType();
    $class = ThriftDynamicData::classOf($type);
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'setDatum' =>
        Vec\map($this->data(), $data ==> $class::dataToRecord($type, $data)),
    ));
  }

  final protected function setType()[]: ThriftSetTypeRef {
    return $this->setType;
  }

  final protected function acceptElement(mixed $element)[write_props]: mixed {
    return ThriftDynamicData::accept($this->setType->elementType(), $element);
  }

  <<__Override>>
  final protected function computeHash()[write_props]: int {
    // Sorted, so the order elements were added in doesn't change the hash.
    return ThriftDynamicData::hashCombine(Vec\sort(
      Vec\map($this->data(), $element ==> ThriftDynamicData::hash($element)),
    ));
  }

  <<__Override>>
  final public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    ThriftDynamicData::expectInsertionOrder($protocol);
    $element_type = $this->setType->elementType();
    $elements = $this->data();
    $protocol->writeSetBegin(
      ThriftDynamicData::wireType($element_type),
      C\count($elements),
    );
    $class = ThriftDynamicData::classOf($element_type);
    foreach ($elements as $element) {
      $class::writeData($element_type, $element, $protocol);
    }
    $protocol->writeSetEnd();
  }

  <<__Override>>
  final internal function isEmptyForTerseWrite()[]: bool {
    return $this->count() === 0;
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: IThriftDynamicSet {
    $type = $type as ThriftSetTypeRef;
    $element_type = $type->elementType();
    $wire_type = null;
    $size = null;
    $protocol->readSetBegin(inout $wire_type, inout $size);
    ThriftDynamicData::expectElementWireType(
      'set element',
      $element_type,
      $wire_type,
      $size,
    );
    $class = ThriftDynamicData::classOf($element_type);
    $builder = new ThriftDynamicSetBuilder($type);
    for (
      $i = 0;
      $size is null ? $protocol->readSetHasNext() : $i < $size;
      $i++
    ) {
      $builder->addData($class::readData($element_type, $protocol));
    }
    $protocol->readSetEnd();
    return $builder->build();
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicSet {
    return (new ThriftDynamicSetBuilder($type as ThriftSetTypeRef))->build();
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: IThriftDynamicSet {
    $type = $type as ThriftSetTypeRef;
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::setDatum,
    );
    $element_type = $type->elementType();
    $builder = new ThriftDynamicSetBuilder($type);
    foreach ($record->getx_setDatum() as $element) {
      $builder->addData(ThriftDynamicData::fromRecord($element_type, $element));
    }
    return $builder->build();
  }
}

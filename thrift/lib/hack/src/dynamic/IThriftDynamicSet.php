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
 * A set value. Holds each element once and keeps insertion order. Integer,
 * enum, string and binary elements are stored in a native keyset; others are
 * found by hash and equality, so `-0.0` and `0.0` are the same element and
 * NaN is kept but never found, as in C++.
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

  abstract public function contains(
    IThriftDynamicValue $element,
  )[write_props]: bool;

  /**
   * The stored element equal to `$element`, or null. It differs from
   * `$element` where equality isn't identity, as `0.0` and `-0.0`.
   */
  abstract public function find(
    IThriftDynamicValue $element,
  )[write_props]: ?IThriftDynamicValue;

  /**
   * Elements in insertion order.
   */
  abstract public function elements()[write_props]: vec<IThriftDynamicValue>;

  final protected function setType()[]: ThriftSetTypeRef {
    return $this->setType;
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

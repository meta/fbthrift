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

  protected ThriftSetTypeRef $setType;

  internal function __construct(ThriftTypeRef $type)[write_props] {
    parent::__construct($type);
    $this->setType = ThriftOpaqueAliasTypeRef::resolve($type)->asSet();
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

  /**
   * A set with `$element` added at the end, or this set when it already has
   * it, as C++ `insert`.
   */
  final public function withInserted(
    IThriftDynamicValue $element,
  )[write_props]: IThriftDynamicSet {
    if ($this->contains($element)) {
      return $this;
    }
    return ThriftDynamicSetBuilder::from($this)->add($element)->build();
  }

  /**
   * A set without `$element`, keeping the order of the rest, as C++ `erase`.
   */
  final public function withoutElement(
    IThriftDynamicValue $element,
  )[write_props]: IThriftDynamicSet {
    $found = $this->find($element);
    if ($found is null) {
      return $this;
    }
    return ThriftDynamicSetBuilder::from($this)->remove($found)->build();
  }

  /**
   * The stored elements sorted by `compareTo`.
   */
  abstract internal function sortedData()[write_props]: vec<mixed>;

  <<__Override>>
  final protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    return self::compareSequences(
      $this->sortedData(),
      $other->asSet()->sortedData(),
    );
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
    $builder = new ThriftDynamicSetBuilder($type);
    $element_type = $builder->elementType;
    $wire_type = null;
    $size = null;
    $protocol->readSetBegin(inout $wire_type, inout $size);
    if ($size is nonnull && $size > 0) {
      self::expectWireType(
        'set element',
        $element_type->wireType(),
        $wire_type,
      );
    }
    $class = ThriftDynamicData::classOf($element_type);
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
    return (new ThriftDynamicSetBuilder($type))->build();
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: IThriftDynamicSet {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::setDatum,
    );
    $builder = new ThriftDynamicSetBuilder($type);
    $element_type = $builder->elementType;
    $class = ThriftDynamicData::classOf($element_type);
    foreach ($record->getx_setDatum() as $element) {
      $builder->addData($class::dataFromRecord($element_type, $element));
    }
    return $builder->build();
  }
}

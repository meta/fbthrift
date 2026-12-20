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
 * A list value. Primitive elements are stored as raw data, others as values.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(
    ThriftDynamicListOfPrimitives::class,
    ThriftDynamicListOfComposites::class,
  ),
>>
abstract class ThriftDynamicList
  extends IThriftDynamicComposite
  implements Countable {
  <<__Override>>
  final public function asList()[]: ThriftDynamicList {
    return $this;
  }

  internal function __construct(private ThriftListTypeRef $listType)[] {
    parent::__construct($listType);
  }

  /**
   * A list of `$type` with `$elements`: stored data, as
   * `ThriftDynamicData::accept` gives it.
   */
  internal static function fromData(
    ThriftListTypeRef $type,
    vec<mixed> $elements,
  )[]: ThriftDynamicList {
    $class = ThriftDynamicData::primitiveClassOf($type->elementType());
    if ($class is nonnull) {
      return new ThriftDynamicListOfPrimitives($type, $class, $elements);
    }
    $values = vec[];
    foreach ($elements as $element) {
      invariant(
        $element is IThriftDynamicValue,
        'Composite elements are stored as values',
      );
      $values[] = $element;
    }
    return new ThriftDynamicListOfComposites($type, $values);
  }

  final public function count()[]: int {
    return C\count($this->data());
  }

  /**
   * The element at `$index`, or null when out of range.
   */
  abstract public function get(int $index)[write_props]: ?IThriftDynamicValue;

  abstract public function elements()[write_props]: vec<IThriftDynamicValue>;

  /**
   * The stored elements, in order.
   */
  abstract internal function data()[]: vec<mixed>;

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    if (
      !$other is ThriftDynamicList ||
      !$this->type()->isEqualIdentityTo($other->type())
    ) {
      return false;
    }
    $mine = $this->data();
    $theirs = $other->data();
    if (C\count($mine) !== C\count($theirs)) {
      return false;
    }
    foreach ($mine as $i => $element) {
      if (!ThriftDynamicData::equals($element, $theirs[$i])) {
        return false;
      }
    }
    return true;
  }

  final protected function listType()[]: ThriftListTypeRef {
    return $this->listType;
  }

  <<__Override>>
  final protected function computeHash()[write_props]: int {
    return ThriftDynamicData::hashCombine(
      Vec\map($this->data(), $element ==> ThriftDynamicData::hash($element)),
    );
  }

  <<__Override>>
  final internal function isEmptyForTerseWrite()[]: bool {
    return C\is_empty($this->data());
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: ThriftDynamicList {
    $type = $type as ThriftListTypeRef;
    $element_type = $type->elementType();
    $wire_type = null;
    $size = null;
    $protocol->readListBegin(inout $wire_type, inout $size);
    ThriftDynamicData::expectElementWireType(
      'list element',
      $element_type,
      $wire_type,
      $size,
    );
    $class = ThriftDynamicData::classOf($element_type);
    $elements = vec[];
    for (
      $i = 0;
      $size is null ? $protocol->readListHasNext() : $i < $size;
      $i++
    ) {
      $elements[] = $class::readData($element_type, $protocol);
    }
    $protocol->readListEnd();
    return self::fromData($type, $elements);
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[]: ThriftDynamicList {
    return self::fromData($type as ThriftListTypeRef, vec[]);
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: ThriftDynamicList {
    $type = $type as ThriftListTypeRef;
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::listDatum,
    );
    $element_type = $type->elementType();
    return self::fromData(
      $type,
      Vec\map(
        $record->getx_listDatum(),
        $element ==> ThriftDynamicData::fromRecord($element_type, $element),
      ),
    );
  }

}

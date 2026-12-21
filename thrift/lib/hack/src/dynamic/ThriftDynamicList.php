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

  protected ThriftListTypeRef $listType;

  internal function __construct(ThriftTypeRef $type)[write_props] {
    parent::__construct($type);
    $this->listType = ThriftOpaqueAliasTypeRef::resolve($type)->asList();
  }

  /**
   * A list of `$type`, a list type or an alias of one, with `$elements`:
   * stored data, as `ThriftDynamicData::accept` gives it.
   */
  internal static function fromData(
    ThriftTypeRef $type,
    vec<mixed> $elements,
  )[write_props]: ThriftDynamicList {
    $class = ThriftDynamicData::primitiveClassOf(
      ThriftOpaqueAliasTypeRef::resolve($type)->asList()->elementType(),
    );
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
  final protected function compareToSameType(
    IThriftDynamicValue $other,
  )[write_props]: int {
    return self::compareSequences($this->data(), $other->asList()->data());
  }

  <<__Override>>
  final public function isEqualTo(
    IThriftDynamicValue $other,
  )[write_props]: bool {
    if (
      !$other is ThriftDynamicList ||
      !$this->type->isEqualIdentityTo($other->type)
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
    $element_type =
      ThriftOpaqueAliasTypeRef::resolve($type)->asList()->elementType();
    $wire_type = null;
    $size = null;
    $protocol->readListBegin(inout $wire_type, inout $size);
    if ($size is nonnull && $size > 0) {
      self::expectWireType(
        'list element',
        $element_type->wireType(),
        $wire_type,
      );
    }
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
  )[write_props]: ThriftDynamicList {
    return self::fromData($type, vec[]);
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[write_props]: ThriftDynamicList {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::listDatum,
    );
    $element_type =
      ThriftOpaqueAliasTypeRef::resolve($type)->asList()->elementType();
    $class = ThriftDynamicData::classOf($element_type);
    return self::fromData(
      $type,
      Vec\map(
        $record->getx_listDatum(),
        $element ==> $class::dataFromRecord($element_type, $element),
      ),
    );
  }

}

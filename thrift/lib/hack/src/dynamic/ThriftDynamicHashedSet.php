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
 * A set of bools, floats, doubles or composites: the elements as values by
 * position, and the positions of each element hash.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicHashedSet extends IThriftDynamicSet {

  public function __construct(
    ThriftTypeRef $type,
    private vec<IThriftDynamicValue> $elements,
    private dict<int, vec<int>> $buckets,
  )[write_props] {
    parent::__construct($type);
  }

  internal function storedElements()[]: vec<IThriftDynamicValue> {
    return $this->elements;
  }

  internal function storedBuckets()[]: dict<int, vec<int>> {
    return $this->buckets;
  }

  <<__Override>>
  public function count()[]: int {
    return C\count($this->elements);
  }

  <<__Override>>
  public function contains(IThriftDynamicValue $element)[write_props]: bool {
    return $this->positionOf($element) is nonnull;
  }

  <<__Override>>
  public function find(
    IThriftDynamicValue $element,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($element);
    return $position is null ? null : $this->elements[$position];
  }

  <<__Override>>
  public function isEqualTo(IThriftDynamicValue $other)[write_props]: bool {
    if (
      !$other is ThriftDynamicHashedSet ||
      !$this->type->isEqualIdentityTo($other->type) ||
      C\count($this->elements) !== C\count($other->elements)
    ) {
      return false;
    }
    foreach ($this->elements as $element) {
      if ($other->positionOf($element) is null) {
        return false;
      }
    }
    return true;
  }

  <<__Override>>
  protected function computeHash()[write_props]: int {
    // Sorted, so the order elements were added in doesn't change the hash.
    $hashes = vec[];
    foreach ($this->elements as $element) {
      $hashes[] = $element->hash();
    }
    return ThriftDynamicData::hashCombine(Vec\sort($hashes));
  }

  <<__Override>>
  public function elements()[write_props]: vec<IThriftDynamicValue> {
    return $this->elements;
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'setDatum' => Vec\map($this->elements, $element ==> $element->toRecord()),
    ));
  }

  <<__Override>>
  internal function sortedData()[write_props]: vec<IThriftDynamicValue> {
    return Vec\map(
      self::sortedPositions($this->elements),
      $position ==> $this->elements[$position],
    );
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeSetBegin(
      $this->setType->elementType()->wireType(),
      C\count($this->elements),
    );
    foreach (
      $protocol->writesKeysInStableOrder()
        ? $this->sortedData()
        : $this->elements as $element
    ) {
      $element->writeTo($protocol);
    }
    $protocol->writeSetEnd();
  }

  private function positionOf(IThriftDynamicValue $element)[write_props]: ?int {
    return ThriftDynamicData::positionOf(
      $this->elements,
      $this->buckets[$element->hash()] ?? vec[],
      $element,
    );
  }
}

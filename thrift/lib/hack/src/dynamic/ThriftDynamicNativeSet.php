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
 * A set of integers, enums, strings or binaries: a native keyset.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicNativeSet extends IThriftDynamicSet {

  public function __construct(
    ThriftTypeRef $type,
    private class<ThriftDynamicPrimitive<mixed>> $elementClass,
    private keyset<arraykey> $elements,
  )[write_props] {
    parent::__construct($type);
  }

  internal function storedElements()[]: keyset<arraykey> {
    return $this->elements;
  }

  <<__Override>>
  public function count()[]: int {
    return C\count($this->elements);
  }

  <<__Override>>
  public function contains(IThriftDynamicValue $element)[write_props]: bool {
    return C\contains_key(
      $this->elements,
      ThriftDynamicData::accept($this->setType->elementType(), $element)
        as arraykey,
    );
  }

  <<__Override>>
  public function find(
    IThriftDynamicValue $element,
  )[write_props]: ?IThriftDynamicValue {
    return $this->contains($element) ? $element : null;
  }

  <<__Override>>
  public function isEqualTo(IThriftDynamicValue $other)[write_props]: bool {
    if (
      !$other is ThriftDynamicNativeSet ||
      !$this->type->isEqualIdentityTo($other->type) ||
      C\count($this->elements) !== C\count($other->elements)
    ) {
      return false;
    }
    foreach ($this->elements as $element) {
      if (!C\contains_key($other->elements, $element)) {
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
      $hashes[] = ThriftDynamicData::hash($element);
    }
    return ThriftDynamicData::hashCombine(Vec\sort($hashes));
  }

  <<__Override>>
  public function elements()[write_props]: vec<IThriftDynamicValue> {
    $type = $this->setType->elementType();
    $class = $this->elementClass;
    $elements = vec[];
    foreach ($this->elements as $element) {
      $elements[] = new $class($type, $element);
    }
    return $elements;
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $type = $this->setType->elementType();
    $class = $this->elementClass;
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'setDatum' => Vec\map(
        $this->elements,
        $element ==> $class::dataToRecord($type, $element),
      ),
    ));
  }

  <<__Override>>
  internal function sortedData()[write_props]: vec<arraykey> {
    return
      Vec\sort(vec($this->elements), ($a, $b) ==> self::compareData($a, $b));
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $type = $this->setType->elementType();
    $protocol->writeSetBegin($type->wireType(), C\count($this->elements));
    $class = $this->elementClass;
    foreach (
      $protocol->writesKeysInStableOrder()
        ? $this->sortedData()
        : $this->elements as $element
    ) {
      $class::writeData($type, $element, $protocol);
    }
    $protocol->writeSetEnd();
  }
}

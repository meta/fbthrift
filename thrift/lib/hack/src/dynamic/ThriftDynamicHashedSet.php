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
 * A set of bools, floats, doubles or composites: element data by position,
 * and the positions of each element hash.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicHashedSet extends IThriftDynamicSet {

  public function __construct(
    ThriftSetTypeRef $set_type,
    private vec<mixed> $elements,
    private dict<int, vec<int>> $buckets,
  )[] {
    parent::__construct($set_type);
  }

  <<__Override>>
  public function count()[]: int {
    return C\count($this->elements);
  }

  <<__Override>>
  public function contains(IThriftDynamicValue $element)[write_props]: bool {
    return $this->positionOf($this->acceptElement($element)) is nonnull;
  }

  <<__Override>>
  public function find(
    IThriftDynamicValue $element,
  )[write_props]: ?IThriftDynamicValue {
    $position = $this->positionOf($this->acceptElement($element));
    return $position is null
      ? null
      : ThriftDynamicData::wrap(
          $this->setType()->elementType(),
          $this->elements[$position],
        );
  }

  <<__Override>>
  internal function data()[]: vec<mixed> {
    return $this->elements;
  }

  <<__Override>>
  internal function containsData(dynamic $element)[write_props]: bool {
    return $this->positionOf($element) is nonnull;
  }

  <<__Override>>
  public function elements()[write_props]: vec<IThriftDynamicValue> {
    $type = $this->setType()->elementType();
    return Vec\map(
      $this->elements,
      $element ==> ThriftDynamicData::wrap($type, $element),
    );
  }

  private function positionOf(mixed $element)[write_props]: ?int {
    return ThriftDynamicData::positionOf(
      $this->elements,
      $this->buckets[ThriftDynamicData::hash($element)] ?? vec[],
      $element,
    );
  }
}

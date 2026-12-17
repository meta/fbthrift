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

/** A list value.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicList
  extends IThriftDynamicComposite
  implements Countable {
  <<__Override>>
  public function asList()[]: ThriftDynamicList {
    return $this;
  }

  /**
   * `$elements`: stored data, as `ThriftDynamicData::accept` gives it.
   */
  internal function __construct(
    private ThriftListTypeRef $listType,
    private vec<mixed> $elements,
  )[] {
    parent::__construct($listType);
  }

  public function count()[]: int {
    return C\count($this->elements);
  }

  /**
   * The element at `$index`, or null when out of range.
   */
  public function get(int $index)[write_props]: ?IThriftDynamicValue {
    return C\contains_key($this->elements, $index)
      ? ThriftDynamicData::wrap(
          $this->listType->elementType(),
          $this->elements[$index],
        )
      : null;
  }

  public function elements()[write_props]: vec<IThriftDynamicValue> {
    $type = $this->listType->elementType();
    return Vec\map(
      $this->elements,
      $element ==> ThriftDynamicData::wrap($type, $element),
    );
  }

  <<__Override>>
  public function isEqualTo(IThriftDynamicValue $other)[write_props]: bool {
    if (
      !$other is ThriftDynamicList ||
      !$this->type()->isEqualIdentityTo($other->type()) ||
      C\count($this->elements) !== C\count($other->elements)
    ) {
      return false;
    }
    foreach ($this->elements as $i => $element) {
      if (!ThriftDynamicData::equals($element, $other->elements[$i])) {
        return false;
      }
    }
    return true;
  }

  <<__Override>>
  protected function computeHash()[write_props]: int {
    return ThriftDynamicData::hashCombine(
      Vec\map($this->elements, $element ==> ThriftDynamicData::hash($element)),
    );
  }

  <<__Override>>
  internal static function defaultData(
    ThriftTypeRef $type,
  )[]: ThriftDynamicList {
    return new self($type as ThriftListTypeRef, vec[]);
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
    return new self(
      $type,
      Vec\map(
        $record->getx_listDatum(),
        $element ==> ThriftDynamicData::fromRecord($element_type, $element),
      ),
    );
  }

}

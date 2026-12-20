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
 * A list of lists, sets, maps, structs or unions: the elements as values.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicListOfComposites extends ThriftDynamicList {

  public function __construct(
    ThriftListTypeRef $list_type,
    private vec<IThriftDynamicValue> $elements,
  )[] {
    parent::__construct($list_type);
  }

  <<__Override>>
  public function get(int $index)[write_props]: ?IThriftDynamicValue {
    return $this->elements[$index] ?? null;
  }

  <<__Override>>
  public function elements()[write_props]: vec<IThriftDynamicValue> {
    return $this->elements;
  }

  <<__Override>>
  internal function data()[]: vec<mixed> {
    return $this->elements;
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'listDatum' =>
        Vec\map($this->elements, $element ==> $element->toRecord()),
    ));
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeListBegin(
      ThriftDynamicData::wireType($this->listType()->elementType()),
      C\count($this->elements),
    );
    foreach ($this->elements as $element) {
      $element->writeTo($protocol);
    }
    $protocol->writeListEnd();
  }
}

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
 * A list of bools, integers, enums, floats, strings or binaries: the elements
 * as raw data, and their value class.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicListOfPrimitives extends ThriftDynamicList {

  public function __construct(
    ThriftListTypeRef $list_type,
    private class<ThriftDynamicPrimitive<mixed>> $elementClass,
    private vec<mixed> $elements,
  )[] {
    parent::__construct($list_type);
  }

  <<__Override>>
  public function get(int $index)[write_props]: ?IThriftDynamicValue {
    if (!C\contains_key($this->elements, $index)) {
      return null;
    }
    $class = $this->elementClass;
    return
      new $class($this->listType()->elementType(), $this->elements[$index]);
  }

  <<__Override>>
  public function elements()[write_props]: vec<IThriftDynamicValue> {
    $type = $this->listType()->elementType();
    $class = $this->elementClass;
    $elements = vec[];
    foreach ($this->elements as $element) {
      $elements[] = new $class($type, $element);
    }
    return $elements;
  }

  <<__Override>>
  internal function data()[]: vec<mixed> {
    return $this->elements;
  }

  <<__Override>>
  public function toRecord(
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    $type = $this->listType()->elementType();
    $class = $this->elementClass;
    return facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'listDatum' => Vec\map(
        $this->elements,
        $element ==> $class::dataToRecord($type, $element),
      ),
    ));
  }

  <<__Override>>
  public function writeTo(
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $type = $this->listType()->elementType();
    $protocol->writeListBegin(
      ThriftDynamicData::wireType($type),
      C\count($this->elements),
    );
    $class = $this->elementClass;
    foreach ($this->elements as $element) {
      $class::writeData($type, $element, $protocol);
    }
    $protocol->writeListEnd();
  }
}

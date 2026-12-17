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
    ThriftSetTypeRef $set_type,
    private keyset<arraykey> $elements,
  )[] {
    parent::__construct($set_type);
  }

  <<__Override>>
  public function count()[]: int {
    return C\count($this->elements);
  }

  <<__Override>>
  public function contains(mixed $element)[write_props]: bool {
    return C\contains_key(
      $this->elements,
      $this->acceptElement($element) as arraykey,
    );
  }

  <<__Override>>
  public function find(mixed $element)[write_props]: ?IThriftDynamicValue {
    return $this->contains($element)
      ? ThriftDynamicData::wrap(
          $this->setType()->elementType(),
          $this->acceptElement($element),
        )
      : null;
  }

  <<__Override>>
  internal function data()[]: vec<mixed> {
    return vec($this->elements);
  }

  <<__Override>>
  internal function containsData(mixed $element)[write_props]: bool {
    return C\contains_key($this->elements, $element as arraykey);
  }

  <<__Override>>
  public function elements()[write_props]: vec<IThriftDynamicValue> {
    $type = $this->setType()->elementType();
    return Vec\map(
      $this->elements,
      $element ==> ThriftDynamicData::wrap($type, $element),
    );
  }

}

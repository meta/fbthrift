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

use namespace FlibSL\C; // @oss-enable

module thrift.dynamic;

/**
 * Builds a set one element at a time without copying it, for building a set
 * of many elements; `build()` gives the immutable set. A repeated element is
 * dropped, keeping the first.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicSetBuilder {

  private bool $native;
  private keyset<arraykey> $keys = keyset[];
  private vec<mixed> $elements = vec[];
  private dict<int, vec<int>> $buckets = dict[];

  public function __construct(private ThriftSetTypeRef $type)[write_props] {
    $this->native = ThriftDynamicData::isNativeKey($type->elementType());
  }

  /**
   * `$element`: a value of the element type or, for a primitive type, raw
   * Hack data.
   */
  public function add(mixed $element)[write_props]: this {
    return $this->addData(
      ThriftDynamicData::accept($this->type->elementType(), $element),
    );
  }

  /**
   * `$element`: stored data, as `ThriftDynamicData::accept` gives it.
   */
  internal function addData(mixed $element)[write_props]: this {
    if ($this->native) {
      $this->keys[] = $element as arraykey;
      return $this;
    }
    $hash = ThriftDynamicData::hash($element);
    if (
      ThriftDynamicData::positionOf(
        $this->elements,
        $this->buckets[$hash] ?? vec[],
        $element,
      ) is nonnull
    ) {
      return $this;
    }
    $this->buckets[$hash] ??= vec[];
    $this->buckets[$hash][] = C\count($this->elements);
    $this->elements[] = $element;
    return $this;
  }

  public function build()[]: IThriftDynamicSet {
    return $this->native
      ? new ThriftDynamicNativeSet($this->type, $this->keys)
      : new ThriftDynamicHashedSet(
          $this->type,
          $this->elements,
          $this->buckets,
        );
  }
}

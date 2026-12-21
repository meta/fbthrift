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

  private ?class<ThriftDynamicPrimitive<mixed>> $nativeClass;
  private ?class<ThriftDynamicPrimitive<mixed>> $elementClass;
  private keyset<arraykey> $keys = keyset[];
  private vec<IThriftDynamicValue> $elements = vec[];
  private dict<int, vec<int>> $buckets = dict[];

  internal ThriftTypeRef $elementType;

  /**
   * `$type`: a set type, or an opaque alias of one.
   */
  public function __construct(private ThriftTypeRef $type)[write_props] {
    $element_type =
      ThriftOpaqueAliasTypeRef::resolve($type)->asSet()->elementType();
    $this->elementType = $element_type;
    $class = ThriftDynamicData::primitiveClassOf($element_type);
    $this->nativeClass =
      $class is nonnull && $class::NATIVE_KEY ? $class : null;
    $this->elementClass = $class;
  }

  /**
   * `$element`: a value of the element type or, for a primitive type, raw
   * Hack data.
   */
  public function add(mixed $element)[write_props]: this {
    return
      $this->addData(ThriftDynamicData::accept($this->elementType, $element));
  }

  /**
   * A builder holding `$set`'s storage. Hack copies it on the first change,
   * so an update through the builder copies it once and touches one element.
   */
  internal static function from(
    IThriftDynamicSet $set,
  )[write_props]: ThriftDynamicSetBuilder {
    $builder = new self($set->type());
    if ($set is ThriftDynamicNativeSet) {
      $builder->keys = $set->storedElements();
    } else {
      $set = $set as ThriftDynamicHashedSet;
      $builder->elements = $set->storedElements();
      $builder->buckets = $set->storedBuckets();
    }
    return $builder;
  }

  /**
   * `$element`: stored data, as `ThriftDynamicData::accept` gives it.
   */
  internal function addData(mixed $element)[write_props]: this {
    if ($this->nativeClass is nonnull) {
      $this->keys[] = $element as arraykey;
      return $this;
    }
    if (!$element is IThriftDynamicValue) {
      $class = $this->elementClass;
      invariant($class is nonnull, 'Raw data is stored only for primitives');
      $element = new $class($this->elementType, $element);
    }
    $hash = $element->hash();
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

  /**
   * Removes `$element`, keeping the order of the rest.
   */
  internal function remove(IThriftDynamicValue $element)[write_props]: this {
    if ($this->nativeClass is nonnull) {
      unset(
        $this->keys[
          ThriftDynamicData::accept($this->elementType, $element) as arraykey
        ]
      );
      return $this;
    }
    $at = ThriftDynamicData::positionOf(
      $this->elements,
      $this->buckets[$element->hash()] ?? vec[],
      $element,
    );
    if ($at is null) {
      return $this;
    }
    $this->elements = ThriftDynamicData::withoutPosition($this->elements, $at);
    $this->buckets = ThriftDynamicData::bucketsOf($this->elements);
    return $this;
  }

  public function build()[write_props]: IThriftDynamicSet {
    $class = $this->nativeClass;
    return $class is null
      ? new ThriftDynamicHashedSet($this->type, $this->elements, $this->buckets)
      : new ThriftDynamicNativeSet($this->type, $class, $this->keys);
  }
}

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
 * Builds a map one entry at a time without copying it, for building a map
 * of many entries; `build()` gives the immutable map. A repeated key
 * replaces the earlier value in place.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicMapBuilder {

  private ?class<ThriftDynamicPrimitive<mixed>> $nativeClass;
  private ?class<ThriftDynamicPrimitive<mixed>> $keyClass;
  private ?class<ThriftDynamicPrimitive<mixed>> $valueClass;
  private dict<arraykey, mixed> $primitiveEntries = dict[];
  private dict<arraykey, IThriftDynamicValue> $compositeEntries = dict[];
  private vec<IThriftDynamicValue> $keys = vec[];
  private vec<mixed> $primitiveValues = vec[];
  private vec<IThriftDynamicValue> $compositeValues = vec[];
  private dict<int, vec<int>> $buckets = dict[];

  public function __construct(private ThriftMapTypeRef $type)[write_props] {
    $key_type = $type->keyType();
    $key_class = ThriftDynamicData::primitiveClassOf($key_type);
    $this->nativeClass =
      $key_class is nonnull && $key_class::NATIVE_KEY ? $key_class : null;
    $this->keyClass = $key_class;
    $this->valueClass = ThriftDynamicData::primitiveClassOf($type->valueType());
  }

  /**
   * `$key` and `$value`: values of the key and value types or, for a
   * primitive type, raw Hack data.
   */
  public function set(mixed $key, mixed $value)[write_props]: this {
    return $this->setData(
      ThriftDynamicData::accept($this->type->keyType(), $key),
      ThriftDynamicData::accept($this->type->valueType(), $value),
    );
  }

  /**
   * `$key` and `$value`: stored data, as `ThriftDynamicData::accept` gives
   * it.
   */
  internal function setData(mixed $key, mixed $value)[write_props]: this {
    if ($this->nativeClass is nonnull) {
      $key = $key as arraykey;
      if ($this->valueClass is nonnull) {
        $this->primitiveEntries[$key] = $value;
        return $this;
      }
      invariant(
        $value is IThriftDynamicValue,
        'Composite values are stored as values',
      );
      $this->compositeEntries[$key] = $value;
      return $this;
    }
    if (!$key is IThriftDynamicValue) {
      $class = $this->keyClass;
      invariant($class is nonnull, 'Raw data is stored only for primitives');
      $key = new $class($this->type->keyType(), $key);
    }
    $hash = $key->hash();
    $at = ThriftDynamicData::positionOf(
      $this->keys,
      $this->buckets[$hash] ?? vec[],
      $key,
    );
    if ($at is null) {
      $this->buckets[$hash] ??= vec[];
      $this->buckets[$hash][] = C\count($this->keys);
      $this->keys[] = $key;
    }
    if ($this->valueClass is nonnull) {
      if ($at is null) {
        $this->primitiveValues[] = $value;
      } else {
        $this->primitiveValues[$at] = $value;
      }
      return $this;
    }
    invariant(
      $value is IThriftDynamicValue,
      'Composite values are stored as values',
    );
    if ($at is null) {
      $this->compositeValues[] = $value;
    } else {
      $this->compositeValues[$at] = $value;
    }
    return $this;
  }

  public function build()[]: IThriftDynamicMap {
    $key_class = $this->nativeClass;
    $value_class = $this->valueClass;
    if ($key_class is nonnull) {
      return $value_class is nonnull
        ? new ThriftDynamicNativeMapOfPrimitives(
            $this->type,
            $key_class,
            $value_class,
            $this->primitiveEntries,
          )
        : new ThriftDynamicNativeMapOfComposites(
            $this->type,
            $key_class,
            $this->compositeEntries,
          );
    }
    return $value_class is nonnull
      ? new ThriftDynamicHashedMapOfPrimitives(
          $this->type,
          $value_class,
          $this->keys,
          $this->primitiveValues,
          $this->buckets,
        )
      : new ThriftDynamicHashedMapOfComposites(
          $this->type,
          $this->keys,
          $this->compositeValues,
          $this->buckets,
        );
  }
}

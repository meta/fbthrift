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

  internal ThriftTypeRef $keyType;
  internal ThriftTypeRef $valueType;

  /**
   * `$type`: a map type, or an opaque alias of one.
   */
  public function __construct(private ThriftTypeRef $type)[write_props] {
    $map_type = ThriftOpaqueAliasTypeRef::resolve($type)->asMap();
    $this->keyType = $map_type->keyType();
    $this->valueType = $map_type->valueType();
    $key_class = ThriftDynamicData::primitiveClassOf($this->keyType);
    $this->nativeClass =
      $key_class is nonnull && $key_class::NATIVE_KEY ? $key_class : null;
    $this->keyClass = $key_class;
    $this->valueClass = ThriftDynamicData::primitiveClassOf($this->valueType);
  }

  /**
   * A builder holding `$map`'s storage. Hack copies it on the first change,
   * so an update through the builder copies it once and touches one entry.
   */
  internal static function from(
    IThriftDynamicMap $map,
  )[write_props]: ThriftDynamicMapBuilder {
    $builder = new self($map->type());
    if ($map is ThriftDynamicNativeMapOfPrimitives) {
      $builder->primitiveEntries = $map->storedEntries();
    } else if ($map is ThriftDynamicNativeMapOfComposites) {
      $builder->compositeEntries = $map->storedEntries();
    } else if ($map is ThriftDynamicHashedMapOfPrimitives) {
      $builder->keys = $map->storedKeys();
      $builder->primitiveValues = $map->storedValues();
      $builder->buckets = $map->storedBuckets();
    } else {
      $map = $map as ThriftDynamicHashedMapOfComposites;
      $builder->keys = $map->storedKeys();
      $builder->compositeValues = $map->storedValues();
      $builder->buckets = $map->storedBuckets();
    }
    return $builder;
  }

  /**
   * `$key` and `$value`: values of the key and value types or, for a
   * primitive type, raw Hack data.
   */
  public function set(mixed $key, mixed $value)[write_props]: this {
    return $this->setData(
      ThriftDynamicData::accept($this->keyType, $key),
      ThriftDynamicData::accept($this->valueType, $value),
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
      $key = new $class($this->keyType, $key);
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

  /**
   * Removes `$key` and its value, keeping the order of the rest.
   */
  internal function remove(IThriftDynamicValue $key)[write_props]: this {
    if ($this->nativeClass is nonnull) {
      $native = ThriftDynamicData::accept($this->keyType, $key) as arraykey;
      unset($this->primitiveEntries[$native]);
      unset($this->compositeEntries[$native]);
      return $this;
    }
    $at = ThriftDynamicData::positionOf(
      $this->keys,
      $this->buckets[$key->hash()] ?? vec[],
      $key,
    );
    if ($at is null) {
      return $this;
    }
    // Keys and values share positions.
    $this->keys = ThriftDynamicData::withoutPosition($this->keys, $at);
    if ($this->valueClass is nonnull) {
      $this->primitiveValues =
        ThriftDynamicData::withoutPosition($this->primitiveValues, $at);
    } else {
      $this->compositeValues =
        ThriftDynamicData::withoutPosition($this->compositeValues, $at);
    }
    $this->buckets = ThriftDynamicData::bucketsOf($this->keys);
    return $this;
  }

  public function build()[write_props]: IThriftDynamicMap {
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

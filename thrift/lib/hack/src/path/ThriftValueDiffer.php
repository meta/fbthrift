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

use namespace FlibSL\{C, Math}; // @oss-enable

module thrift.path;

/**
 * Every place where two values of one type differ, each with its path, for
 * test assertions and protocol parity checks. Containers and structured
 * values are compared part by part; everything else, opaque aliases
 * included, is a leaf compared with `IThriftDynamicValue::isEqualTo`.
 *
 *   struct  each field in definition order; a field set on one side only
 *           differs at the field
 *   union   the active field when both sides have the same one; the whole
 *           union when their active fields differ
 *   list    element by element; extra elements differ at their index
 *   set     elements on one side only, at the element
 *   map     the values of keys on both sides; entries on one side only, at
 *           the key's value
 *
 * Differences come in that order: fields in definition order, list indexes
 * ascending, and for sets and maps the left side's elements and keys before
 * those only on the right.
 *
 * NaN equals nothing (see `IThriftDynamicValue::isEqualTo`), so a NaN leaf,
 * set element or map key always differs. A difference's path selects its
 * value on each side with `ThriftPath::traverse`, except a NaN set element or
 * map key, which no lookup finds.
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftValueDiffer {

  /**
   * Throws `ThriftInvalidValueException` if the values' types differ.
   */
  public static function diff(
    IThriftDynamicValue $left,
    IThriftDynamicValue $right,
  )[write_props]: vec<ThriftValueDifference> {
    if (!$left->type()->isEqualIdentityTo($right->type())) {
      throw new ThriftInvalidValueException(
        "Can't compare values of type '".
        $left->type()->typeName().
        "' and '".
        $right->type()->typeName().
        "'",
      );
    }
    $differences = vec[];
    self::collect(
      ThriftPathBuilder::forType($left->type()),
      $left,
      $right,
      inout $differences,
    );
    return $differences;
  }

  /**
   * `diff` of two objects of the exact same generated class, typed by the
   * request's `ThriftLinkedTypeSystem`; the class's package must carry type
   * definitions, which only a few Thrift fixtures do for now. Throws
   * `ThriftInvalidValueException` if the classes differ, even with matching
   * fields, and `ThriftInvalidTypeException` if the class has no linked type.
   */
  public static function diffStructs(
    IThriftStruct $left,
    IThriftStruct $right,
  ): vec<ThriftValueDifference> {
    $class = Classnames::getx($left);
    $right_class = Classnames::getx($right);
    if ($right_class !== $class) {
      throw new ThriftInvalidValueException(
        "Can't compare a ".$class.' with a '.$right_class,
      );
    }
    $type = ThriftLinkedTypeSystem::get()->forStructClass($class);
    return self::diff(
      ThriftDynamicBridge::toDynamicValue($type, $left),
      ThriftDynamicBridge::toDynamicValue($type, $right),
    );
  }

  private static function collect(
    ThriftPathBuilder $at,
    IThriftDynamicValue $left,
    IThriftDynamicValue $right,
    inout vec<ThriftValueDifference> $differences,
  )[write_props]: void {
    $type = $left->type();
    if ($type is ThriftStructTypeRef) {
      foreach ($type->fields() as $field) {
        $id = $field->id();
        self::collectEither(
          $at->enterField($id),
          $left->asStruct()->getFieldById($id),
          $right->asStruct()->getFieldById($id),
          inout $differences,
        );
      }
    } else if ($type is ThriftUnionTypeRef) {
      $left_union = $left->asUnion();
      $right_union = $right->asUnion();
      $active = $left_union->activeField()?->id();
      $other = $right_union->activeField()?->id();
      if ($active is nonnull && $active === $other) {
        self::collectEither(
          $at->enterField($active),
          $left_union->getFieldById($active),
          $right_union->getFieldById($active),
          inout $differences,
        );
      } else if ($active !== $other) {
        $differences[] = new ThriftValueDifference($at->path(), $left, $right);
      }
    } else if ($type is ThriftListTypeRef) {
      $left_elements = $left->asList()->elements();
      $right_elements = $right->asList()->elements();
      $count = Math\maxva(C\count($left_elements), C\count($right_elements));
      for ($index = 0; $index < $count; $index++) {
        self::collectEither(
          $at->enterListElement($index),
          $left_elements[$index] ?? null,
          $right_elements[$index] ?? null,
          inout $differences,
        );
      }
    } else if ($type is ThriftSetTypeRef) {
      $left_set = $left->asSet();
      $right_set = $right->asSet();
      foreach ($left_set->elements() as $element) {
        if (!$right_set->contains($element)) {
          $differences[] = new ThriftValueDifference(
            $at->enterSetElement($element)->path(),
            $element,
            null,
          );
        }
      }
      foreach ($right_set->elements() as $element) {
        if (!$left_set->contains($element)) {
          $differences[] = new ThriftValueDifference(
            $at->enterSetElement($element)->path(),
            null,
            $element,
          );
        }
      }
    } else if ($type is ThriftMapTypeRef) {
      foreach ($left->asMap()->entries() as list($key, $value)) {
        self::collectEither(
          $at->enterMapValue($key),
          $value,
          $right->asMap()->get($key),
          inout $differences,
        );
      }
      foreach ($right->asMap()->entries() as list($key, $value)) {
        if (!$left->asMap()->contains($key)) {
          $differences[] = new ThriftValueDifference(
            $at->enterMapValue($key)->path(),
            null,
            $value,
          );
        }
      }
    } else if (!$left->isEqualTo($right)) {
      $differences[] = new ThriftValueDifference($at->path(), $left, $right);
    }
  }

  private static function collectEither(
    ThriftPathBuilder $at,
    ?IThriftDynamicValue $left,
    ?IThriftDynamicValue $right,
    inout vec<ThriftValueDifference> $differences,
  )[write_props]: void {
    if ($left is nonnull && $right is nonnull) {
      self::collect($at, $left, $right, inout $differences);
    } else if ($left is nonnull || $right is nonnull) {
      $differences[] = new ThriftValueDifference($at->path(), $left, $right);
    }
  }
}

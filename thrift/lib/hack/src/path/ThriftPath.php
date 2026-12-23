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

module thrift.path;

/**
 * A path from a root type to a value inside it, equivalent to C++ `Path`.
 * Get one from `ThriftPathBuilder::path()`. It stays as it was when the
 * builder takes more steps.
 *
 * Its string form is the root's display name (the last URI segment for
 * user types) followed by one fragment per step:
 *
 *   .name     field
 *   [index]   list element
 *   {key}     set element or map key
 *   [key]     map value
 *   [type]    value inside an `any`, by its full type name
 *
 * Keys are SimpleJSON, e.g. `MyStruct.users["alice"].scores[0]`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPath {

  internal function __construct(
    private ThriftTypeRef $rootType,
    private vec<ThriftPathComponent> $components,
    private ThriftTypeRef $targetType,
  )[] {}

  public function rootType()[]: ThriftTypeRef {
    return $this->rootType;
  }

  /**
   * The steps from the root, in order.
   */
  public function components()[]: vec<ThriftPathComponent> {
    return $this->components;
  }

  /**
   * The type the last step leads to, or the root type for a path without
   * steps. Type contexts don't count, as in C++ `Path::targetType`.
   */
  public function targetType()[]: ThriftTypeRef {
    return $this->targetType;
  }

  /**
   * A copy of `$root`, a value of the root type, with the value the path
   * selects replaced by `$replacement`, a value of the target type. Values
   * are immutable, so this rebuilds each value along the path and shares the
   * rest.
   *
   * The last step may select something absent: an unset optional field is
   * set, an inactive union field becomes active, and a missing map key is
   * added. A set element or map key that is replaced, or rebuilt by later
   * steps, keeps its position; C++ has no mutable access to either, and this
   * throws when the new element or key equals another one. Throws
   * `ThriftInvalidPathAccessException` when either value has the wrong type,
   * when an earlier step selects nothing, when a list index, set element or
   * map key in the last step is missing, and for `any` steps.
   */
  public function replace(
    IThriftDynamicValue $root,
    IThriftDynamicValue $replacement,
  )[write_props]: IThriftDynamicValue {
    if (!$root->type()->isEqualIdentityTo($this->rootType)) {
      throw new ThriftInvalidPathAccessException(
        "value type '".
        ThriftPathBuilder::displayName($root->type()).
        "' does not match root type '".
        ThriftPathBuilder::displayName($this->rootType).
        "'",
      );
    }
    $target = $this->targetType();
    if (!$replacement->type()->isEqualIdentityTo($target)) {
      throw new ThriftInvalidPathAccessException(
        "replacement type '".
        ThriftPathBuilder::displayName($replacement->type()).
        "' does not match target type '".
        ThriftPathBuilder::displayName($target).
        "'",
      );
    }
    return $this->replaceFrom($root, 0, $replacement);
  }

  private function replaceFrom(
    IThriftDynamicValue $value,
    int $depth,
    IThriftDynamicValue $replacement,
  )[write_props]: IThriftDynamicValue {
    if ($depth === C\count($this->components)) {
      return $replacement;
    }
    $component = $this->components[$depth];
    $child = $component->select($value);
    if ($child is null) {
      if (
        $depth !== C\count($this->components) - 1 ||
        !$component->replaceAddsAbsent()
      ) {
        throw new ThriftInvalidPathAccessException(
          "nothing to replace at '".
          self::format(
            $this->rootType,
            Vec\take($this->components, $depth + 1),
          ).
          "'",
        );
      }
      return $component->replaceIn($value, $replacement);
    }
    return $component->replaceIn(
      $value,
      $this->replaceFrom($child, $depth + 1, $replacement),
    );
  }

  /**
   * The path's string form, as C++ `Path::toString` prints it, so a path
   * printed here parses in C++. The README's string format notes the set and
   * map keys whose strings differ.
   */
  public function toString()[write_props]: string {
    return self::format($this->rootType, $this->components);
  }

  private static function format(
    ThriftTypeRef $root_type,
    vec<ThriftPathComponent> $components,
  )[write_props]: string {
    $buffer = new TMemoryBuffer(ThriftPathBuilder::displayName($root_type));
    $json = TSimpleJSONProtocol::cppCompatible($buffer);
    foreach ($components as $component) {
      $component->format($buffer, $json);
    }
    return $buffer->getBuffer();
  }

  /**
   * The value the path selects inside `$value`: C++
   * `DynamicConstRef::traverse`. An empty path returns `$value` unchanged;
   * otherwise each step checks the value it reaches. Null when a step finds
   * nothing: an unset optional field, an inactive union field, a list index
   * past the end, or a missing set element or map key. Set-element and
   * map-key steps return the stored element or key, not the selector. For a
   * generated object, convert it with `ThriftDynamicBridge::toDynamicValue`
   * first.
   *
   * Throws `ThriftInvalidPathAccessException` when a step does not fit the
   * value, and for `any` steps, which C++ does not follow either.
   */
  public function traverse(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue {
    $current = $value;
    foreach ($this->components as $component) {
      $current = $component->select($current);
      if ($current is null) {
        return null;
      }
    }
    return $current;
  }
}

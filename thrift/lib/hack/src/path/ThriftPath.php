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

module thrift.path;

/**
 * A path from a root type to a value inside it: the C++ `Path`. Get one from
 * `ThriftPathBuilder::path()`. It stays as it was when the builder takes
 * more steps.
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
   * The path as C++ `Path::toString` prints it.
   */
  public function toString()[write_props]: string {
    $buffer =
      new TMemoryBuffer(ThriftPathBuilder::displayName($this->rootType));
    $json = TSimpleJSONProtocol::cppCompatible($buffer);
    foreach ($this->components as $component) {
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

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

use namespace FlibSL\{Str, Vec}; // @oss-enable

module thrift.path;

/**
 * Builds a path step by step, checking each step against the current type.
 * Equivalent to C++ `PathBuilder`. Builders are immutable; each `enter*`
 * returns a new one, so keeping a builder keeps a snapshot.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathBuilder {

  private function __construct(
    private ThriftTypeRef $rootType,
    private ?ThriftPathBuilder $parent,
    private ?ThriftPathComponent $component,
    private ThriftTypeRef $currentType,
  )[] {}

  public static function forType(
    ThriftTypeRef $root_type,
  )[]: ThriftPathBuilder {
    return new self($root_type, null, null, $root_type);
  }

  /**
   * A builder rooted at the type of a generated struct, union or exception,
   * from the request's `ThriftLinkedTypeSystem`. Its package must carry type
   * definitions, which only a few Thrift fixtures do for now.
   */
  public static function forStruct<reify T as IThriftStruct>(
  ): ThriftPathBuilder {
    return self::forType(ThriftLinkedTypeSystem::get()->forStruct<T>());
  }

  /**
   * A builder holding the path a string names, as C++
   * `PathBuilder::fromString` reads it. The string may start with a type
   * name; `$root_type` governs the steps even if that name is another type.
   * `any` steps name their types, which are looked up in `$type_system`.
   *
   * Throws `ThriftInvalidPathAccessException` if the string does not fit
   * `$root_type`, `ThriftInvalidTypeException` if a type is unknown.
   */
  public static function fromString(
    ThriftTypeSystem $type_system,
    ThriftTypeRef $root_type,
    string $path,
  )[write_props]: ThriftPathBuilder {
    $parser = new ThriftPathParser($path, $type_system);
    $builder = self::forType($root_type);
    $parser->skipTypeName();
    while (!$parser->isDone()) {
      list($component, $type) = $parser->parseNext($builder->currentType);
      $builder = $builder->push($component, $type);
    }
    return $builder;
  }

  /**
   * The type at the end of the path.
   */
  public function currentType()[]: ThriftTypeRef {
    return $this->currentType;
  }

  /**
   * A field by IDL name or by id.
   */
  public function enterField(arraykey $field)[write_props]: ThriftPathBuilder {
    $current = $this->currentType;
    if (!$current is ThriftStructuredTypeRef) {
      throw self::mismatch(
        "field '".(string)$field."'",
        'non-structured',
        $current,
      );
    }
    $definition =
      $field is int ? $current->tryAtId($field) : $current->tryAtName($field);
    if ($definition is null) {
      throw new ThriftInvalidPathAccessException(
        "field '".
        (string)$field.
        "' does not exist on type '".
        self::displayName($current).
        "'",
      );
    }
    return $this->push(
      new ThriftPathFieldAccess($current, $definition),
      $definition->type(),
    );
  }

  public function enterListElement(int $index)[]: ThriftPathBuilder {
    $current = $this->currentType;
    if (!$current is ThriftListTypeRef) {
      throw self::mismatch('list element', 'non-list', $current);
    }
    if ($index < 0) {
      throw new ThriftInvalidPathAccessException(
        'list index '.$index.' is negative',
      );
    }
    return
      $this->push(new ThriftPathListElement($index), $current->elementType());
  }

  /**
   * `$value` is an `IThriftDynamicValue` of the element type or the Hack value
   * generated code uses for it: `bool`, `int` (also for enums), `float`,
   * `string`, a generated struct or union, or an `AnyStruct`, and for an
   * opaque alias type the value its target type takes. A container value is
   * a `vec`, `keyset` or `dict`, converted with
   * `ThriftDynamicBridge::toDynamicValueOf`. The same holds for map keys.
   */
  public function enterSetElement(
    mixed $value,
  )[write_props]: ThriftPathBuilder {
    $current = $this->currentType;
    if (!$current is ThriftSetTypeRef) {
      throw self::mismatch('set element', 'non-set', $current);
    }
    $element_type = $current->elementType();
    return $this->push(
      new ThriftPathSetElement(self::selector($value, $element_type)),
      $element_type,
    );
  }

  public function enterMapKey(mixed $key)[write_props]: ThriftPathBuilder {
    $current = $this->currentType;
    if (!$current is ThriftMapTypeRef) {
      throw self::mismatch('map key', 'non-map', $current);
    }
    $key_type = $current->keyType();
    return $this->push(
      new ThriftPathMapKey(self::selector($key, $key_type)),
      $key_type,
    );
  }

  /**
   * The value of the map entry with `$key`.
   */
  public function enterMapValue(mixed $key)[write_props]: ThriftPathBuilder {
    $current = $this->currentType;
    if (!$current is ThriftMapTypeRef) {
      throw self::mismatch('map value', 'non-map', $current);
    }
    return $this->push(
      new ThriftPathMapValue(self::selector($key, $current->keyType())),
      $current->valueType(),
    );
  }

  /**
   * The value inside an `any`, known to have type `$type`.
   */
  public function enterAnyType(ThriftTypeRef $type)[]: ThriftPathBuilder {
    $current = $this->currentType;
    if ($current->kind() !== ThriftTypeRefKind::ANY) {
      throw self::mismatch('any type', 'non-any', $current);
    }
    return $this->push(new ThriftPathAnyType($type), $type);
  }

  /**
   * Continues as `$type` without adding a step.
   */
  public function enterTypeContext(ThriftTypeRef $type)[]: ThriftPathBuilder {
    return new self($this->rootType, $this, null, $type);
  }

  /**
   * The path built so far. Its target type is the type its last step leads
   * to, as C++ `Path::targetType` computes it, ignoring type contexts.
   */
  public function path()[]: ThriftPath {
    $components = vec[];
    $target_type = null;
    $node = $this;
    while ($node is nonnull) {
      $component = $node->component;
      if ($component is nonnull) {
        $components[] = $component;
        $target_type ??= $node->currentType;
      }
      $node = $node->parent;
    }
    return new ThriftPath(
      $this->rootType,
      Vec\reverse($components),
      $target_type ?? $this->rootType,
    );
  }

  /**
   * The path as `ThriftPath::toString` prints it, without building the
   * `ThriftPath`.
   */
  public function toString()[write_props]: string {
    $buffer = new TMemoryBuffer();
    $this->format($buffer, TSimpleJSONProtocol::cppCompatible($buffer));
    return $buffer->getBuffer();
  }

  private function format(
    TMemoryBuffer $buffer,
    TSimpleJSONProtocol $json,
  )[write_props]: void {
    $parent = $this->parent;
    if ($parent is null) {
      $buffer->write(self::displayName($this->rootType));
      return;
    }
    $parent->format($buffer, $json);
    $this->component?->format($buffer, $json);
  }

  /**
   * The name a path prints for its root, equivalent to C++
   * `typeDisplayName`. User types print the last segment of their URI.
   */
  internal static function displayName(ThriftTypeRef $type)[]: string {
    if ($type is ThriftUserDefinedTypeRef) {
      $uri = $type->uri();
      $slash = Str\search_last($uri, '/');
      return $slash is null ? $uri : Str\slice($uri, $slash + 1);
    }
    if ($type is ThriftListTypeRef) {
      return 'list<'.self::displayName($type->elementType()).'>';
    }
    if ($type is ThriftSetTypeRef) {
      return 'set<'.self::displayName($type->elementType()).'>';
    }
    if ($type is ThriftMapTypeRef) {
      return 'map<'.
        self::displayName($type->keyType()).
        ', '.
        self::displayName($type->valueType()).
        '>';
    }
    return $type->typeName();
  }

  /**
   * The error for a step on a value or type of the wrong kind, as C++
   * words it.
   */
  internal static function mismatch(
    string $step,
    string $expected,
    ThriftTypeRef $type,
  )[]: ThriftInvalidPathAccessException {
    return new ThriftInvalidPathAccessException(
      'cannot access '.
      $step.
      ' on '.
      $expected.
      " type '".
      self::displayName($type).
      "'",
    );
  }

  private function push(
    ThriftPathComponent $component,
    ThriftTypeRef $type,
  )[]: ThriftPathBuilder {
    return new self($this->rootType, $this, $component, $type);
  }

  /**
   * A key or element as a value of `$type`, equivalent to C++ `makeSelector`.
   */
  private static function selector(
    mixed $value,
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicValue {
    if ($value is IThriftDynamicValue) {
      if (!$value->type()->isEqualIdentityTo($type)) {
        throw new ThriftInvalidPathAccessException(
          'DynamicValue type does not match target',
        );
      }
      return $value;
    }
    try {
      $converted = self::convert($value, $type);
    } catch (ThriftInvalidValueException $e) {
      $wrapped = new ThriftInvalidPathAccessException($e->getMessage());
      $wrapped->setPrevious($e);
      throw $wrapped;
    }
    if ($converted is null) {
      throw new ThriftInvalidPathAccessException(
        'Dynamic value cannot be converted to target',
      );
    }
    return $converted;
  }

  private static function convert(
    mixed $value,
    ThriftTypeRef $type,
  )[write_props]: ?IThriftDynamicValue {
    switch ($type->kind()) {
      case ThriftTypeRefKind::BOOL:
        return $value is bool ? ThriftDynamicValue::makeBool($value) : null;
      case ThriftTypeRefKind::BYTE:
        return $value is int ? ThriftDynamicValue::makeByte($value) : null;
      case ThriftTypeRefKind::I16:
        return $value is int ? ThriftDynamicValue::makeI16($value) : null;
      case ThriftTypeRefKind::I32:
        return $value is int ? ThriftDynamicValue::makeI32($value) : null;
      case ThriftTypeRefKind::I64:
        return $value is int ? ThriftDynamicValue::makeI64($value) : null;
      case ThriftTypeRefKind::FLOAT:
        return $value is float ? ThriftDynamicValue::makeFloat($value) : null;
      case ThriftTypeRefKind::DOUBLE:
        return $value is float ? ThriftDynamicValue::makeDouble($value) : null;
      case ThriftTypeRefKind::STRING:
        return $value is string ? ThriftDynamicValue::makeString($value) : null;
      case ThriftTypeRefKind::BINARY:
        return $value is string ? ThriftDynamicValue::makeBinary($value) : null;
      case ThriftTypeRefKind::ENUM:
        return $value is int
          ? ThriftDynamicValue::makeEnum($type as ThriftEnumTypeRef, $value)
          : null;
      case ThriftTypeRefKind::STRUCT:
      case ThriftTypeRefKind::UNION:
        return $value is IThriftStruct
          ? ThriftDynamicBridge::toDynamicValue(
              $type as ThriftStructuredTypeRef,
              $value,
            )
          : null;
      case ThriftTypeRefKind::ANY:
        return $value is apache_thrift_type_AnyStruct
          ? ThriftDynamicValue::makeAny($value)
          : null;
      case ThriftTypeRefKind::OPAQUE_ALIAS:
        $alias = $type as ThriftOpaqueAliasTypeRef;
        $target = self::convert($value, $alias->targetType());
        return $target is null
          ? null
          : ThriftDynamicValue::makeOpaqueAlias($alias, $target);
      case ThriftTypeRefKind::LIST:
        return $value is vec<_>
          ? ThriftDynamicBridge::toDynamicValueOf($type, $value)
          : null;
      case ThriftTypeRefKind::SET:
        return $value is keyset<_>
          ? ThriftDynamicBridge::toDynamicValueOf($type, $value)
          : null;
      case ThriftTypeRefKind::MAP:
        return $value is dict<_, _>
          ? ThriftDynamicBridge::toDynamicValueOf($type, $value)
          : null;
    }
  }
}

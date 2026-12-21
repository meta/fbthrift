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

use namespace FlibSL\{C, Dict, Math, Str, Vec}; // @oss-enable

module thrift.type_system;

/**
 * A struct or union.
 */
<<
  __Sealed(ThriftStructTypeRef::class, ThriftUnionTypeRef::class),
  // @oss-disable: Oncalls('thrift'),
>>
abstract class ThriftStructuredTypeRef extends ThriftUserDefinedTypeRef {

  <<__Override>>
  final public function asStructured()[]: ThriftStructuredTypeRef {
    return $this;
  }

  internal function __construct(
    ThriftTypeRefKind $kind,
    // Resolves field types on first use rather than when this type is
    // created, so types can refer to each other in any order, recursive types
    // work, and a type system creates only the types its callers reach.
    private ThriftTypeSystem $typeSystem,
    string $uri,
    private vec<facebook\thrift\type_system\SerializableFieldDefinition>
      $fieldDefinitions,
    private bool $isSealed,
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  )[] {
    parent::__construct($kind, TType::STRUCT, $uri, $annotations);
  }

  final public function isSealed()[]: bool {
    return $this->isSealed;
  }

  /**
   * The fields, in definition order.
   */
  <<__Memoize>>
  final public function fields()[write_props]: vec<ThriftFieldDefinition> {
    $type_system = $this->typeSystem;
    return Vec\map(
      $this->fieldDefinitions,
      $field ==> {
        $type = $field->type;
        if ($type is null) {
          throw new ThriftInvalidTypeException(
            "A field of type '".$this->uri."' has an incomplete definition.",
          );
        }
        // An unset identity or presence reads as its default, as in C++.
        return new ThriftFieldDefinition(
          $field->identity?->id ?? 0,
          $field->identity?->name ?? '',
          $field->presence ??
            facebook\thrift\type_system\PresenceQualifier::DEFAULT_INITIALIZED,
          $type_system->resolveTypeId($type),
          $field->customDefaultPartialRecord,
          $field->annotations,
        );
      },
    );
  }

  final public function tryAtId(int $id)[write_props]: ?ThriftFieldDefinition {
    return $this->fieldsById()[$id] ?? null;
  }

  final public function tryAtName(
    string $name,
  )[write_props]: ?ThriftFieldDefinition {
    return $this->fieldsByName()[$name] ?? null;
  }

  final public function atId(int $id)[write_props]: ThriftFieldDefinition {
    $field = $this->tryAtId($id);
    if ($field is null) {
      throw new ThriftInvalidTypeException(
        'Field id '.$id." does not exist on '".$this->uri."'",
      );
    }
    return $field;
  }

  final public function atName(
    string $name,
  )[write_props]: ThriftFieldDefinition {
    $field = $this->tryAtName($name);
    if ($field is null) {
      throw new ThriftInvalidTypeException(
        "Field name '".$name."' does not exist on '".$this->uri."'",
      );
    }
    return $field;
  }

  <<__Memoize>>
  private function fieldsById()[write_props]: dict<int, ThriftFieldDefinition> {
    return Dict\from_values($this->fields(), $field ==> $field->id());
  }

  <<__Memoize>>
  private function fieldsByName(
  )[write_props]: dict<string, ThriftFieldDefinition> {
    return Dict\from_values($this->fields(), $field ==> $field->name());
  }

  /**
   * `fields()` sorted by id, for protocols that write fields in id order.
   */
  <<__Memoize>>
  final public function fieldsInIdOrder(
  )[write_props]: vec<ThriftFieldDefinition> {
    return Vec\sort_by($this->fields(), $field ==> $field->id());
  }
}

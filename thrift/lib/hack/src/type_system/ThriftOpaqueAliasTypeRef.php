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
 * A user-defined type with the representation of another type.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftOpaqueAliasTypeRef extends ThriftUserDefinedTypeRef {

  internal function __construct(
    ThriftTypeSystem $type_system,
    string $uri,
    private facebook\thrift\type_system\SerializableOpaqueAliasDefinition
      $definition,
  )[] {
    parent::__construct(
      ThriftTypeRefKind::OPAQUE_ALIAS,
      $uri,
      $type_system,
      $definition->annotations,
    );
  }

  public function targetType()[write_props]: ThriftTypeRef {
    $target = $this->definition->targetType;
    if ($target is null) {
      throw new ThriftInvalidTypeException(
        "Opaque alias '".$this->uri()."' has no target type.",
      );
    }
    return $this->typeSystem()->resolveTypeId($target);
  }
}

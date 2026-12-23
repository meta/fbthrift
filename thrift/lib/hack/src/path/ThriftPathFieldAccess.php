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
 * A field of a struct or union.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathFieldAccess extends ThriftPathComponent {
  internal function __construct(
    private ThriftStructuredTypeRef $structuredType,
    private ThriftFieldDefinition $field,
  )[] {
  }

  public function structuredType()[]: ThriftStructuredTypeRef {
    return $this->structuredType;
  }

  public function field()[]: ThriftFieldDefinition {
    return $this->field;
  }

  <<__Override>>
  internal function format(
    TMemoryBuffer $buffer,
    TSimpleJSONProtocol $json,
  )[write_props]: void {
    $buffer->write('.'.$this->field->name());
  }

  <<__Override>>
  internal function select(
    IThriftDynamicValue $value,
  )[write_props]: ?IThriftDynamicValue {
    $type = $value->type();
    if (!$type is ThriftStructuredTypeRef) {
      throw ThriftPathBuilder::mismatch('field', 'non-structured', $type);
    }
    if (!$type->isEqualIdentityTo($this->structuredType)) {
      throw new ThriftInvalidPathAccessException(
        "cannot access field '".
        $this->field->name().
        "' of '".
        ThriftPathBuilder::displayName($this->structuredType).
        "' on type '".
        ThriftPathBuilder::displayName($type).
        "'",
      );
    }
    $id = $this->field->id();
    $structured = $value->asStructured();
    if ($type is ThriftUnionTypeRef && !$structured->hasFieldById($id)) {
      return null;
    }
    return $structured->getFieldById($id);
  }

  <<__Override>>
  internal function replaceIn(
    IThriftDynamicValue $value,
    IThriftDynamicValue $child,
  )[write_props]: IThriftDynamicValue {
    return $value->asStructured()->withFieldById($this->field->id(), $child);
  }

  <<__Override>>
  internal function replaceAddsAbsent()[]: bool {
    return true;
  }
}

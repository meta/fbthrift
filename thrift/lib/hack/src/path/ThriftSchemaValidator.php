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
 * Checks whether serialized bytes may hold a value of a type without reading
 * the value, as C++ `validateBlob` and `validateBlobWithPaths` do. Wire types
 * are checked against the type; values are skipped.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftSchemaValidator {

  private TMemoryBuffer $buffer;
  private TProtocol $reader;
  private vec<ThriftUnknownFieldInfo> $unknownFields = vec[];
  private vec<ThriftMismatchedFieldInfo> $mismatchedFields = vec[];

  private function __construct(
    private string $bytes,
    private ThriftDynamicProtocol $protocol,
  )[zoned_shallow] {
    $this->buffer = new TMemoryBuffer($bytes);
    switch ($protocol) {
      case ThriftDynamicProtocol::COMPACT:
        $this->reader = new TCompactProtocol($this->buffer);
        break;
      case ThriftDynamicProtocol::BINARY:
        $this->reader = new TBinaryProtocol($this->buffer);
        break;
      case ThriftDynamicProtocol::SIMPLE_JSON:
      case ThriftDynamicProtocol::JSON5:
        throw new InvalidArgumentException(
          'Schema validation supports compact and binary only',
        );
    }
  }

  /**
   * Whether `$bytes` may hold exactly one value of `$type`: every wire type
   * fits the type and no bytes follow the value. Compact and binary only.
   * Bytes a struct or union can't be read from throw, as in C++.
   */
  public static function validate(
    ThriftTypeRef $type,
    string $bytes,
    ThriftDynamicProtocol $protocol,
  )[zoned_shallow]: ThriftSchemaValidationResult {
    return (new self($bytes, $protocol))->validateBlob($type, null);
  }

  /**
   * `validate`, with the unknown and mismatched fields found. They are
   * collected only for a struct or union, and validation stops at the first
   * mismatch.
   */
  public static function validateWithPaths(
    ThriftTypeRef $type,
    string $bytes,
    ThriftDynamicProtocol $protocol,
  )[zoned_shallow]: ThriftSchemaValidationResultWithPaths {
    $type = ThriftOpaqueAliasTypeRef::resolve($type);
    $validator = new self($bytes, $protocol);
    $result = $validator->validateBlob(
      $type,
      $type->isStructured() ? ThriftPathBuilder::forType($type) : null,
    );
    return new ThriftSchemaValidationResultWithPaths(
      $result,
      $validator->unknownFields,
      $validator->mismatchedFields,
    );
  }

  /**
   * `$path` is null when paths aren't collected.
   */
  private function validateBlob(
    ThriftTypeRef $type,
    ?ThriftPathBuilder $path,
  )[zoned_shallow]: ThriftSchemaValidationResult {
    $type = ThriftOpaqueAliasTypeRef::resolve($type);
    if ($type is ThriftStructuredTypeRef) {
      $result = $this->validateStructured($type, $path);
      if ($result === ThriftSchemaValidationResult::NO) {
        return $result;
      }
      return $this->buffer->available() === 0
        ? $result
        : ThriftSchemaValidationResult::NO;
    }
    try {
      $this->reader->skip($type->wireType());
    } catch (TException $_) {
      return ThriftSchemaValidationResult::NO;
    }
    return $this->buffer->available() === 0
      ? ThriftSchemaValidationResult::MAYBE
      : ThriftSchemaValidationResult::NO;
  }

  private function validateStructured(
    ThriftStructuredTypeRef $type,
    ?ThriftPathBuilder $path,
  )[zoned_shallow]: ThriftSchemaValidationResult {
    $name = null;
    $wire_type = null;
    $id = null;
    $this->reader->readStructBegin(inout $name);
    $has_unknown_fields = false;
    while (true) {
      $this->reader->readFieldBegin(inout $name, inout $wire_type, inout $id);
      if ($wire_type is null || $wire_type === TType::STOP) {
        break;
      }
      $field = $id is null || $id === 0 ? null : $type->tryAtId($id);
      if ($field is null) {
        if ($path is nonnull) {
          $this->unknownFields[] =
            new ThriftUnknownFieldInfo($path->path(), (string)$id);
        }
        $has_unknown_fields = true;
        $this->reader->skip($wire_type);
      } else {
        $result = $this->validateElement(
          $field->type(),
          $wire_type,
          $path?->enterField($field->name()),
        );
        if ($result === ThriftSchemaValidationResult::NO) {
          return $result;
        }
        $has_unknown_fields = $has_unknown_fields ||
          $result === ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS;
      }
      $this->reader->readFieldEnd();
    }
    $this->reader->readStructEnd();
    return $has_unknown_fields
      ? ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS
      : ThriftSchemaValidationResult::MAYBE;
  }

  private function validateElement(
    ThriftTypeRef $type,
    TType $wire_type,
    ?ThriftPathBuilder $path,
  )[zoned_shallow]: ThriftSchemaValidationResult {
    if ($type is ThriftStructuredTypeRef) {
      return $wire_type === TType::STRUCT
        ? $this->validateStructured($type, $path)
        : $this->mismatch($type, $wire_type, $path);
    }
    if (
      $type is ThriftListTypeRef ||
      $type is ThriftSetTypeRef ||
      $type is ThriftMapTypeRef
    ) {
      return $this->validateContainer($type, $wire_type, $path);
    }
    if ($type is ThriftOpaqueAliasTypeRef) {
      return $this->validateElement($type->targetType(), $wire_type, $path);
    }
    // An `any`'s contents aren't checked, as in C++.
    if ($wire_type !== $type->wireType()) {
      return $this->mismatch($type, $wire_type, $path);
    }
    $this->reader->skip($wire_type);
    return ThriftSchemaValidationResult::MAYBE;
  }

  /**
   * Reads the container the wire type gives, checking its elements against
   * `$type`'s, as C++ does: a list on the wire is accepted for a set and the
   * reverse, and a wire type that isn't a container throws.
   */
  private function validateContainer(
    ThriftTypeRef $type,
    TType $wire_type,
    ?ThriftPathBuilder $path,
  )[zoned_shallow]: ThriftSchemaValidationResult {
    $key_wire_type = null;
    $element_wire_type = null;
    $size = null;
    switch ($wire_type) {
      case TType::MAP:
        $this->reader->readMapBegin(
          inout $key_wire_type,
          inout $element_wire_type,
          inout $size,
        );
        break;
      case TType::SET:
        $this->reader->readSetBegin(inout $element_wire_type, inout $size);
        break;
      case TType::LST:
        $this->reader->readListBegin(inout $element_wire_type, inout $size);
        break;
      default:
        throw new TProtocolException(
          'Unexpected container type',
          TProtocolException::INVALID_DATA,
        );
    }
    $is_map = $wire_type === TType::MAP;
    $reads = ($size ?? 0) * ($is_map ? 2 : 1);
    $has_unknown_fields = false;
    $map_key = null;
    for ($index = 0; $index < $reads; $index++) {
      $is_key = $is_map && $index % 2 === 0;
      $element_type = self::elementType($type, $is_key);
      $element_wire =
        ($is_key ? $key_wire_type : $element_wire_type) ?? TType::VOID;
      $element_bytes = null;
      $element_path = null;
      if ($path is nonnull) {
        if ($type is ThriftListTypeRef) {
          $element_path = $path->enterListElement($index);
        } else if ($type is ThriftSetTypeRef || $index % 2 === 0) {
          list($element_bytes, $element) =
            $this->peek($element_type, $element_wire);
          if ($type is ThriftSetTypeRef) {
            $element_path = $element is null
              ? $path->enterTypeContext($element_type)
              : $path->enterSetElement($element);
          } else {
            $map_key = $element;
            $element_path = $element is null
              ? $path->enterTypeContext($element_type)
              : $path->enterMapKey($element);
          }
        } else {
          $element_path = $map_key is null
            ? $path->enterTypeContext($element_type)
            : $path->enterMapValue($map_key);
        }
      }
      if ($element_bytes is null) {
        $result =
          $this->validateElement($element_type, $element_wire, $element_path);
      } else {
        $element_validator = new self($element_bytes, $this->protocol);
        $result = $element_validator->validateElement(
          $element_type,
          $element_wire,
          $element_path,
        );
        $this->unknownFields =
          Vec\concat($this->unknownFields, $element_validator->unknownFields);
        $this->mismatchedFields = Vec\concat(
          $this->mismatchedFields,
          $element_validator->mismatchedFields,
        );
      }
      if ($result === ThriftSchemaValidationResult::NO) {
        return $result;
      }
      $has_unknown_fields = $has_unknown_fields ||
        $result === ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS;
    }
    switch ($wire_type) {
      case TType::MAP:
        $this->reader->readMapEnd();
        break;
      case TType::SET:
        $this->reader->readSetEnd();
        break;
      default:
        $this->reader->readListEnd();
        break;
    }
    return $has_unknown_fields
      ? ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS
      : ThriftSchemaValidationResult::MAYBE;
  }

  /**
   * The type of a container's next element, key or value. A map's keys and
   * values alternate only when the wire holds a map.
   */
  private static function elementType(
    ThriftTypeRef $type,
    bool $is_key,
  )[]: ThriftTypeRef {
    if ($type is ThriftListTypeRef) {
      return $type->elementType();
    }
    if ($type is ThriftSetTypeRef) {
      return $type->elementType();
    }
    $map = $type->asMap();
    return $is_key ? $map->keyType() : $map->valueType();
  }

  /**
   * A set element or map key for its path, as C++ `peekDynamicValue` reads
   * it: the element's bytes, which have been consumed, and the value read
   * from them, null if it can't be read. Both are null, and nothing is
   * consumed, if the wire type isn't the element type's.
   */
  private function peek(
    ThriftTypeRef $type,
    TType $wire_type,
  )[zoned_shallow]: (?string, ?IThriftDynamicValue) {
    if ($wire_type !== $type->wireType()) {
      return tuple(null, null);
    }
    $length = Str\length($this->bytes);
    $start = $length - $this->buffer->available();
    $this->reader->skip($wire_type);
    $bytes = Str\slice(
      $this->bytes,
      $start,
      $length - $this->buffer->available() - $start,
    );
    try {
      return tuple(
        $bytes,
        ThriftDynamicSerializer::deserialize($type, $bytes, $this->protocol),
      );
    } catch (TException $_) {
      return tuple($bytes, null);
    }
  }

  private function mismatch(
    ThriftTypeRef $type,
    TType $wire_type,
    ?ThriftPathBuilder $path,
  )[write_props]: ThriftSchemaValidationResult {
    if ($path is nonnull) {
      $names = TType::getNames();
      $names[TType::LST] = 'LIST';
      $this->mismatchedFields[] = new ThriftMismatchedFieldInfo(
        $path->path(),
        ThriftPathBuilder::displayName($type),
        $names[$wire_type],
      );
    }
    return ThriftSchemaValidationResult::NO;
  }
}

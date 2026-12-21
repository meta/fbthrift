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
 * A protocol that builds an `IThriftDynamicValue` from the writes of a
 * generated object's serializer, checking each against the type. An `any`'s
 * `AnyStruct` is taken whole. Reading is not supported.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal final class ThriftDynamicValueProtocol
  extends TProtocol
  implements IThriftStructValueProtocol {
  const ctx CReadWriteDefault = [write_props];

  // Stored data as it's written: raw primitives, value objects otherwise.
  // A struct or union collects its fields by id, a list its elements, and a
  // set or map its builder; `key` is a map's pending key. Writes are checked
  // against `type`, which is `declared` or, for an opaque alias, its target;
  // the finished value keeps `declared` as its type.
  const type TFrame = shape(
    'type' => ThriftTypeRef,
    'declared' => ThriftTypeRef,
    'field' => ?ThriftFieldDefinition,
    'fields' => dict<int, mixed>,
    'elements' => vec<mixed>,
    'set' => ?ThriftDynamicSetBuilder,
    'map' => ?ThriftDynamicMapBuilder,
    'key' => mixed,
  );

  // Open structs and containers are `$frames[0]` to `$frames[$depth - 1]`.
  // Slots above them are kept empty for reuse, so closing a frame neither
  // copies the stack nor keeps the closed frame's contents alive.
  private vec<this::TFrame> $frames = vec[];
  private int $depth = 0;
  private ?IThriftDynamicValue $result = null;
  // Inside a field the type doesn't define: how many structs and containers
  // are open within it. Null otherwise.
  private ?int $skipDepth = null;

  public function __construct(private ThriftTypeRef $type)[] {
    parent::__construct(new TNullTransport());
  }

  /**
   * Takes the `AnyStruct` written where an `any` is expected: an `any` holds
   * the struct itself, not fields checked against a type.
   */
  public function writeStructValue(IThriftStruct $struct)[write_props]: ?int {
    if (
      !$struct is apache_thrift_type_AnyStruct || $this->skipDepth is nonnull
    ) {
      return null;
    }
    $type = $this->expectedType();
    if (!ThriftOpaqueAliasTypeRef::resolve($type)->isAny()) {
      return null;
    }
    $any = ThriftDynamicValue::makeAny($struct);
    $this->deliver(
      $type is ThriftOpaqueAliasTypeRef
        ? ThriftDynamicValue::makeOpaqueAlias($type, $any)
        : $any,
    );
    return 0;
  }

  public function readStructValue(IThriftStruct $_struct)[]: ?int {
    return null;
  }

  public function result()[]: IThriftDynamicValue {
    $result = $this->result;
    if ($result is null || $this->depth !== 0) {
      throw new ThriftInvalidValueException('No complete value was written');
    }
    return $result;
  }

  <<__Override>>
  public function writeStructBegin(string $_name)[write_props]: int {
    if ($this->skipped(1)) {
      return 0;
    }
    $this->push(
      $this->expect(
        'struct',
        ThriftTypeRefKind::STRUCT,
        ThriftTypeRefKind::UNION,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeFieldBegin(
    string $_name,
    TType $_type,
    int $id,
  )[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $top = $this->depth - 1;
    $type = $this->frames[$top]['type']->asStructured();
    $field = $type->tryAtId($id);
    if ($field is null) {
      $this->skipDepth = 0;
      return 0;
    }
    $this->frames[$top]['field'] = $field;
    return 0;
  }

  <<__Override>>
  public function writeFieldEnd()[write_props]: int {
    if ($this->skipDepth is nonnull) {
      if ($this->skipDepth === 0) {
        $this->skipDepth = null;
      }
      return 0;
    }
    $this->frames[$this->depth - 1]['field'] = null;
    return 0;
  }

  <<__Override>>
  public function writeFieldStop()[]: int {
    return 0;
  }

  <<__Override>>
  public function writeStructEnd()[write_props]: int {
    if ($this->skipped(-1)) {
      return 0;
    }
    $frame = $this->pop();
    $type = $frame['type'];
    $fields = $frame['fields'];
    if ($type is ThriftUnionTypeRef) {
      if (C\count($fields) > 1) {
        throw new ThriftInvalidValueException(
          "More than one field written for union '".$type->uri()."'",
        );
      }
      $this->deliver(
        new ThriftDynamicUnion(
          $type,
          C\is_empty($fields)
            ? null
            : tuple(C\first_keyx($fields), C\firstx($fields)),
        ),
      );
    } else {
      $type = $type->asStruct();
      $this->deliver(
        new ThriftDynamicStruct(
          $type,
          ThriftDynamicValue::structDefaults($type, $fields),
        ),
      );
    }
    return 0;
  }

  <<__Override>>
  public function writeListBegin(TType $_type, int $_size)[write_props]: int {
    if ($this->skipped(1)) {
      return 0;
    }
    $this->push($this->expect('list', ThriftTypeRefKind::LIST));
    return 0;
  }

  <<__Override>>
  public function writeListEnd()[write_props]: int {
    if ($this->skipped(-1)) {
      return 0;
    }
    $frame = $this->pop();
    $this->deliver(
      ThriftDynamicList::fromData($frame['declared'], $frame['elements']),
    );
    return 0;
  }

  <<__Override>>
  public function writeSetBegin(TType $_type, int $_size)[write_props]: int {
    if ($this->skipped(1)) {
      return 0;
    }
    $this->push($this->expect('set', ThriftTypeRefKind::SET));
    return 0;
  }

  <<__Override>>
  public function writeSetEnd()[write_props]: int {
    if ($this->skipped(-1)) {
      return 0;
    }
    $frame = $this->pop();
    $this->deliver(($frame['set'] as nonnull)->build());
    return 0;
  }

  <<__Override>>
  public function writeMapBegin(
    TType $_key_type,
    TType $_value_type,
    int $_size,
  )[write_props]: int {
    if ($this->skipped(1)) {
      return 0;
    }
    $this->push($this->expect('map', ThriftTypeRefKind::MAP));
    return 0;
  }

  <<__Override>>
  public function writeMapEnd()[write_props]: int {
    if ($this->skipped(-1)) {
      return 0;
    }
    $frame = $this->pop();
    $this->deliver(($frame['map'] as nonnull)->build());
    return 0;
  }

  <<__Override>>
  public function writeBool(bool $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicBool::acceptData(
        $this->expect('bool', ThriftTypeRefKind::BOOL),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeByte(int $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicByte::acceptData(
        $this->expect('byte', ThriftTypeRefKind::BYTE),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeI16(int $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicI16::acceptData(
        $this->expect('i16', ThriftTypeRefKind::I16),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeI32(int $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicI32::acceptData(
        $this->expect('i32', ThriftTypeRefKind::I32),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeEnum(string $_enum, int $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicEnum::acceptData(
        $this->expect('enum', ThriftTypeRefKind::ENUM),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeI64(int $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicI64::acceptData(
        $this->expect('i64', ThriftTypeRefKind::I64),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeFloat(float $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicFloat::acceptData(
        $this->expect('float', ThriftTypeRefKind::FLOAT),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeDouble(float $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicDouble::acceptData(
        $this->expect('double', ThriftTypeRefKind::DOUBLE),
        $value,
      ),
    );
    return 0;
  }

  /**
   * A string may fill a binary field, as C++ `toDynamicValue` allows.
   */
  <<__Override>>
  public function writeString(string $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $type = $this->expect(
      'string',
      ThriftTypeRefKind::STRING,
      ThriftTypeRefKind::BINARY,
    );
    $this->deliver(ThriftDynamicData::accept($type, $value));
    return 0;
  }

  <<__Override>>
  public function writeBinary(string $value)[write_props]: int {
    if ($this->skipped(0)) {
      return 0;
    }
    $this->deliver(
      ThriftDynamicBinary::acceptData(
        $this->expect('binary', ThriftTypeRefKind::BINARY),
        $value,
      ),
    );
    return 0;
  }

  <<__Override>>
  public function writeMessageBegin(
    string $_name,
    TMessageType $_type,
    int $_seqid,
  )[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function writeMessageEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readMessageBegin(
    inout string $_name,
    inout int $_type,
    inout int $_seqid,
  )[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readMessageEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readStructBegin(inout ?string $_name)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readStructEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readFieldBegin(
    inout ?string $_name,
    inout ?TType $_type,
    inout ?int $_id,
  )[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readFieldEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readMapBegin(
    inout ?TType $_key_type,
    inout ?TType $_value_type,
    inout ?int $_size,
  )[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readMapEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readListBegin(inout ?TType $_type, inout ?int $_size)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readListEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readSetBegin(inout ?TType $_type, inout ?int $_size)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readSetEnd()[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readBool(inout bool $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readByte(inout int $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readI16(inout int $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readI32(inout int $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readI64(inout int $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readDouble(inout float $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readFloat(inout float $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  <<__Override>>
  public function readString(inout string $_value)[]: int {
    throw new TProtocolException('Not Supported');
  }

  /**
   * The type the next write must have, checked against what's written; an
   * opaque alias is checked as its target.
   */
  private function expect(
    string $written,
    ThriftTypeRefKind ...$kinds
  )[write_props]: ThriftTypeRef {
    $type = $this->expectedType();
    $kind = ThriftOpaqueAliasTypeRef::resolve($type)->kind();
    if (!C\contains($kinds, $kind)) {
      throw new ThriftInvalidValueException(
        'Wrote '.$written." where type '".$type->typeName()."' is expected",
      );
    }
    return $type;
  }

  private function expectedType()[]: ThriftTypeRef {
    if ($this->depth === 0) {
      if ($this->result is nonnull) {
        throw new ThriftInvalidValueException('The value is already written');
      }
      return $this->type;
    }
    $frame = $this->frames[$this->depth - 1];
    $type = $frame['type'];
    if ($type is ThriftStructuredTypeRef) {
      $field = $frame['field'];
      if ($field is null) {
        throw new ThriftInvalidValueException(
          "Value written outside a field of '".$type->uri()."'",
        );
      }
      return $field->type();
    }
    if ($type is ThriftListTypeRef) {
      return $type->elementType();
    }
    if ($type is ThriftSetTypeRef) {
      return $type->elementType();
    }
    $map_type = $type->asMap();
    return
      $frame['key'] is null ? $map_type->keyType() : $map_type->valueType();
  }

  /**
   * Whether a write falls inside a field the type doesn't define, and is
   * dropped; `$nesting` is 1 when it opens a struct or container and -1 when
   * it closes one.
   */
  private function skipped(int $nesting)[write_props]: bool {
    if ($this->skipDepth is null) {
      return false;
    }
    $this->skipDepth += $nesting;
    return true;
  }

  private function push(ThriftTypeRef $declared)[write_props]: void {
    $type = ThriftOpaqueAliasTypeRef::resolve($declared);
    $frame = shape(
      'type' => $type,
      'declared' => $declared,
      'field' => null,
      'fields' => dict[],
      'elements' => vec[],
      'set' => $type is ThriftSetTypeRef
        ? new ThriftDynamicSetBuilder($declared)
        : null,
      'map' => $type is ThriftMapTypeRef
        ? new ThriftDynamicMapBuilder($declared)
        : null,
      'key' => null,
    );
    if ($this->depth < C\count($this->frames)) {
      $this->frames[$this->depth] = $frame;
    } else {
      $this->frames[] = $frame;
    }
    $this->depth++;
  }

  private function pop()[write_props]: this::TFrame {
    $this->depth--;
    $frame = $this->frames[$this->depth];
    $this->frames[$this->depth] = shape(
      'type' => $frame['type'],
      'declared' => $frame['declared'],
      'field' => null,
      'fields' => dict[],
      'elements' => vec[],
      'set' => null,
      'map' => null,
      'key' => null,
    );
    return $frame;
  }

  /**
   * Hands a completed write's stored data to the open struct or container,
   * or makes it the result at the root.
   */
  private function deliver(mixed $data)[write_props]: void {
    $top = $this->depth - 1;
    if ($top < 0) {
      if ($data is IThriftDynamicValue) {
        $this->result = $data;
      } else {
        $class = ThriftDynamicData::primitiveClassOf($this->type);
        invariant($class is nonnull, 'Raw data is stored only for primitives');
        $this->result = new $class($this->type, $data);
      }
      return;
    }
    // Reads parts of the frame rather than a copy of it, so the appends below
    // grow the container in place instead of copying it.
    $type = $this->frames[$top]['type'];
    if ($type is ThriftStructuredTypeRef) {
      $field = $this->frames[$top]['field'] as nonnull;
      $this->frames[$top]['fields'][$field->id()] = $data;
    } else if ($type is ThriftMapTypeRef) {
      // A pending key means the next completed write is the value; the key
      // is cleared after the pair is added. `expectedType` reads the same
      // state to pick the next type.
      $key = $this->frames[$top]['key'];
      if ($key is null) {
        $this->frames[$top]['key'] = $data;
      } else {
        ($this->frames[$top]['map'] as nonnull)->setData($key, $data);
        $this->frames[$top]['key'] = null;
      }
    } else if ($type is ThriftSetTypeRef) {
      ($this->frames[$top]['set'] as nonnull)->addData($data);
    } else {
      $this->frames[$top]['elements'][] = $data;
    }
  }
}

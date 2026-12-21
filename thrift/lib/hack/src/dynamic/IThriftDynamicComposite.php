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

module thrift.dynamic;

/**
 * A list, set, map, struct or union. Computes its hash once and keeps it, so
 * a value used as a key in many sets or maps is hashed once; that is sound
 * only because values never change.
 */
<<
  // @oss-disable: Oncalls('thrift'),
  __Sealed(
    ThriftDynamicList::class,
    IThriftDynamicSet::class,
    IThriftDynamicMap::class,
    IThriftDynamicStructured::class,
  ),
>>
abstract class IThriftDynamicComposite extends IThriftDynamicValue {

  private ?int $hash = null;

  <<__Override>>
  final public function hash()[write_props]: int {
    $hash = $this->hash;
    if ($hash is null) {
      $hash = $this->computeHash();
      $this->hash = $hash;
    }
    return $hash;
  }

  abstract protected function computeHash()[write_props]: int;

  <<__Override>>
  final internal static function dataToRecord(
    ThriftTypeRef $_type,
    mixed $data,
  )[write_props]: facebook\thrift\type_system\SerializableRecord {
    return ($data as IThriftDynamicValue)->toRecord();
  }

  <<__Override>>
  final internal static function writeData(
    ThriftTypeRef $_type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    ($data as IThriftDynamicValue)->writeTo($protocol);
  }

  /**
   * Checks the wire type a protocol gives for a field or for a container's
   * elements, keys or values. Null and `VOID` come from protocols that don't
   * write it. Names follow C++ `debugStringForTType`.
   */
  final protected static function expectWireType(
    string $context,
    TType $expected,
    ?TType $actual,
  )[]: void {
    if ($actual is null || $actual === TType::VOID || $actual === $expected) {
      return;
    }
    $names = TType::getNames();
    $names[TType::LST] = 'LIST';
    throw new ThriftInvalidValueException(
      'type mismatch in '.
      $context.
      ': '.
      $names[$expected].
      ' vs '.
      $names[$actual],
    );
  }
}

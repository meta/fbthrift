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

  /**
   * Orders two sequences of stored data element by element, a prefix first.
   */
  final protected static function compareSequences(
    vec<mixed> $a,
    vec<mixed> $b,
  )[write_props]: int {
    foreach (Vec\zip($a, $b) as list($x, $y)) {
      $result = self::compareData($x, $y);
      if ($result !== 0) {
        return $result;
      }
    }
    return C\count($a) <=> C\count($b);
  }

  /**
   * The positions of `$keys` sorted by `compareData`. Keys that compare equal
   * without being equal, as NaNs do, keep their order, as C++
   * `std::stable_sort` keeps them; `Vec\sort` isn't stable.
   */
  final protected static function sortedPositions(
    vec<mixed> $keys,
  )[write_props]: vec<int> {
    return Vec\sort(
      Vec\keys($keys),
      ($i, $j) ==> {
        $result = self::compareData($keys[$i], $keys[$j]);
        return $result !== 0 ? $result : $i <=> $j;
      },
    );
  }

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

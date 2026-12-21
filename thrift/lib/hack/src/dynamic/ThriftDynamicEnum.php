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
 * A value of an enum type: its `i32`, which needn't name a value. JSON5
 * writes and reads it by name, with the names from the type.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicEnum extends ThriftDynamicInteger {
  const int BITS = 32;
  const string NAME = 'i32';

  <<__Override>>
  public function asEnum()[]: int {
    return $this->value();
  }

  <<__Override>>
  internal static function acceptData(
    ThriftTypeRef $type,
    mixed $value,
  )[]: int {
    if ($value is int) {
      return self::inRange($value, self::BITS, self::NAME);
    }
    throw self::mismatch($type);
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $_type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: int {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::int32Datum,
    );
    return self::inRange($record->getx_int32Datum(), self::BITS, self::NAME);
  }

  <<__Override>>
  internal static function dataToRecord(
    ThriftTypeRef $_type,
    mixed $data,
  )[]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => $data as int),
    );
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: int {
    $value = 0;
    if ($protocol is TJson5Protocol) {
      $protocol->readEnumWithNames(
        $type->asEnum()->namesByValue(),
        inout $value,
      );
    } else {
      $protocol->readI32(inout $value);
    }
    return self::inRange($value, self::BITS, self::NAME);
  }

  <<__Override>>
  internal static function writeData(
    ThriftTypeRef $type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    if ($protocol is TJson5Protocol) {
      $protocol->writeEnumWithNames(
        $type->asEnum()->namesByValue(),
        $data as int,
      );
    } else {
      $protocol->writeI32($data as int);
    }
  }
}

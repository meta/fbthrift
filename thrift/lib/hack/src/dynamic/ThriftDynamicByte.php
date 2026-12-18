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
 * A `byte` value.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicByte extends ThriftDynamicInteger {
  const int BITS = 8;
  const string NAME = 'byte';

  <<__Override>>
  public function asByte()[]: int {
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
      facebook\thrift\type_system\SerializableRecordEnum::int8Datum,
    );
    return self::inRange($record->getx_int8Datum(), self::BITS, self::NAME);
  }

  <<__Override>>
  internal static function dataToRecord(
    ThriftTypeRef $_type,
    mixed $data,
  )[]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int8Datum' => $data as int),
    );
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $_type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: int {
    $value = 0;
    $protocol->readByte(inout $value);
    return self::inRange($value, self::BITS, self::NAME);
  }

  <<__Override>>
  internal static function writeData(
    ThriftTypeRef $_type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeByte($data as int);
  }

  <<__Override>>
  internal static function wrap(
    ThriftTypeRef $type,
    mixed $data,
  )[]: ThriftDynamicByte {
    return new self($type, $data as int);
  }
}

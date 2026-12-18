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
 * A `float` value, stored as the nearest 32-bit float.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicFloat extends ThriftDynamicFloatingPoint {
  <<__Override>>
  public function asFloat()[]: float {
    return $this->value();
  }

  <<__Override>>
  internal static function acceptData(
    ThriftTypeRef $type,
    mixed $value,
  )[]: float {
    if ($value is float) {
      return self::toFloat32($value);
    }
    throw self::mismatch($type);
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $_type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: float {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::float32Datum,
    );
    return self::toFloat32($record->getx_float32Datum());
  }

  <<__Override>>
  internal static function dataToRecord(
    ThriftTypeRef $_type,
    mixed $data,
  )[]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('float32Datum' => self::recordFloat($data as float)),
    );
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $_type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: float {
    $value = 0.0;
    $protocol->readFloat(inout $value);
    return self::toFloat32($value);
  }

  <<__Override>>
  internal static function writeData(
    ThriftTypeRef $_type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeFloat($data as float);
  }

  internal static function toFloat32(float $value)[]: float {
    $unpacked = PHP\unpack('g', PHP\pack('g', $value));
    invariant(
      $unpacked is KeyedContainer<_, _>,
      'unpack reads back the 4 bytes pack wrote',
    );
    return $unpacked[1] as float;
  }

  <<__Override>>
  internal static function wrap(
    ThriftTypeRef $type,
    mixed $data,
  )[]: ThriftDynamicFloat {
    return new self($type, $data as float);
  }
}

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
 * A `bool` value.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicBool extends ThriftDynamicPrimitive<bool> {
  const bool NATIVE_KEY = false;

  <<__Override>>
  public function asBool()[]: bool {
    return $this->value();
  }

  <<__Override>>
  internal static function defaultData(ThriftTypeRef $_type)[]: bool {
    return false;
  }

  <<__Override>>
  internal static function acceptData(
    ThriftTypeRef $type,
    mixed $value,
  )[]: bool {
    if ($value is bool) {
      return $value;
    }
    throw self::mismatch($type);
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $_type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: bool {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::boolDatum,
    );
    return $record->getx_boolDatum();
  }

  <<__Override>>
  internal static function dataToRecord(
    ThriftTypeRef $_type,
    mixed $data,
  )[]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('boolDatum' => $data as bool),
    );
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $_type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: bool {
    $value = false;
    $protocol->readBool(inout $value);
    return $value;
  }

  <<__Override>>
  internal static function writeData(
    ThriftTypeRef $_type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeBool($data as bool);
  }

  <<__Override>>
  internal static function wrap(
    ThriftTypeRef $type,
    mixed $data,
  )[]: ThriftDynamicBool {
    return new self($type, $data as bool);
  }
}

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
 * A `binary` value.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftDynamicBinary extends ThriftDynamicByteString {
  <<__Override>>
  public function asBinary()[]: string {
    return $this->value();
  }

  <<__Override>>
  internal static function dataFromRecord(
    ThriftTypeRef $_type,
    facebook\thrift\type_system\SerializableRecord $record,
  )[]: string {
    ThriftDynamicData::expectRecord(
      $record,
      facebook\thrift\type_system\SerializableRecordEnum::byteArrayDatum,
    );
    return $record->getx_byteArrayDatum();
  }

  <<__Override>>
  internal static function dataToRecord(
    ThriftTypeRef $_type,
    mixed $data,
  )[]: facebook\thrift\type_system\SerializableRecord {
    return facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('byteArrayDatum' => $data as string),
    );
  }

  <<__Override>>
  internal static function readData(
    ThriftTypeRef $_type,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: string {
    $value = '';
    $protocol->readBinary(inout $value);
    return $value;
  }

  <<__Override>>
  internal static function writeData(
    ThriftTypeRef $_type,
    mixed $data,
    TProtocol $protocol,
  )[$protocol::CReadWriteDefault, write_props]: void {
    $protocol->writeBinary($data as string);
  }

  <<__Override>>
  internal static function wrap(
    ThriftTypeRef $type,
    mixed $data,
  )[]: ThriftDynamicBinary {
    return new self($type, $data as string);
  }
}

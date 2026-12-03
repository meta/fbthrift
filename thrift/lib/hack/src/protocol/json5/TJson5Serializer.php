<?hh
// (c) Meta Platforms, Inc. and affiliates. Confidential and proprietary.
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

// @oss-disable: <<Oncalls('thrift')>>
final class TJson5Serializer extends TProtocolWritePropsSerializer {

  <<__Override>>
  public static function serialize(
    IThriftStruct $object,
    TJson5Mode $mode = TJson5Mode::BASIC_JSON,
    int $indent_width = 2,
  )[write_props]: string {
    $transport = new TMemoryBuffer();
    $object->write(new TJson5Protocol($transport, $mode, $indent_width));
    return $transport->getBuffer();
  }

  <<__Override>>
  public static function deserialize<T as IThriftStruct>(
    string $str,
    T $object,
  )[write_props]: T {
    $protocol = new TJson5Protocol(new TMemoryBuffer($str));
    $object->read($protocol);
    $protocol->expectEndOfInput();
    return $object;
  }

  <<__Override>>
  public static function serializeData(
    // If the type spec has `adapter` or `wrapper` fields, `$object` is
    // expected to be the adapted or wrapped value.
    mixed $object,
    ThriftStructTypes::TGenericSpec $type_spec,
    TJson5Mode $mode = TJson5Mode::BASIC_JSON,
    int $indent_width = 2,
  )[write_props]: string {
    $transport = new TMemoryBuffer();
    ThriftSerializationHelper::writeStructHelper(
      new TJson5Protocol($transport, $mode, $indent_width),
      $type_spec['type'],
      $object,
      $type_spec,
    );
    return $transport->getBuffer();
  }

  <<__Override>>
  public static function deserializeData(
    string $str,
    ThriftStructTypes::TGenericSpec $type_spec,
  )[write_props]: mixed {
    $result = null;
    $has_wrapper = false;
    $protocol = new TJson5Protocol(new TMemoryBuffer($str));
    ThriftSerializationHelper::readStructHelper(
      $protocol,
      $type_spec['type'],
      inout $result,
      $type_spec,
      inout $has_wrapper,
    );
    $protocol->expectEndOfInput();
    return $result;
  }
}

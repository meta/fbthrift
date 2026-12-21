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
 * Converts generated objects to `IThriftDynamicValue`s: the counterpart of the
 * C++ `toDynamicValue` (`ValueConversion.h`).
 */
// @oss-disable: <<Oncalls('thrift')>>
abstract final class ThriftDynamicBridge {

  /**
   * The object's existing serializer writes to a protocol that builds the
   * value, so adapters are handled as when it writes bytes. Fields the
   * serializer skips (null unqualified fields, terse fields at their default)
   * take their defaults, as C++ holds them. As in C++, fields the type doesn't
   * define are skipped, so a union whose active field it doesn't define is
   * empty. As in C++, an i32 and an enum don't convert to each other, nor a
   * binary into a string; a string may fill a binary. A struct and a union
   * don't convert to each other at the root; below it, unlike C++, only the
   * target's kind is known, since the serializer writes both alike. Source
   * and target URIs need not match; fields are matched by id and checked
   * against the target type. Field wrappers and collection options aren't
   * supported yet. An `AnyStruct` becomes an `any` value wherever an `any`,
   * or an opaque alias of one, is expected, at any depth; C++ converts an
   * `AnyStruct` only at the root.
   */
  public static function toDynamicValue(
    ThriftStructuredTypeRef $type,
    IThriftStruct $object,
  )[write_props]: IThriftDynamicValue {
    if (($type is ThriftUnionTypeRef) !== ($object is IThriftUnion<_>)) {
      throw new ThriftInvalidValueException(
        'A '.
        ($object is IThriftUnion<_> ? 'union' : 'struct').
        " can't be converted to '".
        $type->uri().
        "'",
      );
    }
    $protocol = new ThriftDynamicValueProtocol($type);
    $object->write($protocol);
    return $protocol->result();
  }
}

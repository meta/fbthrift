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

use namespace FlibSL\{C, Dict, Math, Str, Vec}; // @oss-enable

module thrift.type_system;

/**
 * The kind of a Thrift type, in the order of the C++
 * `type_system::TypeRef::Kind`.
 */
// @oss-disable: <<Oncalls('thrift')>>
enum ThriftTypeRefKind: int {
  BOOL = 0;
  BYTE = 1;
  I16 = 2;
  I32 = 3;
  I64 = 4;
  FLOAT = 5;
  DOUBLE = 6;
  STRING = 7;
  BINARY = 8;
  ANY = 9;
  LIST = 10;
  SET = 11;
  MAP = 12;
  STRUCT = 13;
  UNION = 14;
  ENUM = 15;
  OPAQUE_ALIAS = 16;
}

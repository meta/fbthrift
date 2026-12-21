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
 * The one instance of each primitive type, shared by every type system.
 */
// @oss-disable: <<Oncalls('thrift')>>
internal enum class ThriftPrimitiveTypes: ThriftPrimitiveTypeRef {
  ThriftPrimitiveTypeRef BOOL =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::BOOL, TType::BOOL);
  ThriftPrimitiveTypeRef BYTE =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::BYTE, TType::BYTE);
  ThriftPrimitiveTypeRef I16 =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::I16, TType::I16);
  ThriftPrimitiveTypeRef I32 =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::I32, TType::I32);
  ThriftPrimitiveTypeRef I64 =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::I64, TType::I64);
  ThriftPrimitiveTypeRef FLOAT =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::FLOAT, TType::FLOAT);
  ThriftPrimitiveTypeRef DOUBLE =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::DOUBLE, TType::DOUBLE);
  ThriftPrimitiveTypeRef STRING =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::STRING, TType::STRING);
  ThriftPrimitiveTypeRef BINARY =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::BINARY, TType::STRING);
  ThriftPrimitiveTypeRef ANY =
    new ThriftPrimitiveTypeRef(ThriftTypeRefKind::ANY, TType::STRUCT);
}

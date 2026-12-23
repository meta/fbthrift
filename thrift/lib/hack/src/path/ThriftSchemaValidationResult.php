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

module thrift.path;

/**
 * Whether bytes may hold a value of a type, as C++ `SchemaValidationResult`.
 * Only wire types are checked: bytes that fit may have been written for
 * another type, since readers and writers are expected to agree on the type.
 */
// @oss-disable: <<Oncalls('thrift')>>
enum ThriftSchemaValidationResult: int {
  MAYBE = 0;
  // A struct or union in the bytes has fields its type doesn't define.
  MAYBE_WITH_UNKNOWN_FIELDS = 1;
  // A wire type doesn't match, bytes follow the value, or the value can't be
  // read.
  NO = 2;
}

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

// @oss-disable: <<Oncalls('thrift')>>
enum ThriftDynamicProtocol: int {
  COMPACT = 0;
  BINARY = 1;
  // Strings, binary and floats written as C++ writes them (raw string bytes,
  // unpadded base64, shortest floats).
  SIMPLE_JSON = 2;
  // Standard JSON with the Thrift JSON5 protocol's conventions; reads JSON5
  // too.
  JSON5 = 3;
}

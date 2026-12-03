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
enum TJson5Mode: int {
  // Standard JSON (RFC 8259).
  BASIC_JSON = 0;
  // JSON5: a trailing comma after the last entry, unquoted object names that
  // are identifiers, and unquoted `NaN` and `Infinity`.
  JSON5 = 1;
}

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
 * A validation result with the unknown and mismatched fields found, as C++
 * `SchemaValidationResultWithPaths`.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftSchemaValidationResultWithPaths {

  internal function __construct(
    private ThriftSchemaValidationResult $result,
    private vec<ThriftUnknownFieldInfo> $unknownFields,
    private vec<ThriftMismatchedFieldInfo> $mismatchedFields,
  )[] {}

  public function result()[]: ThriftSchemaValidationResult {
    return $this->result;
  }

  public function unknownFields()[]: vec<ThriftUnknownFieldInfo> {
    return $this->unknownFields;
  }

  public function mismatchedFields()[]: vec<ThriftMismatchedFieldInfo> {
    return $this->mismatchedFields;
  }
}

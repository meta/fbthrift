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
 */

namespace cpp2 apache.thrift.test

cpp_include "thrift/test/ProtocolMethodsTestCustomTypes.h"

include "thrift/annotation/cpp.thrift"
include "thrift/annotation/thrift.thrift"

@thrift.AllowLegacyMissingUris
package;

@thrift.DeprecatedUnvalidatedAnnotations{
  items = {"no_default_comparators": "1"},
}
struct MyStruct {
  1: i32_7453 num;
  2: string_9131 str;
}

// Sized through op in `EncodeTest`, against the generated size methods.
@thrift.DeprecatedUnvalidatedAnnotations{
  items = {"no_default_comparators": "1"},
}
struct ZeroCopySizes {
  // An opaque container, sized through its `protocol_methods` specialization,
  // which counts its blobs as `serializedSizeZCBinary` in `serializedSizeZC`.
  1: OpaqueBlobList blobs;
  // A string whose adapter counts it as `serializedSizeZCBinary` when asked for
  // a zero-copy size. Generated code never asks: the field is a string.
  2: IOBufString iobuf_string;
}

@cpp.Type{name = "::folly::IOBuf"}
typedef binary IOBuf
@cpp.Type{template = "::apache::thrift::test::OpaqueBlobs"}
typedef list<IOBuf> OpaqueBlobList
@cpp.Adapter{name = "::apache::thrift::test::IOBufStringAdapter"}
typedef string IOBufString

// The following were automatically generated and may benefit from renaming.
@cpp.Type{name = "MyInt"}
typedef i32 i32_7453
@cpp.Adapter{name = "::apache::thrift::StringTypeAdapter<MyString>"}
typedef string string_9131

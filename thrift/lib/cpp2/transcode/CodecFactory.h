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

#pragma once

#include <thrift/lib/cpp2/transcode/Codec.h>

#include <thrift/lib/cpp2/dynamic/TypeSystem.h>

#include <span>
#include <string_view>

namespace apache::thrift::transcode {

struct CodecOptions {
  // Protobuf: the schema gives every field with a custom default explicit
  // presence, so a field the message leaves out reads back as the custom
  // default.
  bool customDefaultsHavePresence = false;
  // Protobuf: optional containers become plain repeated fields and maps, so
  // presence is lost: a set but empty container written to protobuf reads back
  // as unset, and an empty container read from protobuf may come back set.
  bool dropOptionalContainerPresence = false;
};

/**
 * Produce codecs for specific protocols from Thrift TypeSystem schemas.
 */
Codec makeCodec(
    WireProtocol protocol,
    const type_system::StructuredNode& node,
    CodecOptions options = {});
Codec makeCodec(
    WireProtocol protocol,
    std::string_view name,
    std::span<const type_system::FieldDefinition> fields,
    CodecOptions options = {});

} // namespace apache::thrift::transcode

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

#include <thrift/lib/cpp2/transcode/TranscodeInterpreter.h>

#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/transcode/CodecFactory.h>
#include <thrift/lib/cpp2/transcode/TranscodePlan.h>
#include <thrift/lib/cpp2/transcode/WireType.h>
#include <thrift/lib/cpp2/transcode/test/gen-cpp2/InterpreterRoundTripFixtures_types.h>

#include <gtest/gtest.h>

#include <thrift/lib/cpp2/dynamic/TypeSystem.h>
#include <thrift/lib/cpp2/dynamic/TypeSystemBuilder.h>

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

namespace apache::thrift::transcode {
namespace {

namespace fixture = apache::thrift::transcode::test;

using def = type_system::TypeSystemBuilder::DefinitionHelper;
using type_system::TypeIds;

// Raw Thrift Binary-protocol TType bytes, used to hand-encode a sample message.
constexpr uint8_t kTStop = 0;
constexpr uint8_t kTBool = 2;
constexpr uint8_t kTByte = 3;
constexpr uint8_t kTI16 = 6;
constexpr uint8_t kTI32 = 8;
constexpr uint8_t kTI64 = 10;
constexpr uint8_t kTString = 11;
constexpr uint8_t kTStruct = 12;
constexpr uint8_t kTList = 15;

void putI16BE(std::vector<uint8_t>& out, int16_t v) {
  auto u = static_cast<uint16_t>(v);
  out.push_back(static_cast<uint8_t>((u >> 8) & 0xFF));
  out.push_back(static_cast<uint8_t>(u & 0xFF));
}

void putI32BE(std::vector<uint8_t>& out, int32_t v) {
  out.push_back(static_cast<uint8_t>((v >> 24) & 0xFF));
  out.push_back(static_cast<uint8_t>((v >> 16) & 0xFF));
  out.push_back(static_cast<uint8_t>((v >> 8) & 0xFF));
  out.push_back(static_cast<uint8_t>(v & 0xFF));
}

void putUVarint(std::vector<uint8_t>& out, uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<uint8_t>((v & 0x7F) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<uint8_t>(v));
}

// A struct with a scalar int, a string, and a list<i32>, exercising the
// scalar, length-prefixed-bytes, and sequence executors in one message.
struct InterpreterRoundTripTest : ::testing::Test {
  std::unique_ptr<type_system::TypeSystem> typeSystem;

  InterpreterRoundTripTest() {
    type_system::TypeSystemBuilder builder;
    builder.addType(
        "test.Sample",
        def::Struct({
            def::Field(
                def::Identity(1, "id"), def::AlwaysPresent, TypeIds::I32),
            def::Field(
                def::Identity(2, "name"), def::AlwaysPresent, TypeIds::String),
            def::Field(
                def::Identity(3, "nums"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::I32)),
        }));
    builder.addType(
        "test.ScalarSample",
        def::Struct({
            def::Field(
                def::Identity(1, "b"), def::AlwaysPresent, TypeIds::Byte),
            def::Field(def::Identity(2, "s"), def::AlwaysPresent, TypeIds::I16),
        }));
    builder.addType(
        "test.Inner",
        def::Struct({
            def::Field(
                def::Identity(1, "id"), def::AlwaysPresent, TypeIds::I32),
        }));
    builder.addType(
        "test.Outer",
        def::Struct({
            def::Field(
                def::Identity(1, "inner"),
                def::AlwaysPresent,
                TypeIds::uri("test.Inner")),
        }));
    builder.addType(
        "test.Legacy",
        def::Struct({
            def::Field(
                def::Identity(-1, "legacy"), def::AlwaysPresent, TypeIds::I32),
        }));
    builder.addType(
        "test.Result",
        def::Struct({
            def::Field(
                def::Identity(0, "success"), def::AlwaysPresent, TypeIds::I32),
        }));
    builder.addType("test.Color", def::Enum({{"RED", 1}, {"BLUE", 2}}));
    builder.addType(
        "test.EnumSample",
        def::Struct({
            def::Field(
                def::Identity(1, "color"),
                def::AlwaysPresent,
                TypeIds::uri("test.Color")),
        }));
    builder.addType(
        "test.Containers",
        def::Struct({
            def::Field(
                def::Identity(1, "nums"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::I32)),
            def::Field(
                def::Identity(2, "tags"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::String)),
            def::Field(
                def::Identity(3, "items"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::uri("test.Inner"))),
            def::Field(
                def::Identity(4, "scores"),
                def::AlwaysPresent,
                TypeIds::map(TypeIds::String, TypeIds::I32)),
            def::Field(
                def::Identity(5, "itemsByColor"),
                def::AlwaysPresent,
                TypeIds::map(
                    TypeIds::uri("test.Color"), TypeIds::uri("test.Inner"))),
        }));
    builder.addType(
        "test.BoolSample",
        def::Struct({
            def::Field(
                def::Identity(1, "flag"), def::AlwaysPresent, TypeIds::Bool),
            def::Field(
                def::Identity(2, "flags"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::Bool)),
        }));
    builder.addType(
        "test.BoolContainers",
        def::Struct({
            def::Field(
                def::Identity(1, "flags"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::Bool)),
            def::Field(
                def::Identity(2, "flagSet"),
                def::AlwaysPresent,
                TypeIds::set(TypeIds::Bool)),
            def::Field(
                def::Identity(3, "countsByFlag"),
                def::AlwaysPresent,
                TypeIds::map(TypeIds::Bool, TypeIds::I32)),
        }));
    builder.addType(
        "test.NarrowInts",
        def::Struct({
            def::Field(def::Identity(1, "a"), def::AlwaysPresent, TypeIds::I16),
            def::Field(def::Identity(2, "b"), def::AlwaysPresent, TypeIds::I32),
        }));
    builder.addType(
        "test.WideInts",
        def::Struct({
            def::Field(def::Identity(1, "a"), def::AlwaysPresent, TypeIds::I32),
            def::Field(def::Identity(2, "b"), def::AlwaysPresent, TypeIds::I64),
        }));
    builder.addType(
        "test.ListChoice",
        def::Union({
            def::Field(
                def::Identity(1, "nums"),
                def::Optional,
                TypeIds::list(TypeIds::I32)),
            def::Field(
                def::Identity(2, "tags"),
                def::Optional,
                TypeIds::list(TypeIds::String)),
            def::Field(
                def::Identity(3, "scores"),
                def::Optional,
                TypeIds::map(TypeIds::String, TypeIds::I32)),
        }));
    builder.addType(
        "test.Wrapped",
        def::Struct({
            def::Field(
                def::Identity(1, "rows"),
                def::AlwaysPresent,
                TypeIds::list(TypeIds::list(TypeIds::I32))),
            def::Field(
                def::Identity(2, "groups"),
                def::AlwaysPresent,
                TypeIds::map(TypeIds::String, TypeIds::list(TypeIds::String))),
            def::Field(
                def::Identity(3, "choice"),
                def::AlwaysPresent,
                TypeIds::uri("test.ListChoice")),
            def::Field(
                def::Identity(4, "maybe"),
                def::Optional,
                TypeIds::list(TypeIds::I32)),
        }));
    builder.addType(
        "test.WithDefault",
        def::Struct({
            def::Field(
                def::Identity(1, "count"),
                def::AlwaysPresent,
                TypeIds::I32,
                type_system::SerializableRecord::Int32(42)),
        }));
    typeSystem = std::move(builder).build();
  }

  const type_system::StructNode& withDefaultNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.WithDefault").asStruct();
  }

  const type_system::StructNode& wrappedNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Wrapped").asStruct();
  }

  const type_system::StructNode& sampleNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Sample").asStruct();
  }

  const type_system::StructNode& scalarNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.ScalarSample")
        .asStruct();
  }

  const type_system::StructNode& outerNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Outer").asStruct();
  }

  const type_system::StructNode& enumNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.EnumSample").asStruct();
  }

  const type_system::StructNode& legacyNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Legacy").asStruct();
  }

  const type_system::StructNode& resultNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Result").asStruct();
  }

  const type_system::StructNode& containersNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Containers").asStruct();
  }

  const type_system::StructNode& boolNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.BoolSample").asStruct();
  }

  const type_system::StructNode& boolContainersNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.BoolContainers")
        .asStruct();
  }

  const type_system::StructNode& narrowIntsNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.NarrowInts").asStruct();
  }

  const type_system::StructNode& wideIntsNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.WideInts").asStruct();
  }

  folly::Expected<std::unique_ptr<folly::IOBuf>, TranscodeError> transcode(
      WireProtocol source, WireProtocol target, const std::string& input) {
    TranscodeInterpreter interpreter{fuse(
        makeCodec(source, containersNode()),
        makeCodec(target, containersNode()))};
    return interpreter.transcode(
        folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  }

  TranscodePlan fuse(const Codec& source, const Codec& target) {
    auto plan = fuseCodecs(source, target);
    EXPECT_FALSE(plan.hasError()) << plan.error().message;
    return std::move(*plan);
  }
};

// A hand-built Thrift Binary message for
// test.Sample{id=7, name="hi", nums=[10, 20, 30]}, using the raw Binary wire
// format (field type byte, i16 BE id, payload; STOP terminates).
std::vector<uint8_t> sampleBinaryMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTI32); // field 1: i32
  putI16BE(b, 1);
  putI32BE(b, 7);

  b.push_back(kTString); // field 2: string "hi"
  putI16BE(b, 2);
  putI32BE(b, 2);
  b.push_back('h');
  b.push_back('i');

  b.push_back(kTList); // field 3: list<i32> [10, 20, 30]
  putI16BE(b, 3);
  b.push_back(kTI32); // element type
  putI32BE(b, 3); // count
  putI32BE(b, 10);
  putI32BE(b, 20);
  putI32BE(b, 30);

  b.push_back(kTStop);
  return b;
}

std::vector<uint8_t> sampleBinaryMessageOutOfOrder() {
  std::vector<uint8_t> b;

  b.push_back(kTList); // field 3: list<i32> [10, 20, 30]
  putI16BE(b, 3);
  b.push_back(kTI32);
  putI32BE(b, 3);
  putI32BE(b, 10);
  putI32BE(b, 20);
  putI32BE(b, 30);

  b.push_back(kTI32); // field 1: i32
  putI16BE(b, 1);
  putI32BE(b, 7);

  b.push_back(kTString); // field 2: string "hi"
  putI16BE(b, 2);
  putI32BE(b, 2);
  b.push_back('h');
  b.push_back('i');

  b.push_back(kTStop);
  return b;
}

std::vector<uint8_t> scalarBinaryMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTByte); // field 1: byte -2
  putI16BE(b, 1);
  b.push_back(0xFE);

  b.push_back(kTI16); // field 2: i16 -1
  putI16BE(b, 2);
  putI16BE(b, -1);

  b.push_back(kTStop);
  return b;
}

std::vector<uint8_t> binaryWrongTypeMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTString); // field 1 is schema i32, not string
  putI16BE(b, 1);
  putI32BE(b, 0);

  b.push_back(kTStop);
  return b;
}

std::vector<uint8_t> binaryNegativeListCountMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTList);
  putI16BE(b, 3);
  b.push_back(kTI32);
  putI32BE(b, -1);

  b.push_back(kTStop);
  return b;
}

std::vector<uint8_t> binaryWrongListElementTypeMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTList);
  putI16BE(b, 3);
  b.push_back(kTString);
  putI32BE(b, 0);

  b.push_back(kTStop);
  return b;
}

std::vector<uint8_t> compactOversizedListCountMessage() {
  std::vector<uint8_t> b;

  b.push_back(static_cast<uint8_t>((3 << 4) | wire::kCompactList));
  b.push_back(static_cast<uint8_t>(0xF0 | wire::kCompactI32));
  putUVarint(b, static_cast<uint64_t>(std::numeric_limits<int32_t>::max()) + 1);

  b.push_back(wire::kCompactStop);
  return b;
}

std::vector<uint8_t> protobufPackedListLengthOverrunMessage() {
  std::vector<uint8_t> b;

  putUVarint(b, (static_cast<uint64_t>(3) << 3) | 2);
  putUVarint(b, 5);
  putUVarint(b, 10);

  return b;
}

std::vector<uint8_t> protobufNestedStructLengthOverrunMessage() {
  std::vector<uint8_t> b;

  putUVarint(b, (static_cast<uint64_t>(1) << 3) | 2);
  putUVarint(b, 4);
  putUVarint(b, (static_cast<uint64_t>(1) << 3) | 0);

  return b;
}

std::vector<uint8_t> protobufNestedStructMessage() {
  std::vector<uint8_t> b;

  putUVarint(b, (static_cast<uint64_t>(1) << 3) | 2);
  putUVarint(b, 2);
  putUVarint(b, (static_cast<uint64_t>(1) << 3) | 0);
  putUVarint(b, 14);

  return b;
}

std::vector<uint8_t> binaryNestedStructMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTStruct);
  putI16BE(b, 1);
  b.push_back(kTI32);
  putI16BE(b, 1);
  putI32BE(b, 7);
  b.push_back(kTStop);
  b.push_back(kTStop);

  return b;
}

// test.Sample{id=7} followed by field 9, which test.Sample does not define.
std::vector<uint8_t> binaryUnknownFieldMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTI32);
  putI16BE(b, 1);
  putI32BE(b, 7);

  b.push_back(kTI32);
  putI16BE(b, 9);
  putI32BE(b, 1);

  b.push_back(kTStop);
  return b;
}

// test.Outer{inner=test.Inner{id=7}} where the nested struct also carries
// field 2, which test.Inner does not define.
std::vector<uint8_t> binaryNestedUnknownFieldMessage() {
  std::vector<uint8_t> b;

  b.push_back(kTStruct);
  putI16BE(b, 1);
  b.push_back(kTI32);
  putI16BE(b, 1);
  putI32BE(b, 7);
  b.push_back(kTI32);
  putI16BE(b, 2);
  putI32BE(b, 1);
  b.push_back(kTStop);
  b.push_back(kTStop);

  return b;
}

std::vector<uint8_t> compactUnknownFieldMessage() {
  std::vector<uint8_t> b;

  b.push_back(static_cast<uint8_t>((9 << 4) | wire::kCompactI32));
  putUVarint(b, 2); // zigzag(1)

  b.push_back(wire::kCompactStop);
  return b;
}

std::vector<uint8_t> protobufUnknownFieldMessage() {
  std::vector<uint8_t> b;

  putUVarint(b, (static_cast<uint64_t>(9) << 3) | 0);
  putUVarint(b, 1);

  return b;
}

// A single Compact i32 field set to 7. IDs outside 1-15 of the previous ID use
// the long-form header: the type byte, then the zigzag-encoded field ID.
std::vector<uint8_t> compactLongFormI32Message(int16_t fieldId) {
  std::vector<uint8_t> b;

  b.push_back(wire::kCompactI32);
  putUVarint(b, fieldId >= 0 ? 2 * fieldId : -2 * fieldId - 1);
  putUVarint(b, 14); // zigzag(7)

  b.push_back(wire::kCompactStop);
  return b;
}

// A single protobuf varint field set to sint32 7.
std::vector<uint8_t> protobufI32Message(uint64_t fieldNumber) {
  std::vector<uint8_t> b;

  putUVarint(b, fieldNumber << 3);
  putUVarint(b, 14); // zigzag(7)

  return b;
}

std::string enumBinaryMessage(fixture::Color color) {
  fixture::EnumSample value;
  value.color() = color;
  return BinarySerializer::serialize<std::string>(value);
}

std::vector<uint8_t> toBytes(const folly::IOBuf& buf) {
  auto c = buf.cloneCoalescedAsValue();
  return std::vector<uint8_t>(c.data(), c.data() + c.length());
}

TEST_F(InterpreterRoundTripTest, CompactBinaryRoundTripIsIdentity) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());

  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  const std::vector<uint8_t> binary0 = sampleBinaryMessage();
  auto binary0Buf =
      folly::IOBuf::wrapBufferAsValue(binary0.data(), binary0.size());

  // Binary -> Compact gives a golden Compact buffer (derived, not hardcoded).
  auto compact0 = binaryToCompact.transcode(binary0Buf);
  ASSERT_FALSE(compact0.hasError()) << compact0.error().message;

  // Compact -> Binary should reproduce the original Binary bytes exactly.
  auto binary1 = compactToBinary.transcode(**compact0);
  ASSERT_FALSE(binary1.hasError()) << binary1.error().message;
  EXPECT_EQ(toBytes(**binary1), binary0);

  // Binary -> Compact again must land back on the golden Compact buffer.
  auto compact1 = binaryToCompact.transcode(**binary1);
  ASSERT_FALSE(compact1.hasError()) << compact1.error().message;
  EXPECT_EQ(toBytes(**compact1), toBytes(**compact0));
}

TEST_F(InterpreterRoundTripTest, DispatchesFieldsByIdWhenWireOrderDiffers) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());

  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  const std::vector<uint8_t> binary0 = sampleBinaryMessageOutOfOrder();
  auto binary0Buf =
      folly::IOBuf::wrapBufferAsValue(binary0.data(), binary0.size());

  auto compact0 = binaryToCompact.transcode(binary0Buf);
  ASSERT_FALSE(compact0.hasError()) << compact0.error().message;

  auto binary1 = compactToBinary.transcode(**compact0);
  ASSERT_FALSE(binary1.hasError()) << binary1.error().message;
  EXPECT_EQ(toBytes(**binary1), binary0);
}

TEST_F(InterpreterRoundTripTest, TruncatedInputYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  // Chop the message mid-value: keep field 1's header + only 2 of its 4 i32
  // payload bytes, so the reader runs off the end.
  std::vector<uint8_t> truncated = sampleBinaryMessage();
  truncated.resize(5);
  auto buf =
      folly::IOBuf::wrapBufferAsValue(truncated.data(), truncated.size());

  auto result = binaryToCompact.transcode(buf);
  ASSERT_TRUE(result.hasError());
  EXPECT_TRUE(
      result.error().code == TranscodeErrc::Truncated ||
      result.error().code == TranscodeErrc::Malformed)
      << "unexpected code: " << toString(result.error().code);
}

TEST_F(InterpreterRoundTripTest, WrongFieldTypeYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  auto input = binaryWrongTypeMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = binaryToCompact.transcode(buf);
  ASSERT_TRUE(result.hasError());
}

TEST_F(InterpreterRoundTripTest, NegativeBinaryContainerCountYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  auto input = binaryNegativeListCountMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = binaryToCompact.transcode(buf);
  ASSERT_TRUE(result.hasError());
}

TEST_F(InterpreterRoundTripTest, WrongBinaryListElementTypeYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  auto input = binaryWrongListElementTypeMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = binaryToCompact.transcode(buf);
  ASSERT_TRUE(result.hasError());
}

TEST_F(InterpreterRoundTripTest, OversizedCompactContainerCountYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  auto input = compactOversizedListCountMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = compactToBinary.transcode(buf);
  ASSERT_TRUE(result.hasError());
}

TEST_F(InterpreterRoundTripTest, ProtobufPackedLengthOverrunYieldsError) {
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter protobufToBinary{fuse(protobuf, binary)};

  auto input = protobufPackedListLengthOverrunMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = protobufToBinary.transcode(buf);
  ASSERT_TRUE(result.hasError());
}

TEST_F(InterpreterRoundTripTest, ProtobufNestedLengthOverrunYieldsError) {
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, outerNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, outerNode());
  TranscodeInterpreter protobufToBinary{fuse(protobuf, binary)};

  auto input = protobufNestedStructLengthOverrunMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = protobufToBinary.transcode(buf);
  ASSERT_TRUE(result.hasError());
}

TEST_F(InterpreterRoundTripTest, ProtobufNestedStructWritesThriftStop) {
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, outerNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, outerNode());
  TranscodeInterpreter protobufToBinary{fuse(protobuf, binary)};

  auto input = protobufNestedStructMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());

  auto result = protobufToBinary.transcode(buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_EQ(toBytes(**result), binaryNestedStructMessage());
}

TEST_F(InterpreterRoundTripTest, NegativeFieldIdRoundTripsThroughProtobuf) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, legacyNode());
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, legacyNode());
  TranscodeInterpreter compactToProtobuf{fuse(compact, protobuf)};
  TranscodeInterpreter protobufToCompact{fuse(protobuf, compact)};

  auto input = compactLongFormI32Message(-1);
  auto toProtobuf = compactToProtobuf.transcode(
      folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  ASSERT_FALSE(toProtobuf.hasError()) << toProtobuf.error().message;
  EXPECT_EQ(toBytes(**toProtobuf), protobufI32Message(32767 - (-1)));

  auto backToCompact = protobufToCompact.transcode(**toProtobuf);
  ASSERT_FALSE(backToCompact.hasError()) << backToCompact.error().message;
  EXPECT_EQ(toBytes(**backToCompact), input);
}

TEST_F(InterpreterRoundTripTest, WriteFieldIdRenumbersProtobufOutput) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, resultNode());
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, resultNode());
  std::get<StructOp>(protobuf.root).fields.front().writeFieldId = 1;
  TranscodeInterpreter compactToProtobuf{fuse(compact, protobuf)};

  auto input = compactLongFormI32Message(0);
  auto result = compactToProtobuf.transcode(
      folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_EQ(toBytes(**result), protobufI32Message(1));
}

TEST_F(InterpreterRoundTripTest, UnknownBinaryFieldYieldsError) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  auto input = binaryUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  EXPECT_TRUE(binaryToCompact.transcode(buf).hasError());
}

TEST_F(InterpreterRoundTripTest, UnknownNestedFieldYieldsError) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, outerNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, outerNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  auto input = binaryNestedUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  EXPECT_TRUE(binaryToCompact.transcode(buf).hasError());
}

TEST_F(InterpreterRoundTripTest, UnknownCompactFieldYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  auto input = compactUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  EXPECT_TRUE(compactToBinary.transcode(buf).hasError());
}

TEST_F(InterpreterRoundTripTest, UnknownProtobufFieldYieldsError) {
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  TranscodeInterpreter protobufToBinary{fuse(protobuf, binary)};

  auto input = protobufUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  EXPECT_TRUE(protobufToBinary.transcode(buf).hasError());
}

TEST_F(InterpreterRoundTripTest, UnknownFieldYieldsErrorWhenWritingJson) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  TranscodeInterpreter binaryToJson{fuse(binary, json)};

  auto input = binaryUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  EXPECT_TRUE(binaryToJson.transcode(buf).hasError());
}

TEST_F(InterpreterRoundTripTest, SkipModeDropsUnknownBinaryField) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto plan = fuse(binary, compact);
  setUnknownFieldMode(plan, UnknownFieldMode::Skip);
  TranscodeInterpreter binaryToCompact{std::move(plan)};

  auto input = binaryUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto result = binaryToCompact.transcode(buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;
  const std::vector<uint8_t> expected = {
      (1 << 4) | wire::kCompactI32, 14, wire::kCompactStop};
  EXPECT_EQ(toBytes(**result), expected);
}

TEST_F(InterpreterRoundTripTest, SkipModeDropsUnknownCompactField) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  auto plan = fuse(compact, binary);
  setUnknownFieldMode(plan, UnknownFieldMode::Skip);
  TranscodeInterpreter compactToBinary{std::move(plan)};

  auto input = compactUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto result = compactToBinary.transcode(buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_EQ(toBytes(**result), std::vector<uint8_t>{kTStop});
}

TEST_F(InterpreterRoundTripTest, SkipModeDropsUnknownProtobufField) {
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  auto plan = fuse(protobuf, binary);
  setUnknownFieldMode(plan, UnknownFieldMode::Skip);
  TranscodeInterpreter protobufToBinary{std::move(plan)};

  auto input = protobufUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto result = protobufToBinary.transcode(buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_EQ(toBytes(**result), std::vector<uint8_t>{kTStop});
}

TEST_F(InterpreterRoundTripTest, SkipModeReachesNestedStructs) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, outerNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, outerNode());
  auto plan = fuse(binary, compact);
  setUnknownFieldMode(plan, UnknownFieldMode::Skip);
  TranscodeInterpreter binaryToCompact{std::move(plan)};

  auto input = binaryNestedUnknownFieldMessage();
  auto buf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto result = binaryToCompact.transcode(buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;
  const std::vector<uint8_t> expected = {
      (1 << 4) | wire::kCompactStruct,
      (1 << 4) | wire::kCompactI32,
      14,
      wire::kCompactStop,
      wire::kCompactStop};
  EXPECT_EQ(toBytes(**result), expected);
}

TEST_F(InterpreterRoundTripTest, BinarySignedScalarsTranscodeToJson) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, scalarNode());
  auto json = makeCodec(WireProtocol::Json, scalarNode());
  TranscodeInterpreter binaryToJson{fuse(binary, json)};

  const std::vector<uint8_t> binary0 = scalarBinaryMessage();
  auto binary0Buf =
      folly::IOBuf::wrapBufferAsValue(binary0.data(), binary0.size());

  auto result = binaryToJson.transcode(binary0Buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;

  auto jsonBytes = toBytes(**result);
  EXPECT_EQ(
      std::string(jsonBytes.begin(), jsonBytes.end()), R"({"b":-2,"s":-1})");
}

TEST_F(InterpreterRoundTripTest, BinaryEnumTranscodesToJsonNameWhenKnown) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, enumNode());
  auto json = makeCodec(WireProtocol::Json, enumNode());
  TranscodeInterpreter binaryToJson{fuse(binary, json)};

  auto binary0 = enumBinaryMessage(fixture::Color::RED);
  auto binary0Buf = folly::IOBuf::copyBuffer(binary0.data(), binary0.size());

  auto result = binaryToJson.transcode(*binary0Buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;

  auto jsonBytes = toBytes(**result);
  EXPECT_EQ(
      std::string(jsonBytes.begin(), jsonBytes.end()), R"({"color":"RED"})");
}

TEST_F(InterpreterRoundTripTest, BinaryEnumTranscodesToJsonNumberWhenUnknown) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, enumNode());
  auto json = makeCodec(WireProtocol::Json, enumNode());
  TranscodeInterpreter binaryToJson{fuse(binary, json)};

  auto binary0 = enumBinaryMessage(static_cast<fixture::Color>(99));
  auto binary0Buf = folly::IOBuf::copyBuffer(binary0.data(), binary0.size());

  auto result = binaryToJson.transcode(*binary0Buf);
  ASSERT_FALSE(result.hasError()) << result.error().message;

  auto jsonBytes = toBytes(**result);
  EXPECT_EQ(std::string(jsonBytes.begin(), jsonBytes.end()), R"({"color":99})");
}

TEST_F(InterpreterRoundTripTest, CompactContainerBoolsKeepTheirValues) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, boolContainersNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, boolContainersNode());
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  fixture::BoolContainers value;
  value.flags() = {false, true};
  value.flagSet() = {false};
  value.countsByFlag() = {{false, 1}, {true, -1}};
  const auto input = CompactSerializer::serialize<std::string>(value);

  auto result = compactToBinary.transcode(
      folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  ASSERT_FALSE(result.hasError()) << result.error().message;

  EXPECT_EQ(
      BinarySerializer::deserialize<fixture::BoolContainers>(result->get()),
      value);
}

// A Compact test.BoolContainers whose `flags` holds one element byte.
std::vector<uint8_t> compactBoolListMessage(uint8_t element) {
  return {
      static_cast<uint8_t>((1 << 4) | wire::kCompactList),
      static_cast<uint8_t>((1 << 4) | wire::kCompactBooleanTrue),
      element,
      wire::kCompactStop,
  };
}

TEST_F(InterpreterRoundTripTest, CompactContainerBoolByteZeroReadsAsFalse) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, boolContainersNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, boolContainersNode());
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  auto input = compactBoolListMessage(0);
  auto result = compactToBinary.transcode(
      folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  ASSERT_FALSE(result.hasError()) << result.error().message;

  auto back =
      BinarySerializer::deserialize<fixture::BoolContainers>(result->get());
  EXPECT_EQ(*back.flags(), std::vector<bool>{false});
}

TEST_F(InterpreterRoundTripTest, CompactContainerBoolByteAboveTwoYieldsError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, boolContainersNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, boolContainersNode());
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  auto input = compactBoolListMessage(3);
  auto result = compactToBinary.transcode(
      folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  ASSERT_TRUE(result.hasError());
  EXPECT_EQ(result.error().code, TranscodeErrc::Malformed);
}

// A Binary test.BoolSample with `flag` set to `fieldByte` and `flags` holding
// one element `elementByte`.
std::vector<uint8_t> binaryBoolMessage(uint8_t fieldByte, uint8_t elementByte) {
  std::vector<uint8_t> b;

  b.push_back(kTBool);
  putI16BE(b, 1);
  b.push_back(fieldByte);

  b.push_back(kTList);
  putI16BE(b, 2);
  b.push_back(kTBool);
  putI32BE(b, 1);
  b.push_back(elementByte);

  b.push_back(kTStop);
  return b;
}

TEST_F(InterpreterRoundTripTest, BinaryBoolByteAboveOneYieldsError) {
  auto binary = makeCodec(WireProtocol::ThriftBinary, boolNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, boolNode());
  TranscodeInterpreter binaryToCompact{fuse(binary, compact)};

  auto transcode = [&](const std::vector<uint8_t>& input) {
    return binaryToCompact.transcode(
        folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  };

  auto valid = transcode(binaryBoolMessage(1, 0));
  EXPECT_FALSE(valid.hasError()) << valid.error().message;

  auto badField = transcode(binaryBoolMessage(2, 0));
  ASSERT_TRUE(badField.hasError());
  EXPECT_EQ(badField.error().code, TranscodeErrc::Malformed);

  auto badElement = transcode(binaryBoolMessage(1, 0xFF));
  ASSERT_TRUE(badElement.hasError());
  EXPECT_EQ(badElement.error().code, TranscodeErrc::Malformed);
}

// A Compact test.NarrowInts whose i16 `a` and i32 `b` carry the zigzag varints
// `a` and `b`, which may be out of range for those widths.
std::vector<uint8_t> compactNarrowIntsMessage(uint64_t a, uint64_t b) {
  std::vector<uint8_t> out;
  out.push_back(static_cast<uint8_t>((1 << 4) | wire::kCompactI16));
  putUVarint(out, a);
  out.push_back(static_cast<uint8_t>((1 << 4) | wire::kCompactI32));
  putUVarint(out, b);
  out.push_back(wire::kCompactStop);
  return out;
}

TEST_F(InterpreterRoundTripTest, WideningRejectsValuesOutOfSourceRange) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, narrowIntsNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, wideIntsNode());
  TranscodeInterpreter compactToBinary{fuse(compact, binary)};

  auto transcode = [&](const std::vector<uint8_t>& input) {
    return compactToBinary.transcode(
        folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  };

  // zigzag(-2) == 3, zigzag(7) == 14
  auto inRange = transcode(compactNarrowIntsMessage(3, 14));
  ASSERT_FALSE(inRange.hasError()) << inRange.error().message;
  std::vector<uint8_t> expected;
  expected.push_back(kTI32);
  putI16BE(expected, 1);
  putI32BE(expected, -2);
  expected.push_back(kTI64);
  putI16BE(expected, 2);
  putI32BE(expected, 0);
  putI32BE(expected, 7);
  expected.push_back(kTStop);
  EXPECT_EQ(toBytes(**inRange), expected);

  // zigzag(40000) == 80000, above the i16 maximum.
  auto i16TooBig = transcode(compactNarrowIntsMessage(80000, 14));
  ASSERT_TRUE(i16TooBig.hasError());
  EXPECT_EQ(i16TooBig.error().code, TranscodeErrc::Malformed);

  // zigzag(2^34 - 1), above the i32 maximum.
  auto i32TooBig =
      transcode(compactNarrowIntsMessage(3, (uint64_t{1} << 35) - 2));
  ASSERT_TRUE(i32TooBig.hasError());
  EXPECT_EQ(i32TooBig.error().code, TranscodeErrc::Malformed);
}

constexpr uint8_t kProtobufVarint = 0;
constexpr uint8_t kProtobufLengthDelimited = 2;

uint64_t zigzag(int64_t v) {
  return (static_cast<uint64_t>(v) << 1) ^ static_cast<uint64_t>(v >> 63);
}

void putProtobufTag(
    std::vector<uint8_t>& out, uint32_t fieldNumber, uint8_t wireType) {
  putUVarint(out, (fieldNumber << 3) | wireType);
}

// A length-delimited record. Clients write its length canonically; the
// interpreter writes a length it learns after the body as a five-byte varint.
void putRecord(
    std::vector<uint8_t>& out,
    uint32_t fieldNumber,
    const std::vector<uint8_t>& body,
    bool padded = false) {
  putProtobufTag(out, fieldNumber, kProtobufLengthDelimited);
  if (padded) {
    for (int shift = 0; shift < 28; shift += 7) {
      out.push_back(
          static_cast<uint8_t>(((body.size() >> shift) & 0x7F) | 0x80));
    }
    out.push_back(static_cast<uint8_t>(body.size() >> 28));
  } else {
    putUVarint(out, body.size());
  }
  out.insert(out.end(), body.begin(), body.end());
}

void putVarintField(
    std::vector<uint8_t>& out, uint32_t fieldNumber, uint64_t v) {
  putProtobufTag(out, fieldNumber, kProtobufVarint);
  putUVarint(out, v);
}

std::vector<uint8_t> protobufItem(int32_t id) {
  std::vector<uint8_t> item;
  putVarintField(item, 1, zigzag(id));
  return item;
}

std::string asString(const std::vector<uint8_t>& bytes) {
  return std::string(bytes.begin(), bytes.end());
}

TEST_F(InterpreterRoundTripTest, ThriftContainersWriteProtobufFieldsAndMaps) {
  fixture::Containers value;
  value.nums() = {1, -1};
  value.tags() = {"a"};
  value.items()->emplace_back().id() = 3;
  value.scores()["k"] = 5;
  value.itemsByColor()[fixture::Color::BLUE].id() = 7;

  auto result = transcode(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      CompactSerializer::serialize<std::string>(value));

  std::vector<uint8_t> score;
  putRecord(score, 1, {'k'});
  putVarintField(score, 2, zigzag(5));
  std::vector<uint8_t> itemByColor;
  putVarintField(itemByColor, 1, zigzag(2));
  putRecord(itemByColor, 2, protobufItem(7), /*padded=*/true);
  std::vector<uint8_t> expected;
  putRecord(
      expected,
      1,
      {static_cast<uint8_t>(zigzag(1)), static_cast<uint8_t>(zigzag(-1))},
      /*padded=*/true);
  putRecord(expected, 2, {'a'});
  putRecord(expected, 3, protobufItem(3), /*padded=*/true);
  putRecord(expected, 4, score, /*padded=*/true);
  putRecord(expected, 5, itemByColor, /*padded=*/true);
  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_EQ(toBytes(**result), expected);
}

TEST_F(InterpreterRoundTripTest, EmptyThriftContainersWriteNoProtobufFields) {
  auto result = transcode(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      CompactSerializer::serialize<std::string>(fixture::Containers{}));

  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_TRUE(toBytes(**result).empty());
}

TEST_F(InterpreterRoundTripTest, ContainersRoundTripThroughProtobuf) {
  fixture::Containers value;
  value.nums() = {1, -2, 300000};
  value.tags() = {"first", "", "third"};
  value.items()->emplace_back().id() = 1;
  value.items()->emplace_back().id() = -9;
  value.scores() = {{"a", 1}, {"b", -2}};
  value.itemsByColor()[fixture::Color::RED].id() = 4;
  value.itemsByColor()[fixture::Color::BLUE].id() = 5;

  auto protobuf = transcode(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      CompactSerializer::serialize<std::string>(value));
  ASSERT_FALSE(protobuf.hasError()) << protobuf.error().message;
  const auto protobufBytes = asString(toBytes(**protobuf));
  auto compact = transcode(
      WireProtocol::ProtobufBinary, WireProtocol::ThriftCompact, protobufBytes);
  auto binary = transcode(
      WireProtocol::ProtobufBinary, WireProtocol::ThriftBinary, protobufBytes);

  ASSERT_FALSE(compact.hasError()) << compact.error().message;
  EXPECT_EQ(
      CompactSerializer::deserialize<fixture::Containers>(compact->get()),
      value);
  ASSERT_FALSE(binary.hasError()) << binary.error().message;
  EXPECT_EQ(
      BinarySerializer::deserialize<fixture::Containers>(binary->get()), value);
}

TEST_F(
    InterpreterRoundTripTest,
    ProtobufMapEntriesReadInAnyOrderWithMissingPartsDefaulted) {
  std::vector<uint8_t> valueFirst;
  putVarintField(valueFirst, 2, zigzag(5));
  putRecord(valueFirst, 1, {'k'});
  std::vector<uint8_t> keyOnly;
  putRecord(keyOnly, 1, {'z'});
  putVarintField(keyOnly, 3, 9); // unknown entry fields are skipped
  std::vector<uint8_t> valueOnly;
  putRecord(valueOnly, 2, protobufItem(7));
  std::vector<uint8_t> redKeyOnly;
  putVarintField(redKeyOnly, 1, zigzag(1));
  std::vector<uint8_t> input;
  putRecord(input, 2, {'x'});
  putRecord(input, 2, {'y'});
  putRecord(input, 3, protobufItem(1));
  putRecord(input, 3, protobufItem(2));
  putRecord(input, 4, valueFirst);
  putRecord(input, 4, keyOnly);
  putRecord(input, 5, valueOnly);
  putRecord(input, 5, redKeyOnly);

  auto result = transcode(
      WireProtocol::ProtobufBinary,
      WireProtocol::ThriftCompact,
      asString(input));

  fixture::Containers expected;
  expected.tags() = {"x", "y"};
  expected.items()->emplace_back().id() = 1;
  expected.items()->emplace_back().id() = 2;
  expected.scores() = {{"k", 5}, {"z", 0}};
  expected.itemsByColor()[fixture::Color::UNKNOWN].id() = 7;
  expected.itemsByColor()[fixture::Color::RED];
  ASSERT_FALSE(result.hasError()) << result.error().message;
  EXPECT_EQ(
      CompactSerializer::deserialize<fixture::Containers>(result->get()),
      expected);
}

TEST_F(InterpreterRoundTripTest, InterleavedProtobufRepeatedFieldIsRejected) {
  std::vector<uint8_t> input;
  putRecord(input, 2, {'x'});
  putRecord(input, 1, {static_cast<uint8_t>(zigzag(1))});
  putRecord(input, 2, {'y'});

  EXPECT_TRUE(transcode(
                  WireProtocol::ProtobufBinary,
                  WireProtocol::ThriftCompact,
                  asString(input))
                  .hasError());
}

TEST_F(InterpreterRoundTripTest, CustomDefaultFollowsProtobufPresence) {
  const CodecOptions options{.customDefaultsHavePresence = true};
  auto protobuf =
      makeCodec(WireProtocol::ProtobufBinary, withDefaultNode(), options);
  auto compact = makeCodec(WireProtocol::ThriftCompact, withDefaultNode());
  TranscodeInterpreter toCompact{fuse(protobuf, compact)};
  TranscodeInterpreter toProtobuf{fuse(compact, protobuf)};

  // An absent field reads back as the custom default.
  auto absent = toCompact.transcode(folly::IOBuf());
  ASSERT_FALSE(absent.hasError()) << absent.error().message;
  EXPECT_EQ(
      *CompactSerializer::deserialize<fixture::WithDefault>(absent->get())
           .count(),
      42);

  // A present zero stays zero.
  fixture::WithDefault zero;
  zero.count() = 0;
  const auto input = CompactSerializer::serialize<std::string>(zero);
  auto message = toProtobuf.transcode(
      folly::IOBuf::wrapBufferAsValue(input.data(), input.size()));
  ASSERT_FALSE(message.hasError()) << message.error().message;
  auto back = toCompact.transcode(**message);
  ASSERT_FALSE(back.hasError()) << back.error().message;
  EXPECT_EQ(
      *CompactSerializer::deserialize<fixture::WithDefault>(back->get())
           .count(),
      0);
}

std::string compactWrapped(const fixture::Wrapped& value) {
  return CompactSerializer::serialize<std::string>(value);
}

fixture::Wrapped readCompactWrapped(const folly::IOBuf& buf) {
  return CompactSerializer::deserialize<fixture::Wrapped>(&buf);
}

class WrapperMessageTest : public InterpreterRoundTripTest {
 protected:
  static constexpr CodecOptions kOptions{.dropOptionalContainerPresence = true};

  folly::Expected<std::unique_ptr<folly::IOBuf>, TranscodeError> toProtobuf(
      const std::string& compact) {
    TranscodeInterpreter interpreter{fuse(
        makeCodec(WireProtocol::ThriftCompact, wrappedNode()),
        makeCodec(WireProtocol::ProtobufBinary, wrappedNode(), kOptions))};
    return interpreter.transcode(
        folly::IOBuf::wrapBufferAsValue(compact.data(), compact.size()));
  }

  folly::Expected<std::unique_ptr<folly::IOBuf>, TranscodeError> toCompact(
      const folly::IOBuf& protobuf) {
    TranscodeInterpreter interpreter{fuse(
        makeCodec(WireProtocol::ProtobufBinary, wrappedNode(), kOptions),
        makeCodec(WireProtocol::ThriftCompact, wrappedNode()))};
    return interpreter.transcode(protobuf);
  }

  void expectRoundTrip(const fixture::Wrapped& value) {
    auto protobuf = toProtobuf(compactWrapped(value));
    ASSERT_FALSE(protobuf.hasError()) << protobuf.error().message;
    auto compact = toCompact(**protobuf);
    ASSERT_FALSE(compact.hasError()) << compact.error().message;
    EXPECT_EQ(readCompactWrapped(**compact), value);
  }
};

TEST_F(WrapperMessageTest, NestedContainersRoundTrip) {
  fixture::Wrapped value;
  value.rows() = {{1, -2}, {}, {3}};
  value.groups() = {{"a", {"x", "y"}}, {"b", {}}};
  value.choice()->nums() = {};
  expectRoundTrip(value);
}

TEST_F(WrapperMessageTest, EveryContainerUnionMemberRoundTrips) {
  fixture::Wrapped nums;
  nums.choice()->nums() = {4, 5};
  expectRoundTrip(nums);

  fixture::Wrapped tags;
  tags.choice()->tags() = {"p", "q"};
  expectRoundTrip(tags);

  fixture::Wrapped scores;
  scores.choice()->scores() = {{"k", 9}};
  expectRoundTrip(scores);
}

TEST_F(WrapperMessageTest, WrappersAreOneFieldMessages) {
  fixture::Wrapped value;
  value.rows() = {{1, 2}, {}};
  value.choice()->nums() = {3};
  auto protobuf = toProtobuf(compactWrapped(value));
  ASSERT_FALSE(protobuf.hasError()) << protobuf.error().message;

  // rows: two occurrences of field 1, each a message whose field 1 is a
  // packed sint32 list; an empty row is an empty message. choice: field 3,
  // a message whose field 1 is the wrapper of `nums`. The writer reserves
  // five bytes for every length.
  const auto length = [](uint8_t size) {
    return std::vector<uint8_t>{
        static_cast<uint8_t>(0x80 | size), 0x80, 0x80, 0x80, 0x00};
  };
  std::vector<uint8_t> expected;
  const auto append = [&](std::vector<uint8_t> bytes) {
    expected.insert(expected.end(), bytes.begin(), bytes.end());
  };
  append({0x0a}); // rows[0] = [1, 2]
  append(length(8));
  append({0x0a});
  append(length(2));
  append({0x02, 0x04});
  append({0x0a}); // rows[1] = []
  append(length(0));
  append({0x1a}); // choice.nums = [3]
  append(length(13));
  append({0x0a});
  append(length(7));
  append({0x0a});
  append(length(1));
  append({0x06});
  EXPECT_EQ(toBytes(**protobuf), expected);
}

TEST_F(WrapperMessageTest, EmptyWrapperIsAnEmptyContainer) {
  // choice: field 3 holding field 1, an empty `nums` wrapper.
  const std::vector<uint8_t> protobuf{0x1a, 0x02, 0x0a, 0x00};
  auto compact = toCompact(
      folly::IOBuf::wrapBufferAsValue(protobuf.data(), protobuf.size()));
  ASSERT_FALSE(compact.hasError()) << compact.error().message;

  fixture::Wrapped expected;
  expected.choice()->nums() = {};
  EXPECT_EQ(readCompactWrapped(**compact), expected);
}

TEST_F(WrapperMessageTest, EmptyMapWrapperIsAnEmptyMap) {
  // choice: field 3 holding field 3, an empty `scores` wrapper.
  const std::vector<uint8_t> protobuf{0x1a, 0x02, 0x1a, 0x00};
  auto compact = toCompact(
      folly::IOBuf::wrapBufferAsValue(protobuf.data(), protobuf.size()));
  ASSERT_FALSE(compact.hasError()) << compact.error().message;

  fixture::Wrapped expected;
  expected.choice()->scores() = {};
  EXPECT_EQ(readCompactWrapped(**compact), expected);
}

TEST_F(WrapperMessageTest, MapEntryWithoutAValueHoldsAnEmptyContainer) {
  // groups: field 2, one entry whose key is "b" and whose value is left out;
  // choice: an empty `nums` wrapper.
  const std::vector<uint8_t> protobuf{
      0x12, 0x03, 0x0a, 0x01, 'b', 0x1a, 0x02, 0x0a, 0x00};
  auto compact = toCompact(
      folly::IOBuf::wrapBufferAsValue(protobuf.data(), protobuf.size()));
  ASSERT_FALSE(compact.hasError()) << compact.error().message;

  fixture::Wrapped expected;
  expected.groups() = {{"b", {}}};
  expected.choice()->nums() = {};
  EXPECT_EQ(readCompactWrapped(**compact), expected);
}

TEST_F(WrapperMessageTest, SkipModeDropsUnknownFieldsInWrappers) {
  auto plan = fuse(
      makeCodec(WireProtocol::ProtobufBinary, wrappedNode(), kOptions),
      makeCodec(WireProtocol::ThriftCompact, wrappedNode()));
  setUnknownFieldMode(plan, UnknownFieldMode::Skip);
  TranscodeInterpreter interpreter{std::move(plan)};

  // choice: a `nums` wrapper holding only an unknown varint field 2.
  const std::vector<uint8_t> protobuf{0x1a, 0x04, 0x0a, 0x02, 0x10, 0x01};
  auto compact = interpreter.transcode(
      folly::IOBuf::wrapBufferAsValue(protobuf.data(), protobuf.size()));
  ASSERT_FALSE(compact.hasError()) << compact.error().message;

  fixture::Wrapped expected;
  expected.choice()->nums() = {};
  EXPECT_EQ(readCompactWrapped(**compact), expected);
}

TEST_F(WrapperMessageTest, OptionalContainerWithoutPresence) {
  fixture::Wrapped set;
  set.choice()->nums() = {};
  set.maybe() = {7};
  expectRoundTrip(set);

  fixture::Wrapped empty;
  empty.choice()->nums() = {};
  empty.maybe() = std::vector<int32_t>{};
  auto protobuf = toProtobuf(compactWrapped(empty));
  ASSERT_FALSE(protobuf.hasError()) << protobuf.error().message;
  auto compact = toCompact(**protobuf);
  ASSERT_FALSE(compact.hasError()) << compact.error().message;
  EXPECT_FALSE(readCompactWrapped(**compact).maybe().has_value())
      << "a set but empty container has no protobuf presence";
}

} // namespace
} // namespace apache::thrift::transcode

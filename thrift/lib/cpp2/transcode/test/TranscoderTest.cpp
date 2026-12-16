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

#include <thrift/lib/cpp2/transcode/Transcoder.h>

#include <thrift/lib/cpp2/transcode/CodecFactory.h>
#include <thrift/lib/cpp2/transcode/TranscodePlan.h>

#include <gtest/gtest.h>

#include <thrift/lib/cpp2/dynamic/TypeSystem.h>
#include <thrift/lib/cpp2/dynamic/TypeSystemBuilder.h>

#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace apache::thrift::transcode {
namespace {

using def = type_system::TypeSystemBuilder::DefinitionHelper;
using type_system::TypeIds;

// Raw Thrift Binary-protocol TType bytes, used to hand-encode a sample message.
constexpr uint8_t kTStop = 0;
constexpr uint8_t kTI32 = 8;
constexpr uint8_t kTString = 11;
constexpr uint8_t kTList = 15;
constexpr uint8_t kCompactStop = 0;
constexpr uint8_t kCompactI32 = 5;

void putI16BE(std::vector<uint8_t>& out, int16_t v) {
  out.push_back(static_cast<uint8_t>((v >> 8) & 0xFF));
  out.push_back(static_cast<uint8_t>(v & 0xFF));
}

void putI32BE(std::vector<uint8_t>& out, int32_t v) {
  out.push_back(static_cast<uint8_t>((v >> 24) & 0xFF));
  out.push_back(static_cast<uint8_t>((v >> 16) & 0xFF));
  out.push_back(static_cast<uint8_t>((v >> 8) & 0xFF));
  out.push_back(static_cast<uint8_t>(v & 0xFF));
}

struct TranscoderTest : ::testing::Test {
  std::unique_ptr<type_system::TypeSystem> typeSystem;

  TranscoderTest() {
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
    typeSystem = std::move(builder).build();
  }

  const type_system::StructNode& sampleNode() {
    return typeSystem->getUserDefinedTypeOrThrow("test.Sample").asStruct();
  }

  TranscodePlan fuse(const Codec& source, const Codec& target) {
    auto plan = fuseCodecs(source, target);
    EXPECT_FALSE(plan.hasError()) << plan.error().message;
    return std::move(*plan);
  }
};

// A hand-built Thrift Binary message for
// test.Sample{id=7, name="hi", nums=[10, 20, 30]}.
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

std::vector<uint8_t> toBytes(const folly::IOBuf& buf) {
  auto c = buf.cloneCoalescedAsValue();
  return std::vector<uint8_t>(c.data(), c.data() + c.length());
}

folly::IOBuf wrapString(std::string_view value) {
  return folly::IOBuf::wrapBufferAsValue(value.data(), value.size());
}

folly::ByteRange byteRange(const std::string& value) {
  const auto* begin = reinterpret_cast<const unsigned char*>(value.data());
  return {begin, begin + value.size()};
}

ScalarFieldOverrides overrideRange(
    const std::vector<ScalarFieldOverride>& overrides) {
  return {overrides.data(), overrides.data() + overrides.size()};
}

TranscoderOptions allowExperimentalProtocols() {
  TranscoderOptions options;
  options.unsupportedPlanPolicy =
      UnsupportedPlanPolicy::AllowExperimentalProtocols;
  return options;
}

TEST_F(TranscoderTest, InterpreterTranscodesCompactToBinary) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());

  // Derive a golden Compact buffer from the hand-built Binary message.
  auto seed = makeTranscoder(fuse(binary, compact), Engine::Interpreter);
  ASSERT_FALSE(seed.hasError()) << seed.error().message;
  const std::vector<uint8_t> binary0 = sampleBinaryMessage();
  auto binary0Buf =
      folly::IOBuf::wrapBufferAsValue(binary0.data(), binary0.size());
  auto compact0 = (*seed)->transcode(binary0Buf);
  ASSERT_FALSE(compact0.hasError()) << compact0.error().message;

  auto transcoder = makeTranscoder(fuse(compact, binary), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;
  EXPECT_EQ((*transcoder)->engine(), Engine::Interpreter);

  // Compact -> Binary through the engine must reproduce the original bytes.
  auto binary1 = (*transcoder)->transcode(**compact0);
  ASSERT_FALSE(binary1.hasError()) << binary1.error().message;
  EXPECT_EQ(toBytes(**binary1), binary0);
}

TEST_F(TranscoderTest, FlattenedCompactStructWritesActiveFieldValue) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto plan = fuse(compact, json);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const std::vector<uint8_t> input = {0x15, 0x0E, kCompactStop};
  auto inputBuf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto output = (*transcoder)->transcode(inputBuf);

  ASSERT_FALSE(output.hasError()) << output.error().message;
  const std::vector<uint8_t> expected = {'7'};
  EXPECT_EQ(toBytes(**output), expected);
}

TEST_F(TranscoderTest, FlattenedJsonStructWritesActiveFieldValue) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto plan = fuse(json, compact);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  auto output = (*transcoder)->transcode(wrapString(R"({"id":7})"));

  ASSERT_FALSE(output.hasError()) << output.error().message;
  const std::vector<uint8_t> expected = {0x0E};
  EXPECT_EQ(toBytes(**output), expected);
}

TEST_F(TranscoderTest, FlattenedCompactStructRejectsEmptyInput) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto plan = fuse(compact, json);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const std::vector<uint8_t> input = {kCompactStop};
  auto inputBuf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto output = (*transcoder)->transcode(inputBuf);

  ASSERT_TRUE(output.hasError());
  EXPECT_EQ(output.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, FlattenedJsonStructRejectsEmptyInput) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto plan = fuse(json, compact);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  auto output = (*transcoder)->transcode(wrapString("{}"));

  ASSERT_TRUE(output.hasError());
  EXPECT_EQ(output.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, FlattenedStructRejectsMultipleFields) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto plan = fuse(compact, json);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const std::vector<uint8_t> input = {
      0x15, 0x0E, 0x18, 0x02, 'h', 'i', kCompactStop};
  auto inputBuf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto output = (*transcoder)->transcode(inputBuf);

  ASSERT_TRUE(output.hasError());
  EXPECT_EQ(output.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, FlattenedStructRejectsUnknownFieldEvenUnderSkipMode) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto plan = fuse(compact, json);
  setUnknownFieldMode(plan, UnknownFieldMode::Skip);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const std::vector<uint8_t> input = {0x45, 0x0E, kCompactStop};
  auto inputBuf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto output = (*transcoder)->transcode(inputBuf);

  ASSERT_TRUE(output.hasError());
  EXPECT_EQ(output.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, FlattenedCompactStructRejectsMismatchedWireType) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto plan = fuse(compact, json);
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const std::vector<uint8_t> input = {0x18, 0x01, 'x', kCompactStop};
  auto inputBuf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto output = (*transcoder)->transcode(inputBuf);

  ASSERT_TRUE(output.hasError());
  EXPECT_EQ(output.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, FlattenedCompactStructRejectsMissingFieldCommand) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto plan = fuse(compact, json);
  auto& op = std::get<StructOp>(plan.root);
  op.outputMode = StructOutputMode::Flattened;
  op.fields.front().command.reset();
  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const std::vector<uint8_t> input = {0x15, 0x0E, kCompactStop};
  auto inputBuf = folly::IOBuf::wrapBufferAsValue(input.data(), input.size());
  auto output = (*transcoder)->transcode(inputBuf);

  ASSERT_TRUE(output.hasError());
  EXPECT_EQ(output.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, JitEngineUnlinkedReturnsCompileError) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());

  auto transcoder = makeTranscoder(fuse(compact, binary), Engine::Jit);
  ASSERT_TRUE(transcoder.hasError());
  EXPECT_NE(transcoder.error().message.find("JIT"), std::string::npos)
      << transcoder.error().message;
}

TEST_F(TranscoderTest, JsonTargetsDoNotRequireExperimentalProtocolOptIn) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());

  auto compactToJson = makeTranscoder(fuse(compact, json), Engine::Interpreter);
  ASSERT_FALSE(compactToJson.hasError()) << compactToJson.error().message;
  EXPECT_EQ((*compactToJson)->engine(), Engine::Interpreter);

  auto binaryToJson = makeTranscoder(fuse(binary, json), Engine::Interpreter);
  ASSERT_FALSE(binaryToJson.hasError()) << binaryToJson.error().message;
  EXPECT_EQ((*binaryToJson)->engine(), Engine::Interpreter);
}

TEST_F(TranscoderTest, JsonObjectSourcesDoNotRequireExperimentalProtocolOptIn) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto binary = makeCodec(WireProtocol::ThriftBinary, sampleNode());

  auto jsonToCompact = makeTranscoder(fuse(json, compact), Engine::Interpreter);
  ASSERT_FALSE(jsonToCompact.hasError()) << jsonToCompact.error().message;
  EXPECT_EQ((*jsonToCompact)->engine(), Engine::Interpreter);

  auto jsonToBinary = makeTranscoder(fuse(json, binary), Engine::Interpreter);
  ASSERT_FALSE(jsonToBinary.hasError()) << jsonToBinary.error().message;
  EXPECT_EQ((*jsonToBinary)->engine(), Engine::Interpreter);
}

TEST_F(TranscoderTest, JsonSourceAppliesTopLevelScalarOverrides) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());

  auto transcoder = makeTranscoder(fuse(json, compact), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  std::string name = "hi";
  std::vector<ScalarFieldOverride> overrides{
      {2, ScalarOverrideValue::fromByteRange(byteRange(name))},
  };

  auto partialJson = wrapString(R"({"id":7})");
  auto actual = (*transcoder)->transcode(partialJson, overrideRange(overrides));
  ASSERT_FALSE(actual.hasError()) << actual.error().message;

  auto fullJson = wrapString(R"({"id":7,"name":"hi"})");
  auto expected = (*transcoder)->transcode(fullJson);
  ASSERT_FALSE(expected.hasError()) << expected.error().message;
  EXPECT_EQ(toBytes(**actual), toBytes(**expected));
}

TEST_F(TranscoderTest, ScalarOverrideCanFollowBodyField) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());

  auto jsonToCompact = makeTranscoder(fuse(json, compact), Engine::Interpreter);
  ASSERT_FALSE(jsonToCompact.hasError()) << jsonToCompact.error().message;

  std::vector<ScalarFieldOverride> overrides{
      {1, ScalarOverrideValue::fromInt64(8)}};

  auto jsonBody = wrapString(R"({"id":7,"name":"hi","nums":[10,20,30]})");
  auto actual = (*jsonToCompact)->transcode(jsonBody, overrideRange(overrides));
  ASSERT_FALSE(actual.hasError()) << actual.error().message;

  auto expected = (*jsonToCompact)->transcode(jsonBody);
  ASSERT_FALSE(expected.hasError()) << expected.error().message;
  auto expectedBytes = toBytes(**expected);
  ASSERT_FALSE(expectedBytes.empty());
  ASSERT_EQ(expectedBytes.back(), kCompactStop);
  expectedBytes.pop_back();
  expectedBytes.push_back(kCompactI32);
  expectedBytes.push_back(0x02);
  expectedBytes.push_back(0x10);
  expectedBytes.push_back(kCompactStop);
  EXPECT_EQ(toBytes(**actual), expectedBytes);
}

TEST_F(TranscoderTest, ScalarOverrideRejectsNonScalarField) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());

  auto transcoder = makeTranscoder(fuse(json, compact), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  std::vector<ScalarFieldOverride> overrides{
      {3, ScalarOverrideValue::fromInt64(1)}};

  auto jsonBody = wrapString(R"({"id":7,"name":"hi"})");
  auto actual = (*transcoder)->transcode(jsonBody, overrideRange(overrides));
  ASSERT_TRUE(actual.hasError());
  EXPECT_EQ(actual.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, ScalarOverrideRejectsOutOfRangeInteger) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());

  auto transcoder = makeTranscoder(fuse(json, compact), Engine::Interpreter);
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;

  std::vector<ScalarFieldOverride> overrides{
      {1,
       ScalarOverrideValue::fromInt64(
           static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1)}};

  auto jsonBody = wrapString(R"({"name":"hi","nums":[10,20,30]})");
  auto actual = (*transcoder)->transcode(jsonBody, overrideRange(overrides));
  ASSERT_TRUE(actual.hasError());
  EXPECT_EQ(actual.error().code, TranscodeErrc::Malformed);
}

TEST_F(TranscoderTest, JsonToJsonRejected) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());

  auto transcoder = makeTranscoder(fuse(json, json), Engine::Interpreter);
  ASSERT_TRUE(transcoder.hasError());
  EXPECT_NE(transcoder.error().message.find("JSON-to-JSON"), std::string::npos)
      << transcoder.error().message;
}

TEST_F(TranscoderTest, TaggedUnionRejectsNonJsonProtocols) {
  type_system::TypeSystemBuilder builder;
  builder.addType(
      "test.Choice",
      def::Union({
          def::Field(def::Identity(1, "id"), def::Optional, TypeIds::I32),
      }));
  auto ts = std::move(builder).build();
  const auto& node = ts->getUserDefinedTypeOrThrow("test.Choice").asUnion();

  auto compact = makeCodec(WireProtocol::ThriftCompact, node);
  std::get<StructOp>(compact.root).readTaggedUnion =
      TaggedUnion{.tag = "type", .content = {}};
  auto binary = makeCodec(WireProtocol::ThriftBinary, node);

  auto transcoder = makeTranscoder(fuse(compact, binary), Engine::Interpreter);
  ASSERT_TRUE(transcoder.hasError());
  EXPECT_NE(transcoder.error().message.find("JSON"), std::string::npos)
      << transcoder.error().message;
}

TEST_F(TranscoderTest, TaggedUnionRejectsMissingProtocolFraming) {
  type_system::TypeSystemBuilder builder;
  builder.addType(
      "test.Choice",
      def::Union({
          def::Field(def::Identity(1, "id"), def::Optional, TypeIds::I32),
      }));
  auto ts = std::move(builder).build();
  const auto& node = ts->getUserDefinedTypeOrThrow("test.Choice").asUnion();

  auto json = makeCodec(WireProtocol::Json, node);
  std::get<StructOp>(json.root).readTaggedUnion = TaggedUnion{
      .tag = "type",
      .content = "value",
  };
  auto compact = makeCodec(WireProtocol::ThriftCompact, node);
  auto plan = fuse(json, compact);
  std::get<StructOp>(plan.root).writeFieldProto = FieldProto::Unsupported;

  auto transcoder = makeTranscoder(std::move(plan), Engine::Interpreter);
  ASSERT_TRUE(transcoder.hasError());
  EXPECT_NE(
      transcoder.error().message.find("supported non-JSON"), std::string::npos)
      << transcoder.error().message;
}

TEST_F(TranscoderTest, InternallyTaggedUnionRequiresStructArms) {
  type_system::TypeSystemBuilder builder;
  builder.addType(
      "test.Choice",
      def::Union({
          def::Field(def::Identity(1, "id"), def::Optional, TypeIds::I32),
      }));
  auto ts = std::move(builder).build();
  const auto& node = ts->getUserDefinedTypeOrThrow("test.Choice").asUnion();

  auto json = makeCodec(WireProtocol::Json, node);
  auto& jsonRoot = std::get<StructOp>(json.root);
  jsonRoot.readTaggedUnion = TaggedUnion{.tag = "type", .content = {}};
  jsonRoot.writeTaggedUnion = TaggedUnion{.tag = "type", .content = {}};
  auto compact = makeCodec(WireProtocol::ThriftCompact, node);

  auto jsonInput = makeTranscoder(fuse(json, compact), Engine::Interpreter);
  ASSERT_TRUE(jsonInput.hasError());
  EXPECT_NE(jsonInput.error().message.find("struct arms"), std::string::npos)
      << jsonInput.error().message;

  auto jsonOutput = makeTranscoder(fuse(compact, json), Engine::Interpreter);
  ASSERT_TRUE(jsonOutput.hasError());
  EXPECT_NE(jsonOutput.error().message.find("struct arms"), std::string::npos)
      << jsonOutput.error().message;
}

TEST_F(TranscoderTest, ProtobufRequiresIncompleteProtocolOptIn) {
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());

  auto defaultTranscoder =
      makeTranscoder(fuse(protobuf, compact), Engine::Interpreter);
  ASSERT_TRUE(defaultTranscoder.hasError());
  EXPECT_NE(
      defaultTranscoder.error().message.find("Protobuf"), std::string::npos)
      << defaultTranscoder.error().message;

  auto transcoder = makeTranscoder(
      fuse(protobuf, compact),
      Engine::Interpreter,
      allowExperimentalProtocols());
  ASSERT_FALSE(transcoder.hasError()) << transcoder.error().message;
  EXPECT_EQ((*transcoder)->engine(), Engine::Interpreter);
}

TEST_F(TranscoderTest, JitEngineRejectedBeforeProtocolGate) {
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());
  auto json = makeCodec(WireProtocol::Json, sampleNode());

  auto defaultTranscoder = makeTranscoder(fuse(compact, json), Engine::Jit);
  ASSERT_TRUE(defaultTranscoder.hasError());
  EXPECT_EQ(
      defaultTranscoder.error().message.find("AllowExperimentalProtocols"),
      std::string::npos)
      << defaultTranscoder.error().message;
  EXPECT_NE(defaultTranscoder.error().message.find("JIT"), std::string::npos)
      << defaultTranscoder.error().message;

  auto transcoder = makeTranscoder(
      fuse(compact, json), Engine::Jit, allowExperimentalProtocols());
  ASSERT_TRUE(transcoder.hasError());
  EXPECT_NE(transcoder.error().message.find("JIT"), std::string::npos)
      << transcoder.error().message;
}

TEST_F(TranscoderTest, JsonProtobufRequiresIncompleteProtocolOptIn) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto protobuf = makeCodec(WireProtocol::ProtobufBinary, sampleNode());

  auto defaultTranscoder =
      makeTranscoder(fuse(json, protobuf), Engine::Interpreter);
  ASSERT_TRUE(defaultTranscoder.hasError());
  EXPECT_NE(
      defaultTranscoder.error().message.find("Protobuf"), std::string::npos)
      << defaultTranscoder.error().message;
}

TEST_F(TranscoderTest, MissingProtocolMetadataRejected) {
  auto json = makeCodec(WireProtocol::Json, sampleNode());
  auto compact = makeCodec(WireProtocol::ThriftCompact, sampleNode());

  auto fused = fuseStructOps(
      std::get<StructOp>(json.root), std::get<StructOp>(compact.root));
  ASSERT_FALSE(fused.hasError()) << fused.error().message;
  auto missingMetadata = makeTranscoder(
      TranscodePlan{"plan", std::move(*fused)}, Engine::Interpreter);
  ASSERT_TRUE(missingMetadata.hasError());
  EXPECT_NE(
      missingMetadata.error().message.find("protocol metadata"),
      std::string::npos)
      << missingMetadata.error().message;
}

using TranscoderResult =
    folly::Expected<std::unique_ptr<ITranscoder>, CompileError>;

void expectCompileError(
    const TranscoderResult& result, std::string_view expectedReason) {
  ASSERT_TRUE(result.hasError());
  EXPECT_NE(result.error().message.find(expectedReason), std::string::npos)
      << result.error().message;
}

struct ProtobufShapeTest : ::testing::Test {
  std::unique_ptr<type_system::TypeSystem> typeSystem;

  ProtobufShapeTest() {
    type_system::TypeSystemBuilder builder;
    builder.addType(
        "test.Inner",
        def::Struct({
            def::Field(def::Identity(1, "n"), def::AlwaysPresent, TypeIds::I64),
        }));
    builder.addType(
        "test.ScalarChoice",
        def::Union({
            def::Field(def::Identity(1, "id"), def::Optional, TypeIds::I32),
            def::Field(
                def::Identity(2, "name"), def::Optional, TypeIds::String),
        }));
    builder.addType(
        "test.Supported",
        def::Struct({
            def::Field(
                def::Identity(1, "id"), def::AlwaysPresent, TypeIds::I32),
            def::Field(
                def::Identity(2, "name"), def::Optional, TypeIds::String),
            def::Field(
                def::Identity(3, "inner"),
                def::AlwaysPresent,
                TypeIds::uri("test.Inner")),
            def::Field(
                def::Identity(4, "choice"),
                def::AlwaysPresent,
                TypeIds::uri("test.ScalarChoice")),
        }));
    addSingleFieldStruct(
        builder,
        "test.WithMap",
        def::Field(
            def::Identity(1, "scores"),
            def::AlwaysPresent,
            TypeIds::map(TypeIds::String, TypeIds::I32)));
    addSingleFieldStruct(
        builder,
        "test.WithStrings",
        def::Field(
            def::Identity(1, "tags"),
            def::AlwaysPresent,
            TypeIds::list(TypeIds::String)));
    addSingleFieldStruct(
        builder,
        "test.WithNumbers",
        def::Field(
            def::Identity(1, "nums"),
            def::AlwaysPresent,
            TypeIds::list(TypeIds::I32)));
    addSingleFieldStruct(
        builder,
        "test.WithNestedList",
        def::Field(
            def::Identity(1, "rows"),
            def::AlwaysPresent,
            TypeIds::list(TypeIds::list(TypeIds::I32))));
    addSingleFieldStruct(
        builder,
        "test.WithListValues",
        def::Field(
            def::Identity(1, "groups"),
            def::AlwaysPresent,
            TypeIds::map(TypeIds::String, TypeIds::list(TypeIds::I32))));
    addSingleFieldStruct(
        builder,
        "test.WithFloatKeys",
        def::Field(
            def::Identity(1, "weights"),
            def::AlwaysPresent,
            TypeIds::map(TypeIds::Float, TypeIds::I32)));
    builder.addType(
        "test.ListChoice",
        def::Union({
            def::Field(
                def::Identity(1, "nums"),
                def::Optional,
                TypeIds::list(TypeIds::I32)),
        }));
    addSingleFieldStruct(
        builder,
        "test.WithListChoice",
        def::Field(
            def::Identity(1, "choice"),
            def::AlwaysPresent,
            TypeIds::uri("test.ListChoice")));
    addSingleFieldStruct(
        builder,
        "test.WithOptionalList",
        def::Field(
            def::Identity(1, "nums"),
            def::Optional,
            TypeIds::list(TypeIds::I32)));
    addSingleFieldStruct(
        builder,
        "test.WithZeroId",
        def::Field(
            def::Identity(0, "success"), def::AlwaysPresent, TypeIds::I32));
    addSingleFieldStruct(
        builder,
        "test.WithNegativeId",
        def::Field(
            def::Identity(-1, "legacy"), def::AlwaysPresent, TypeIds::I32));
    addSingleFieldStruct(
        builder,
        "test.WithReservedId",
        def::Field(
            def::Identity(19000, "reserved"),
            def::AlwaysPresent,
            TypeIds::I32));
    typeSystem = std::move(builder).build();
  }

  static void addSingleFieldStruct(
      type_system::TypeSystemBuilder& builder,
      std::string uri,
      type_system::SerializableFieldDefinition field) {
    builder.addType(std::move(uri), def::Struct({std::move(field)}));
  }

  TranscodePlan fusePlan(
      WireProtocol source, WireProtocol target, const std::string& uri) {
    const auto& node = typeSystem->getUserDefinedTypeOrThrow(uri).asStruct();
    auto plan = fuseCodecs(makeCodec(source, node), makeCodec(target, node));
    EXPECT_FALSE(plan.hasError()) << plan.error().message;
    return std::move(*plan);
  }

  TranscoderResult compile(
      WireProtocol source, WireProtocol target, const std::string& uri) {
    return compile(fusePlan(source, target, uri));
  }

  static TranscoderResult compile(TranscodePlan plan) {
    return makeTranscoder(
        std::move(plan), Engine::Interpreter, allowExperimentalProtocols());
  }
};

TEST_F(ProtobufShapeTest, ScalarsStructsAndUnionsCompileInBothDirections) {
  auto fromProtobuf = compile(
      WireProtocol::ProtobufBinary,
      WireProtocol::ThriftCompact,
      "test.Supported");
  EXPECT_FALSE(fromProtobuf.hasError()) << fromProtobuf.error().message;

  auto toProtobuf = compile(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      "test.Supported");
  EXPECT_FALSE(toProtobuf.hasError()) << toProtobuf.error().message;
}

TEST_F(ProtobufShapeTest, PackedFieldReadFromProtobufCompiles) {
  auto transcoder = compile(
      WireProtocol::ProtobufBinary,
      WireProtocol::ThriftCompact,
      "test.WithNumbers");
  EXPECT_FALSE(transcoder.hasError()) << transcoder.error().message;
}

TEST_F(ProtobufShapeTest, ContainersCompileToAndFromThrift) {
  for (const auto* uri :
       {"test.WithMap", "test.WithStrings", "test.WithNumbers"}) {
    for (auto thrift :
         {WireProtocol::ThriftCompact, WireProtocol::ThriftBinary}) {
      auto fromProtobuf = compile(WireProtocol::ProtobufBinary, thrift, uri);
      EXPECT_FALSE(fromProtobuf.hasError())
          << uri << ": " << fromProtobuf.error().message;
      auto toProtobuf = compile(thrift, WireProtocol::ProtobufBinary, uri);
      EXPECT_FALSE(toProtobuf.hasError())
          << uri << ": " << toProtobuf.error().message;
    }
  }
}

TEST_F(ProtobufShapeTest, ContainersBetweenJsonAndProtobufAreRejected) {
  expectCompileError(
      compile(WireProtocol::ProtobufBinary, WireProtocol::Json, "test.WithMap"),
      "protobuf maps are only read into Thrift Compact or Binary");
  expectCompileError(
      compile(WireProtocol::Json, WireProtocol::ProtobufBinary, "test.WithMap"),
      "protobuf maps are only written from Thrift Compact or Binary");
  expectCompileError(
      compile(
          WireProtocol::ProtobufBinary, WireProtocol::Json, "test.WithStrings"),
      "unpacked protobuf repeated fields are only read into Thrift Compact or "
      "Binary");
  expectCompileError(
      compile(
          WireProtocol::Json, WireProtocol::ProtobufBinary, "test.WithNumbers"),
      "protobuf repeated fields are only written from Thrift Compact or "
      "Binary");
}

TEST_F(ProtobufShapeTest, NestedContainersCompileThroughWrapperMessages) {
  for (const auto* uri : {"test.WithNestedList", "test.WithListValues"}) {
    auto fromProtobuf =
        compile(WireProtocol::ProtobufBinary, WireProtocol::ThriftCompact, uri);
    EXPECT_FALSE(fromProtobuf.hasError())
        << uri << ": " << fromProtobuf.error().message;
    auto toProtobuf =
        compile(WireProtocol::ThriftCompact, WireProtocol::ProtobufBinary, uri);
    EXPECT_FALSE(toProtobuf.hasError())
        << uri << ": " << toProtobuf.error().message;
  }
}

TEST_F(ProtobufShapeTest, MapKeysProtobufCannotCarryAreRejected) {
  const auto& node =
      typeSystem->getUserDefinedTypeOrThrow("test.WithFloatKeys").asStruct();
  EXPECT_THROW(
      makeCodec(WireProtocol::ProtobufBinary, node), std::invalid_argument);
}

TEST_F(ProtobufShapeTest, ContainerUnionMembersCompileThroughWrapperMessages) {
  auto fromProtobuf = compile(
      WireProtocol::ProtobufBinary,
      WireProtocol::ThriftCompact,
      "test.WithListChoice");
  EXPECT_FALSE(fromProtobuf.hasError()) << fromProtobuf.error().message;
  auto toProtobuf = compile(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      "test.WithListChoice");
  EXPECT_FALSE(toProtobuf.hasError()) << toProtobuf.error().message;
}

TEST_F(ProtobufShapeTest, OptionalContainersAreRejected) {
  expectCompileError(
      compile(
          WireProtocol::ProtobufBinary,
          WireProtocol::ThriftCompact,
          "test.WithOptionalList"),
      "@proto.OptionalContainer");
  expectCompileError(
      compile(
          WireProtocol::ThriftCompact,
          WireProtocol::ProtobufBinary,
          "test.WithOptionalList"),
      "@proto.OptionalContainer");
}

TEST_F(ProtobufShapeTest, WrapperMessagesBetweenJsonAndProtobufAreRejected) {
  expectCompileError(
      compile(
          WireProtocol::ProtobufBinary,
          WireProtocol::Json,
          "test.WithListChoice"),
      "protobuf wrapper messages only pair with Thrift Compact or Binary");
  expectCompileError(
      compile(
          WireProtocol::Json,
          WireProtocol::ProtobufBinary,
          "test.WithListChoice"),
      "protobuf wrapper messages only pair with Thrift Compact or Binary");
}

TEST_F(ProtobufShapeTest, OptionalContainersCompileWhenPresenceIsDropped) {
  const auto& node =
      typeSystem->getUserDefinedTypeOrThrow("test.WithOptionalList").asStruct();
  const CodecOptions options{.dropOptionalContainerPresence = true};
  for (bool fromProtobuf : {true, false}) {
    auto protobuf = makeCodec(WireProtocol::ProtobufBinary, node, options);
    auto compact = makeCodec(WireProtocol::ThriftCompact, node);
    auto plan = fromProtobuf ? fuseCodecs(protobuf, compact)
                             : fuseCodecs(compact, protobuf);
    ASSERT_FALSE(plan.hasError()) << plan.error().message;
    auto transcoder = compile(std::move(*plan));
    EXPECT_FALSE(transcoder.hasError()) << transcoder.error().message;
  }
}

TEST_F(ProtobufShapeTest, BothProtobufSidesMustDropOptionalContainerPresence) {
  const auto& node =
      typeSystem->getUserDefinedTypeOrThrow("test.WithOptionalList").asStruct();
  const CodecOptions dropped{.dropOptionalContainerPresence = true};
  auto droppedCodec = makeCodec(WireProtocol::ProtobufBinary, node, dropped);
  auto keptCodec = makeCodec(WireProtocol::ProtobufBinary, node);
  auto plan = fuseCodecs(droppedCodec, keptCodec);
  ASSERT_FALSE(plan.hasError()) << plan.error().message;
  expectCompileError(compile(std::move(*plan)), "@proto.OptionalContainer");

  auto agreed = fuseCodecs(
      makeCodec(WireProtocol::ProtobufBinary, node, dropped),
      makeCodec(WireProtocol::ProtobufBinary, node, dropped));
  ASSERT_FALSE(agreed.hasError()) << agreed.error().message;
  auto transcoder = compile(std::move(*agreed));
  EXPECT_FALSE(transcoder.hasError()) << transcoder.error().message;
}

TEST_F(ProtobufShapeTest, FieldIdsOutsideProtobufNumberRangeAreRejected) {
  expectCompileError(
      compile(
          WireProtocol::ProtobufBinary,
          WireProtocol::ThriftCompact,
          "test.WithZeroId"),
      "field ID 0 cannot be a protobuf field number");
}

// Protobuf only forbids 19000-19999 in schemas; the wire format carries them.
TEST_F(ProtobufShapeTest, SchemaReservedFieldNumbersAreAccepted) {
  auto transcoder = compile(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      "test.WithReservedId");

  EXPECT_TRUE(transcoder.hasValue()) << transcoder.error().message;
}

TEST_F(ProtobufShapeTest, NegativeFieldIdsCompileInBothDirections) {
  auto toProtobuf = compile(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      "test.WithNegativeId");
  EXPECT_FALSE(toProtobuf.hasError()) << toProtobuf.error().message;

  auto fromProtobuf = compile(
      WireProtocol::ProtobufBinary,
      WireProtocol::ThriftCompact,
      "test.WithNegativeId");
  EXPECT_FALSE(fromProtobuf.hasError()) << fromProtobuf.error().message;
}

TEST_F(ProtobufShapeTest, WriteFieldIdIsTheProtobufFieldNumber) {
  const auto& node =
      typeSystem->getUserDefinedTypeOrThrow("test.WithZeroId").asStruct();
  auto compact = makeCodec(WireProtocol::ThriftCompact, node);

  auto renumbered = makeCodec(WireProtocol::ProtobufBinary, node);
  std::get<StructOp>(renumbered.root).fields.front().writeFieldId = 1;
  auto plan = fuseCodecs(compact, renumbered);
  ASSERT_FALSE(plan.hasError()) << plan.error().message;
  auto transcoder = compile(std::move(*plan));
  EXPECT_FALSE(transcoder.hasError()) << transcoder.error().message;

  const auto& numbered =
      typeSystem->getUserDefinedTypeOrThrow("test.WithReservedId").asStruct();
  auto zeroed = makeCodec(WireProtocol::ProtobufBinary, numbered);
  std::get<StructOp>(zeroed.root).fields.front().writeFieldId = 0;
  auto zeroedPlan =
      fuseCodecs(makeCodec(WireProtocol::ThriftCompact, numbered), zeroed);
  ASSERT_FALSE(zeroedPlan.hasError()) << zeroedPlan.error().message;
  expectCompileError(
      compile(std::move(*zeroedPlan)),
      "field ID 0 cannot be a protobuf field number");
}

TEST_F(ProtobufShapeTest, FlattenedProtobufTargetDoesNotWriteFieldIds) {
  auto plan = fusePlan(
      WireProtocol::ThriftCompact,
      WireProtocol::ProtobufBinary,
      "test.WithZeroId");
  std::get<StructOp>(plan.root).outputMode = StructOutputMode::Flattened;

  auto transcoder = compile(std::move(plan));
  EXPECT_FALSE(transcoder.hasError()) << transcoder.error().message;
}

} // namespace
} // namespace apache::thrift::transcode

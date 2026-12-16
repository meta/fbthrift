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

#include <thrift/lib/cpp2/transcode/TranscodePlan.h>

#include <fmt/format.h>
#include <folly/container/F14Map.h>

#include <fmt/core.h>

#include <stdint.h>
#include <algorithm>
#include <memory>
#include <optional>
#include <utility>
#include <variant>

namespace apache::thrift::transcode {

namespace {

int signedIntegerRank(ValueKind kind) {
  switch (kind) {
    case ValueKind::I8:
      return 1;
    case ValueKind::I16:
      return 2;
    case ValueKind::I32:
      return 3;
    case ValueKind::I64:
      return 4;
    case ValueKind::Bool:
    case ValueKind::Enum:
    case ValueKind::F32:
    case ValueKind::F64:
    case ValueKind::Bytes:
      return 0;
  }
}

folly::Expected<CoerceOp, CompileError> inferCoercion(
    ValueKind srcKind, ValueKind tgtKind) {
  if (srcKind == tgtKind) {
    return CoerceOp::None;
  }
  if (srcKind == ValueKind::Enum || tgtKind == ValueKind::Enum) {
    return folly::makeUnexpected(
        CompileError{fmt::format(
            "incompatible value kinds: {} → {}",
            static_cast<int>(srcKind),
            static_cast<int>(tgtKind))});
  }
  if (srcKind == ValueKind::F32 && tgtKind == ValueKind::F64) {
    return CoerceOp::WidenF32ToF64;
  }
  const int srcIntRank = signedIntegerRank(srcKind);
  const int tgtIntRank = signedIntegerRank(tgtKind);
  if (srcIntRank != 0 && srcIntRank < tgtIntRank) {
    return CoerceOp::WidenSignedInt;
  }
  return folly::makeUnexpected(
      CompileError{fmt::format(
          "incompatible value kinds: {} → {}",
          static_cast<int>(srcKind),
          static_cast<int>(tgtKind))});
}

// Recursively fuse two Commands
folly::Expected<Command, CompileError> fuseCommands(
    const Command& source, const Command& target);

FieldEntry fusedField(
    const StructOp& source,
    const FieldEntry& srcField,
    const FieldEntry& tgtField,
    bool isRepeated,
    Command command,
    bool bothProtobuf) {
  FieldEntry entry;
  entry.fieldId = srcField.fieldId;
  entry.writeFieldId = tgtField.writeFieldId;
  entry.fieldName = source.fieldIdent == FieldIdent::ByName
      ? srcField.fieldName
      : tgtField.fieldName;
  entry.readTypeInfo = srcField.readTypeInfo;
  entry.writeTypeInfo = tgtField.writeTypeInfo;
  entry.isRepeated = isRepeated;
  entry.optional = tgtField.optional;
  // Between two protobuf codecs, each side must have agreed to drop presence.
  entry.presenceDropped = bothProtobuf
      ? srcField.presenceDropped && tgtField.presenceDropped
      : srcField.presenceDropped || tgtField.presenceDropped;
  entry.required = tgtField.required;
  entry.command = std::make_unique<Command>(std::move(command));
  return entry;
}

// Fuses a source field with the target field of the same ID. The commands are
// passed apart from the entries so a value wrapper can pair one side's field
// with the other side's bare value.
folly::Expected<FieldEntry, CompileError> fuseField(
    const StructOp& source,
    const FieldEntry& srcField,
    const Command& srcCommand,
    const FieldEntry& tgtField,
    const Command& tgtCommand,
    bool bothProtobuf = false) {
  // Handle protobuf unpacked repeated: source has element command,
  // target has SeqOp. Fuse the element commands directly.
  if (srcField.isRepeated && !tgtField.isRepeated &&
      std::holds_alternative<SeqOp>(tgtCommand)) {
    const auto& tgtSeq = std::get<SeqOp>(tgtCommand);
    if (tgtSeq.element == nullptr) {
      return folly::makeUnexpected(
          CompileError{fmt::format(
              "repeated field {} (id={}) has no target element command",
              srcField.fieldName,
              srcField.fieldId)});
    }
    auto fusedElem = fuseCommands(srcCommand, *tgtSeq.element);
    if (fusedElem.hasError()) {
      return folly::makeUnexpected(
          CompileError{fmt::format(
              "repeated field {} (id={}): {}",
              srcField.fieldName,
              srcField.fieldId,
              fusedElem.error().message)});
    }

    // Store fused element command + target SeqOp's write framing info
    // The codegen will use the write framing to produce the container header.
    SeqOp fusedSeq;
    fusedSeq.readFraming = ContainerFraming::None; // protobuf: no read framing
    fusedSeq.writeFraming = tgtSeq.writeFraming;
    fusedSeq.readLoopKind = LoopKind::ByCount; // unused for repeated
    fusedSeq.writeLoopKind = tgtSeq.writeLoopKind;
    fusedSeq.readElemType = 0;
    fusedSeq.writeElemType = tgtSeq.writeElemType;
    fusedSeq.element = std::make_unique<Command>(std::move(*fusedElem));
    return fusedField(
        source,
        srcField,
        tgtField,
        true,
        Command{std::move(fusedSeq)},
        bothProtobuf);
  }

  // Protobuf repeated target: the source's SeqOp supplies the container,
  // and each element becomes its own occurrence of the target field.
  if (!srcField.isRepeated && tgtField.isRepeated &&
      std::holds_alternative<SeqOp>(srcCommand) &&
      !std::holds_alternative<MapOp>(tgtCommand)) {
    const auto& srcSeq = std::get<SeqOp>(srcCommand);
    if (srcSeq.element == nullptr) {
      return folly::makeUnexpected(
          CompileError{fmt::format(
              "field {} (id={}) has no source element command",
              srcField.fieldName,
              srcField.fieldId)});
    }
    auto fusedElem = fuseCommands(*srcSeq.element, tgtCommand);
    if (fusedElem.hasError()) {
      return folly::makeUnexpected(
          CompileError{fmt::format(
              "repeated field {} (id={}): {}",
              srcField.fieldName,
              srcField.fieldId,
              fusedElem.error().message)});
    }
    SeqOp fusedSeq;
    fusedSeq.readFraming = srcSeq.readFraming;
    fusedSeq.writeFraming = ContainerFraming::None;
    fusedSeq.readLoopKind = srcSeq.readLoopKind;
    fusedSeq.writeLoopKind = LoopKind::ByCount;
    fusedSeq.readElemType = srcSeq.readElemType;
    fusedSeq.element = std::make_unique<Command>(std::move(*fusedElem));
    return fusedField(
        source,
        srcField,
        tgtField,
        false,
        Command{std::move(fusedSeq)},
        bothProtobuf);
  }

  auto fusedCmd = fuseCommands(srcCommand, tgtCommand);
  if (fusedCmd.hasError()) {
    return folly::makeUnexpected(
        CompileError{fmt::format(
            "field {} (id={}): {}",
            srcField.fieldName,
            srcField.fieldId,
            fusedCmd.error().message)});
  }

  return fusedField(
      source,
      srcField,
      tgtField,
      srcField.isRepeated,
      std::move(*fusedCmd),
      bothProtobuf);
}

// A container value, read bare, to the protobuf message that wraps it.
folly::Expected<Command, CompileError> fuseIntoWrapper(
    const Command& source, const StructOp& wrapper) {
  const auto* value = wrappedField(wrapper);
  if (value == nullptr) {
    return folly::makeUnexpected(CompileError{"malformed value wrapper"});
  }
  FieldEntry srcField;
  srcField.fieldId = value->fieldId;
  srcField.fieldName = value->fieldName;
  auto field = fuseField(StructOp{}, srcField, source, *value, *value->command);
  if (field.hasError()) {
    return folly::makeUnexpected(std::move(field).error());
  }
  StructOp fused;
  fused.inputMode = StructInputMode::Bare;
  fused.writeFieldIdent = wrapper.writeFieldIdent;
  fused.writeFieldProto = wrapper.writeFieldProto;
  fused.writeFieldHeader = wrapper.writeFieldHeader;
  fused.writeEnd = wrapper.writeEnd;
  fused.writeLengthDelimited = wrapper.writeLengthDelimited;
  fused.fields.push_back(std::move(*field));
  return Command{std::move(fused)};
}

// A protobuf message that wraps a container value to the value alone.
folly::Expected<Command, CompileError> fuseFromWrapper(
    const StructOp& wrapper, const Command& target) {
  const auto* value = wrappedField(wrapper);
  if (value == nullptr) {
    return folly::makeUnexpected(CompileError{"malformed value wrapper"});
  }
  FieldEntry tgtField;
  tgtField.fieldId = value->fieldId;
  tgtField.fieldName = value->fieldName;
  auto field = fuseField(wrapper, *value, *value->command, tgtField, target);
  if (field.hasError()) {
    return folly::makeUnexpected(std::move(field).error());
  }
  StructOp fused;
  fused.outputMode = StructOutputMode::Flattened;
  fused.fieldIdent = wrapper.fieldIdent;
  fused.readFieldProto = wrapper.readFieldProto;
  fused.readFieldHeader = wrapper.readFieldHeader;
  fused.readEnd = wrapper.readEnd;
  fused.skipField = wrapper.skipField;
  fused.unknownFieldMode = wrapper.unknownFieldMode;
  fused.readLengthDelimited = wrapper.readLengthDelimited;
  fused.valueWrapper = true;
  fused.fields.push_back(std::move(*field));
  return Command{std::move(fused)};
}

} // namespace

folly::Expected<ScalarOp, CompileError> fuseScalarOps(
    const ScalarOp& source, const ScalarOp& target) {
  auto coercion = inferCoercion(source.valueKind, target.valueKind);
  if (coercion.hasError()) {
    return folly::makeUnexpected(coercion.error());
  }

  ScalarOp fused;
  fused.valueKind = target.valueKind;
  fused.readFn = source.readFn;
  fused.writeFn = target.writeFn;
  fused.coerce = *coercion;
  fused.sourceValueKind = source.valueKind;
  fused.customReadFn = source.customReadFn;
  fused.customWriteFn = target.customWriteFn;
  fused.memberOffset = target.memberOffset;
  fused.issetOffset = target.issetOffset;
  fused.typeInfoSetFn = target.typeInfoSetFn;
  fused.enumNames =
      target.enumNames != nullptr ? target.enumNames : source.enumNames;
  return fused;
}

folly::Expected<Command, CompileError> fuseStructOps(
    const StructOp& source, const StructOp& target) {
  // Index target fields by ID
  folly::F14FastMap<int16_t, const FieldEntry*> targetById;
  for (const auto& field : target.fields) {
    targetById[field.fieldId] = &field;
  }

  StructOp fused;
  fused.fieldIdent = source.fieldIdent;
  fused.writeFieldIdent = target.writeFieldIdent;
  fused.readFieldProto = source.readFieldProto;
  fused.writeFieldProto = target.writeFieldProto;
  fused.readFieldHeader = source.readFieldHeader;
  fused.writeFieldHeader = target.writeFieldHeader;
  fused.readEnd = source.readEnd;
  fused.writeEnd = target.writeEnd;
  fused.skipField = source.skipField;
  fused.unknownFieldMode = source.unknownFieldMode;
  fused.readLengthDelimited = source.readLengthDelimited;
  fused.writeLengthDelimited = target.writeLengthDelimited;
  fused.schemaType =
      source.schemaType.has_value() ? source.schemaType : target.schemaType;
  fused.readTaggedUnion = source.readTaggedUnion;
  fused.writeTaggedUnion = target.writeTaggedUnion;
  fused.setIssetFn = target.setIssetFn;
  fused.getBasePtrFn = target.getBasePtrFn;

  for (const auto& srcField : source.fields) {
    auto it = targetById.find(srcField.fieldId);
    if (it == targetById.end()) {
      continue; // source field not in target — rejected at runtime
    }
    const auto& tgtField = *it->second;

    if (srcField.command == nullptr) {
      return folly::makeUnexpected(
          CompileError{fmt::format(
              "field {} (id={}) has no source command",
              srcField.fieldName,
              srcField.fieldId)});
    }
    if (tgtField.command == nullptr) {
      return folly::makeUnexpected(
          CompileError{fmt::format(
              "field {} (id={}) has no target command",
              srcField.fieldName,
              srcField.fieldId)});
    }

    auto entry = fuseField(
        source,
        srcField,
        *srcField.command,
        tgtField,
        *tgtField.command,
        source.readFieldProto == FieldProto::Protobuf &&
            target.writeFieldProto == FieldProto::Protobuf);
    if (entry.hasError()) {
      return folly::makeUnexpected(std::move(entry).error());
    }
    fused.fields.push_back(std::move(*entry));
  }

  // Sort by field ID for jump table generation
  std::sort(
      fused.fields.begin(),
      fused.fields.end(),
      [](const auto& a, const auto& b) { return a.fieldId < b.fieldId; });

  return Command{std::move(fused)};
}

folly::Expected<TranscodePlan, CompileError> fuseCodecs(
    const Codec& source, const Codec& target) {
  auto fused = fuseCommands(source.root, target.root);
  if (fused.hasError()) {
    return folly::makeUnexpected(fused.error());
  }

  TranscodePlan plan{
      source.name + "_to_" + target.name,
      std::move(*fused),
  };
  plan.sourceProtocol = source.protocol;
  plan.targetProtocol = target.protocol;
  return plan;
}

namespace {

void setUnknownFieldMode(Command& cmd, UnknownFieldMode mode) {
  if (auto* st = std::get_if<StructOp>(&cmd)) {
    st->unknownFieldMode = mode;
    for (auto& field : st->fields) {
      if (field.command != nullptr) {
        setUnknownFieldMode(*field.command, mode);
      }
    }
  } else if (auto* seq = std::get_if<SeqOp>(&cmd)) {
    if (seq->element != nullptr) {
      setUnknownFieldMode(*seq->element, mode);
    }
  } else if (auto* map = std::get_if<MapOp>(&cmd)) {
    if (map->key != nullptr) {
      setUnknownFieldMode(*map->key, mode);
    }
    if (map->value != nullptr) {
      setUnknownFieldMode(*map->value, mode);
    }
  }
}

} // namespace

void setUnknownFieldMode(TranscodePlan& plan, UnknownFieldMode mode) {
  setUnknownFieldMode(plan.root, mode);
}

namespace {

folly::Expected<Command, CompileError> fuseCommands(
    const Command& source, const Command& target) {
  const auto* sourceStruct = std::get_if<StructOp>(&source);
  const auto* targetStruct = std::get_if<StructOp>(&target);
  if (sourceStruct == nullptr && targetStruct != nullptr &&
      targetStruct->valueWrapper) {
    return fuseIntoWrapper(source, *targetStruct);
  }
  if (targetStruct == nullptr && sourceStruct != nullptr &&
      sourceStruct->valueWrapper) {
    return fuseFromWrapper(*sourceStruct, target);
  }

  // Both scalars → fuse scalar ops
  if (std::holds_alternative<ScalarOp>(source) &&
      std::holds_alternative<ScalarOp>(target)) {
    auto result =
        fuseScalarOps(std::get<ScalarOp>(source), std::get<ScalarOp>(target));
    if (result.hasError()) {
      return folly::makeUnexpected(result.error());
    }
    return Command{std::move(*result)};
  }

  // Both structs → fuse struct ops
  if (sourceStruct != nullptr && targetStruct != nullptr) {
    if (sourceStruct->valueWrapper != targetStruct->valueWrapper) {
      return folly::makeUnexpected(
          CompileError{"a wrapper message cannot pair with a struct"});
    }
    return fuseStructOps(
        std::get<StructOp>(source), std::get<StructOp>(target));
  }

  // Both sequences → fuse element commands
  if (std::holds_alternative<SeqOp>(source) &&
      std::holds_alternative<SeqOp>(target)) {
    const auto& srcSeq = std::get<SeqOp>(source);
    const auto& tgtSeq = std::get<SeqOp>(target);
    if (srcSeq.element == nullptr) {
      return folly::makeUnexpected(
          CompileError{"source sequence has no element command"});
    }
    if (tgtSeq.element == nullptr) {
      return folly::makeUnexpected(
          CompileError{"target sequence has no element command"});
    }
    auto fusedElem = fuseCommands(*srcSeq.element, *tgtSeq.element);
    if (fusedElem.hasError()) {
      return folly::makeUnexpected(
          CompileError{
              fmt::format("seq element: {}", fusedElem.error().message)});
    }
    SeqOp fused;
    fused.readFraming = srcSeq.readFraming;
    fused.writeFraming = tgtSeq.writeFraming;
    fused.readLoopKind = srcSeq.readLoopKind;
    fused.writeLoopKind = tgtSeq.writeLoopKind;
    fused.readElemType = srcSeq.readElemType;
    fused.writeElemType = tgtSeq.writeElemType;
    fused.element = std::make_unique<Command>(std::move(*fusedElem));
    return Command{std::move(fused)};
  }

  // Both maps → fuse key and value commands
  if (std::holds_alternative<MapOp>(source) &&
      std::holds_alternative<MapOp>(target)) {
    const auto& srcMap = std::get<MapOp>(source);
    const auto& tgtMap = std::get<MapOp>(target);
    if (srcMap.key == nullptr) {
      return folly::makeUnexpected(
          CompileError{"source map has no key command"});
    }
    if (tgtMap.key == nullptr) {
      return folly::makeUnexpected(
          CompileError{"target map has no key command"});
    }
    if (srcMap.value == nullptr) {
      return folly::makeUnexpected(
          CompileError{"source map has no value command"});
    }
    if (tgtMap.value == nullptr) {
      return folly::makeUnexpected(
          CompileError{"target map has no value command"});
    }
    auto fusedKey = fuseCommands(*srcMap.key, *tgtMap.key);
    if (fusedKey.hasError()) {
      return folly::makeUnexpected(
          CompileError{fmt::format("map key: {}", fusedKey.error().message)});
    }
    auto fusedVal = fuseCommands(*srcMap.value, *tgtMap.value);
    if (fusedVal.hasError()) {
      return folly::makeUnexpected(
          CompileError{fmt::format("map value: {}", fusedVal.error().message)});
    }
    MapOp fused;
    fused.readFraming = srcMap.readFraming;
    fused.writeFraming = tgtMap.writeFraming;
    fused.readKeyType = srcMap.readKeyType;
    fused.readValueType = srcMap.readValueType;
    fused.writeKeyType = tgtMap.writeKeyType;
    fused.writeValueType = tgtMap.writeValueType;
    fused.readEntryIsSubmessage = srcMap.readEntryIsSubmessage;
    fused.writeEntryIsSubmessage = tgtMap.writeEntryIsSubmessage;
    fused.readKeyWireType = srcMap.readKeyWireType;
    fused.readValueWireType = srcMap.readValueWireType;
    fused.writeKeyWireType = tgtMap.writeKeyWireType;
    fused.writeValueWireType = tgtMap.writeValueWireType;
    fused.key = std::make_unique<Command>(std::move(*fusedKey));
    fused.value = std::make_unique<Command>(std::move(*fusedVal));
    return Command{std::move(fused)};
  }

  return folly::makeUnexpected(
      CompileError{"cannot fuse commands of different structural kinds"});
}

} // namespace

} // namespace apache::thrift::transcode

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

#include <thrift/conformance/cpp2/PathRunner.h>

#include <functional>
#include <stdexcept>
#include <utility>

#include <thrift/lib/cpp2/dynamic/AnnotationValue.h>
#include <thrift/lib/cpp2/dynamic/Any.h>
#include <thrift/lib/cpp2/dynamic/Path.h>
#include <thrift/lib/cpp2/dynamic/TypeSystemBuilder.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

namespace apache::thrift::conformance {
namespace {

using dynamic::InvalidPathAccessError;
using dynamic::PathBuilder;
using type_system::TypeRef;

template <typename T>
T decode(const std::string& bytes) {
  return CompactSerializer::deserialize<T>(bytes);
}

template <typename T>
std::string encode(const T& value) {
  return CompactSerializer::serialize<std::string>(value);
}

TypeRef decodeType(
    const type_system::TypeSystem& typeSystem, const std::string& bytes) {
  return typeSystem.resolveTypeId(
      type_system::TypeId(decode<type_system::TypeIdUnion>(bytes)));
}

// A record no Thrift value can hold (empty, NaN, a repeated set element or map
// key), or a value record that doesn't fit the root type, told apart from the
// runner's other `std::invalid_argument`s.
struct InvalidRecordError : std::invalid_argument {
  using std::invalid_argument::invalid_argument;
};

type_system::SerializableRecord decodeRecord(const std::string& bytes) {
  auto record = decode<type_system::SerializableRecordUnion>(bytes);
  try {
    return type_system::SerializableRecord::fromThrift(std::move(record));
  } catch (const std::invalid_argument& e) {
    throw InvalidRecordError(e.what());
  }
}

dynamic::DynamicValue decodeValue(const std::string& bytes, TypeRef type) {
  auto record = decodeRecord(bytes);
  try {
    return dynamic::fromSerializableRecord(record, type);
  } catch (const std::exception& e) {
    throw InvalidRecordError(e.what());
  }
}

// A step's key: a record that doesn't fit the container's key or element type
// is a selector of the wrong type, which `PathBuilder` rejects with
// `InvalidPathAccessError` when given as a `DynamicValue`.
dynamic::DynamicValue decodeKey(const std::string& bytes, TypeRef type) {
  auto record = decodeRecord(bytes);
  try {
    return dynamic::fromSerializableRecord(record, type);
  } catch (const std::exception& e) {
    throw InvalidPathAccessError(e.what());
  }
}

std::string encodeValue(dynamic::DynamicConstRef value) {
  return encode(
      type_system::SerializableRecord::toThrift(
          dynamic::toSerializableRecord(value)));
}

// `traverse` rejects an `any` step with a plain `std::runtime_error`; it is
// reported like any other step that doesn't fit the value.
std::optional<dynamic::DynamicConstRef> traverse(
    const dynamic::DynamicValue& root, const dynamic::Path& path) {
  try {
    return root.traverse(path);
  } catch (const InvalidPathAccessError&) {
    throw;
  } catch (const std::runtime_error& e) {
    throw InvalidPathAccessError(e.what());
  }
}

TypeRef expectSet(const PathBuilder& builder) {
  auto current = builder.currentType();
  if (!current.isSet()) {
    throw InvalidPathAccessError("cannot access set element on non-set type");
  }
  return current.asSet().elementType();
}

TypeRef expectMapKey(const PathBuilder& builder) {
  auto current = builder.currentType();
  if (!current.isMap()) {
    throw InvalidPathAccessError("cannot access map on non-map type");
  }
  return current.asMap().keyType();
}

PathBuilder::ScopeGuard enterStep(
    const type_system::TypeSystem& typeSystem,
    PathBuilder& builder,
    const PathStep& step) {
  switch (step.getType()) {
    case PathStep::Type::fieldName:
      return builder.enterField(*step.fieldName_ref());
    case PathStep::Type::fieldId:
      return builder.enterField(type::FieldId{*step.fieldId_ref()});
    case PathStep::Type::listIndex:
      if (*step.listIndex_ref() < 0) {
        throw InvalidPathAccessError("list index is negative");
      }
      return builder.enterListElement(
          static_cast<std::size_t>(*step.listIndex_ref()));
    case PathStep::Type::setElement:
      return builder.enterSetElement(
          decodeKey(*step.setElement_ref(), expectSet(builder)));
    case PathStep::Type::mapKey:
      return builder.enterMapKey(
          decodeKey(*step.mapKey_ref(), expectMapKey(builder)));
    case PathStep::Type::mapValue:
      return builder.enterMapValue(
          decodeKey(*step.mapValue_ref(), expectMapKey(builder)));
    case PathStep::Type::anyType:
      return builder.enterAnyType(decodeType(typeSystem, *step.anyType_ref()));
    case PathStep::Type::__EMPTY__:
      break;
  }
  throw std::invalid_argument("empty PathStep");
}

// Enters `steps[index..]`, each inside the scope of the ones before it, then
// runs `done` while they are all entered.
void enterSteps(
    const type_system::TypeSystem& typeSystem,
    PathBuilder& builder,
    const std::vector<PathStep>& steps,
    std::size_t index,
    const std::function<void()>& done) {
  if (index == steps.size()) {
    done();
    return;
  }
  auto scope = enterStep(typeSystem, builder, steps[index]);
  enterSteps(typeSystem, builder, steps, index + 1, done);
}

PathStep toStep(const dynamic::Path::Component& component) {
  PathStep step;
  folly::variant_match(
      component,
      [&](const dynamic::Path::FieldAccess& access) {
        step.fieldId_ref() = static_cast<int16_t>(access.fieldId());
      },
      [&](const dynamic::Path::ListElement& element) {
        step.listIndex_ref() = static_cast<int64_t>(element.index());
      },
      [&](const dynamic::Path::SetElement& element) {
        step.setElement_ref() = encodeValue(element.value());
      },
      [&](const dynamic::Path::MapKey& key) {
        step.mapKey_ref() = encodeValue(key.key());
      },
      [&](const dynamic::Path::MapValue& value) {
        step.mapValue_ref() = encodeValue(value.key());
      },
      [&](const dynamic::Path::AnyType& any) {
        step.anyType_ref() = encode(any.type().id().toThrift());
      });
  return step;
}

} // namespace

PathResponse runPathRequest(const PathRequest& request) {
  auto typeSystem = type_system::fromSerializable(
      decode<type_system::SerializableTypeSystem>(*request.typeSystem()));
  auto rootType = decodeType(*typeSystem, *request.rootType());
  PathResponse response;
  try {
    if (auto parse = request.parse()) {
      auto builder = PathBuilder::fromString(*typeSystem, rootType, *parse);
      response.path() = builder.toString();
      const auto path = builder.path();
      for (const auto& component : path.components()) {
        response.steps()->push_back(toStep(component));
      }
    } else {
      PathBuilder builder(rootType);
      enterSteps(*typeSystem, builder, *request.steps(), 0, [&] {
        response.path() = builder.toString();
        std::optional<dynamic::DynamicValue> root;
        if (auto value = request.value()) {
          root = decodeValue(*value, rootType);
        } else if (auto valueAny = request.valueAny()) {
          root = dynamic::Any(type::AnyData(decode<type::AnyStruct>(*valueAny)))
                     .load(rootType);
        }
        if (root) {
          const auto selected = traverse(*root, builder.path());
          if (selected && !selected->type().isAny()) {
            response.selected() = encodeValue(*selected);
            if (auto storeAs = request.storeAs()) {
              const auto any = dynamic::Any::store(
                  selected->copy(),
                  static_cast<type::StandardProtocol>(*storeAs));
              response.any() = encode(any.toThrift());
              response.loaded() = encodeValue(any.load(*typeSystem));
            }
          }
        }
      });
    }
  } catch (const InvalidPathAccessError&) {
    response = PathResponse();
    response.error() = PathError::INVALID_PATH_ACCESS;
  } catch (const type_system::InvalidTypeError&) {
    response = PathResponse();
    response.error() = PathError::INVALID_TYPE;
  } catch (const InvalidRecordError&) {
    response = PathResponse();
    response.error() = PathError::INVALID_RECORD;
  }
  return response;
}

} // namespace apache::thrift::conformance

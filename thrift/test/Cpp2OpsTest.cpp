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

#include <deque>
#include <map>
#include <memory_resource>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <folly/Utility.h>
#include <folly/concurrency/ConcurrentHashMap.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <folly/sorted_vector_types.h>
#include <thrift/lib/cpp2/op/Encode.h>
#include <thrift/lib/cpp2/protocol/BinaryProtocol.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/protocol/DebugProtocol.h>
#include <thrift/lib/cpp2/protocol/JSONProtocol.h>
#include <thrift/lib/cpp2/protocol/SimpleJSONProtocol.h>
#include <thrift/lib/cpp2/type/Tag.h>
#include <thrift/test/gen-cpp2/Cpp2OpsNative_constants.h>
#include <thrift/test/gen-cpp2/Cpp2OpsNative_types.h>
#include <thrift/test/gen-cpp2/Cpp2OpsNative_types_custom_protocol.h>

namespace thrift::test::cpp2ops {

// Serialized only by the Cpp2Ops specialization below.
struct Celsius {
  double degrees = 0;
  auto operator<=>(const Celsius&) const = default;
};

// Serialized only by the Cpp2Ops specialization below, as the container it
// wraps.
template <class C>
struct Wrapped {
  C value;
  auto operator<=>(const Wrapped&) const = default;
};

} // namespace thrift::test::cpp2ops

template <class C>
class apache::thrift::Cpp2Ops<::thrift::test::cpp2ops::Wrapped<C>> {
 public:
  using Type = ::thrift::test::cpp2ops::Wrapped<C>;
  static constexpr protocol::TType thriftType() {
    return Cpp2Ops<C>::thriftType();
  }
  template <class Protocol>
  static uint32_t write(Protocol* prot, const Type* value) {
    return Cpp2Ops<C>::write(prot, &value->value);
  }
  template <class Protocol>
  static void read(Protocol* prot, Type* value) {
    Cpp2Ops<C>::read(prot, &value->value);
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    return Cpp2Ops<C>::serializedSize(prot, &value->value);
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    return Cpp2Ops<C>::serializedSizeZC(prot, &value->value);
  }
};

template <>
class apache::thrift::Cpp2Ops<::thrift::test::cpp2ops::Celsius> {
 public:
  using Type = ::thrift::test::cpp2ops::Celsius;
  static constexpr protocol::TType thriftType() { return protocol::T_DOUBLE; }
  template <class Protocol>
  static uint32_t write(Protocol* prot, const Type* value) {
    return prot->writeDouble(value->degrees);
  }
  template <class Protocol>
  static void read(Protocol* prot, Type* value) {
    prot->readDouble(value->degrees);
  }
  template <class Protocol>
  static uint32_t serializedSize(Protocol* prot, const Type* value) {
    return prot->serializedSizeDouble(value->degrees);
  }
  template <class Protocol>
  static uint32_t serializedSizeZC(Protocol* prot, const Type* value) {
    return prot->serializedSizeDouble(value->degrees);
  }
};

namespace thrift::test::cpp2ops {

template <class T>
class Cpp2OpsTest : public testing::Test {};

TYPED_TEST_CASE_P(Cpp2OpsTest);

TYPED_TEST_P(Cpp2OpsTest, Simple) {
  std::unique_ptr<folly::IOBuf> buf;
  uint32_t size;
  {
    apache::thrift::CompactProtocolWriter writer;

    TypeParam obj;
    *obj.num_ref() = cpp2::Cpp2OpsNative_constants::num_test_value();
    *obj.str_ref() = cpp2::Cpp2OpsNative_constants::str_test_value();

    // This is mainly to test that it compiles...
    EXPECT_NE(
        0, apache::thrift::Cpp2Ops<TypeParam>::serializedSize(&writer, &obj));
    EXPECT_NE(
        0, apache::thrift::Cpp2Ops<TypeParam>::serializedSizeZC(&writer, &obj));

    folly::IOBufQueue queue;
    writer.setOutput(&queue);

    size = apache::thrift::Cpp2Ops<TypeParam>::write(&writer, &obj);
    EXPECT_NE(0, size);
    buf = queue.move();
  }

  {
    apache::thrift::CompactProtocolReader reader;
    reader.setInput(buf.get());

    TypeParam obj;
    apache::thrift::Cpp2Ops<TypeParam>::read(&reader, &obj);
    EXPECT_EQ(size, reader.getCursorPosition());

    EXPECT_EQ(cpp2::Cpp2OpsNative_constants::num_test_value(), *obj.num_ref());
    EXPECT_EQ(cpp2::Cpp2OpsNative_constants::str_test_value(), *obj.str_ref());
  }
}

REGISTER_TYPED_TEST_CASE_P(Cpp2OpsTest, Simple);

using Types = testing::Types<cpp2::Native>;
INSTANTIATE_TYPED_TEST_CASE_P(Cpp2OpsTest, Cpp2OpsTest, Types);

using apache::thrift::protocol::TType;

enum class WideEnum : int64_t { Small = 3, Wide = (int64_t{1} << 40) + 7 };

template <class T>
const T& comparable(const T& value) {
  return value;
}
std::string comparable(const folly::IOBuf& value) {
  return value.to<std::string>();
}
std::string comparable(const std::unique_ptr<folly::IOBuf>& value) {
  return value->to<std::string>();
}

template <class Writer, class Write>
std::pair<std::string, uint32_t> serializeWith(Write write) {
  Writer writer;
  folly::IOBufQueue queue;
  writer.setOutput(&queue);
  uint32_t xfer = write(writer);
  return {queue.move()->template to<std::string>(), xfer};
}

// Checks that Cpp2Ops<T> makes the same protocol calls as `write`, `size`,
// `sizeZC` and `read`, which spell out its established wire behavior.
template <
    class Writer,
    class T,
    class Write,
    class Size,
    class SizeZC,
    class Read>
void expectProtocolCalls(
    const T& value,
    TType type,
    Write write,
    Size size,
    SizeZC sizeZC,
    Read read) {
  using Ops = apache::thrift::Cpp2Ops<T>;
  EXPECT_EQ(type, Ops::thriftType());

  Writer sizer;
  EXPECT_EQ(size(sizer, value), Ops::serializedSize(&sizer, &value));
  EXPECT_EQ(sizeZC(sizer, value), Ops::serializedSizeZC(&sizer, &value));

  const auto expected =
      serializeWith<Writer>([&](Writer& w) { return write(w, value); });
  EXPECT_EQ(expected, serializeWith<Writer>([&](Writer& w) {
              return Ops::write(&w, &value);
            }));

  folly::IOBuf buf(
      folly::IOBuf::WRAP_BUFFER, folly::StringPiece(expected.first));
  typename Writer::ProtocolReader expectedReader;
  expectedReader.setInput(&buf);
  T expectedValue{};
  read(expectedReader, expectedValue);
  typename Writer::ProtocolReader reader;
  reader.setInput(&buf);
  T actualValue{};
  Ops::read(&reader, &actualValue);
  EXPECT_EQ(comparable(expectedValue), comparable(actualValue));
  EXPECT_EQ(expectedReader.getCursorPosition(), reader.getCursorPosition());
}

template <class Writer, class T, class Write, class Size, class Read>
void expectProtocolCalls(
    const T& value, TType type, Write write, Size size, Read read) {
  expectProtocolCalls<Writer>(value, type, write, size, size, read);
}

template <class Writer>
class Cpp2OpsScalarTest : public testing::Test {};

using Writers = testing::Types<
    apache::thrift::BinaryProtocolWriter,
    apache::thrift::CompactProtocolWriter,
    apache::thrift::SimpleJSONProtocolWriter,
    apache::thrift::JSONProtocolWriter>;
TYPED_TEST_SUITE(Cpp2OpsScalarTest, Writers);

TYPED_TEST(Cpp2OpsScalarTest, Bool) {
  expectProtocolCalls<TypeParam>(
      true,
      TType::T_BOOL,
      [](auto& p, bool v) { return p.writeBool(v); },
      [](auto& p, bool v) { return p.serializedSizeBool(v); },
      [](auto& p, bool& v) { p.readBool(v); });
}

TYPED_TEST(Cpp2OpsScalarTest, SignedIntegers) {
  expectProtocolCalls<TypeParam>(
      int8_t{-7},
      TType::T_BYTE,
      [](auto& p, int8_t v) { return p.writeByte(v); },
      [](auto& p, int8_t v) { return p.serializedSizeByte(v); },
      [](auto& p, int8_t& v) { p.readByte(v); });
  expectProtocolCalls<TypeParam>(
      int16_t{-300},
      TType::T_I16,
      [](auto& p, int16_t v) { return p.writeI16(v); },
      [](auto& p, int16_t v) { return p.serializedSizeI16(v); },
      [](auto& p, int16_t& v) { p.readI16(v); });
  expectProtocolCalls<TypeParam>(
      int32_t{-70000},
      TType::T_I32,
      [](auto& p, int32_t v) { return p.writeI32(v); },
      [](auto& p, int32_t v) { return p.serializedSizeI32(v); },
      [](auto& p, int32_t& v) { p.readI32(v); });
  expectProtocolCalls<TypeParam>(
      int64_t{-5000000000},
      TType::T_I64,
      [](auto& p, int64_t v) { return p.writeI64(v); },
      [](auto& p, int64_t v) { return p.serializedSizeI64(v); },
      [](auto& p, int64_t& v) { p.readI64(v); });
}

TYPED_TEST(Cpp2OpsScalarTest, UnsignedIntegers) {
  expectProtocolCalls<TypeParam>(
      uint8_t{200},
      TType::T_BYTE,
      [](auto& p, uint8_t v) { return p.writeByte(folly::to_signed(v)); },
      [](auto& p, uint8_t v) {
        return p.serializedSizeByte(folly::to_signed(v));
      },
      [](auto& p, uint8_t& v) {
        int8_t s;
        p.readByte(s);
        v = folly::to_unsigned(s);
      });
  expectProtocolCalls<TypeParam>(
      uint16_t{60000},
      TType::T_I16,
      [](auto& p, uint16_t v) { return p.writeI16(folly::to_signed(v)); },
      [](auto& p, uint16_t v) {
        return p.serializedSizeI16(folly::to_signed(v));
      },
      [](auto& p, uint16_t& v) {
        int16_t s;
        p.readI16(s);
        v = folly::to_unsigned(s);
      });
  expectProtocolCalls<TypeParam>(
      uint32_t{4000000000},
      TType::T_I32,
      [](auto& p, uint32_t v) { return p.writeI32(folly::to_signed(v)); },
      [](auto& p, uint32_t v) {
        return p.serializedSizeI32(folly::to_signed(v));
      },
      [](auto& p, uint32_t& v) {
        int32_t s;
        p.readI32(s);
        v = folly::to_unsigned(s);
      });
  expectProtocolCalls<TypeParam>(
      uint64_t{18000000000000000000u},
      TType::T_I64,
      [](auto& p, uint64_t v) { return p.writeI64(folly::to_signed(v)); },
      [](auto& p, uint64_t v) {
        return p.serializedSizeI64(folly::to_signed(v));
      },
      [](auto& p, uint64_t& v) {
        int64_t s;
        p.readI64(s);
        v = folly::to_unsigned(s);
      });
}

TYPED_TEST(Cpp2OpsScalarTest, FloatingPoint) {
  expectProtocolCalls<TypeParam>(
      1.5f,
      TType::T_FLOAT,
      [](auto& p, float v) { return p.writeFloat(v); },
      [](auto& p, float v) { return p.serializedSizeFloat(v); },
      [](auto& p, float& v) { p.readFloat(v); });
  expectProtocolCalls<TypeParam>(
      -2.25,
      TType::T_DOUBLE,
      [](auto& p, double v) { return p.writeDouble(v); },
      [](auto& p, double v) { return p.serializedSizeDouble(v); },
      [](auto& p, double& v) { p.readDouble(v); });
}

// Enums are i32 on the wire whatever their underlying type.
TYPED_TEST(Cpp2OpsScalarTest, Enum) {
  for (auto value : {WideEnum::Small, WideEnum::Wide}) {
    expectProtocolCalls<TypeParam>(
        value,
        TType::T_I32,
        [](auto& p, WideEnum v) { return p.writeI32(static_cast<int32_t>(v)); },
        [](auto& p, WideEnum v) {
          return p.serializedSizeI32(static_cast<int32_t>(v));
        },
        [](auto& p, WideEnum& v) {
          int32_t i;
          p.readI32(i);
          v = static_cast<WideEnum>(i);
        });
  }
}

// Strings use the string, not binary, protocol methods, which differ in JSON.
TYPED_TEST(Cpp2OpsScalarTest, String) {
  expectProtocolCalls<TypeParam>(
      std::string("h\xc3\xa9llo"),
      TType::T_STRING,
      [](auto& p, const std::string& v) { return p.writeString(v); },
      [](auto& p, const std::string& v) { return p.serializedSizeString(v); },
      [](auto& p, std::string& v) { p.readString(v); });
  expectProtocolCalls<TypeParam>(
      folly::fbstring("h\xc3\xa9llo"),
      TType::T_STRING,
      [](auto& p, const folly::fbstring& v) { return p.writeString(v); },
      [](auto& p, const folly::fbstring& v) {
        return p.serializedSizeString(v);
      },
      [](auto& p, folly::fbstring& v) { p.readString(v); });
}

TYPED_TEST(Cpp2OpsScalarTest, Binary) {
  const auto buf = folly::IOBuf::copyBuffer(
      "\xff\x01"
      "binary");
  expectProtocolCalls<TypeParam>(
      *buf,
      TType::T_STRING,
      [](auto& p, const folly::IOBuf& v) { return p.writeBinary(v); },
      [](auto& p, const folly::IOBuf& v) { return p.serializedSizeBinary(v); },
      [](auto& p, const folly::IOBuf& v) {
        return p.serializedSizeZCBinary(v);
      },
      [](auto& p, folly::IOBuf& v) { p.readBinary(v); });
  expectProtocolCalls<TypeParam>(
      buf->clone(),
      TType::T_STRING,
      [](auto& p, const std::unique_ptr<folly::IOBuf>& v) {
        return p.writeBinary(v);
      },
      [](auto& p, const std::unique_ptr<folly::IOBuf>& v) {
        return p.serializedSizeBinary(v);
      },
      [](auto& p, const std::unique_ptr<folly::IOBuf>& v) {
        return p.serializedSizeZCBinary(v);
      },
      [](auto& p, std::unique_ptr<folly::IOBuf>& v) { p.readBinary(v); });
}

namespace type = apache::thrift::type;

// Checks that Cpp2Ops<T> serializes `value` as op does with `Tag`, the tag of a
// Thrift field of type T, so that a container serializes the same through
// Cpp2Ops as in a generated struct.
template <class Writer, class Tag, class T>
void expectSerializesAs(const T& value) {
  namespace op = apache::thrift::op;
  expectProtocolCalls<Writer>(
      value,
      op::typeTagToTType<Tag>,
      [](auto& p, const T& v) {
        return static_cast<uint32_t>(op::encode<Tag>(p, v));
      },
      [](auto& p, const T& v) {
        return static_cast<uint32_t>(op::serialized_size<false, Tag>(p, v));
      },
      [](auto& p, const T& v) {
        return static_cast<uint32_t>(op::serialized_size<true, Tag>(p, v));
      },
      [](auto& p, T& v) { op::decode<Tag>(p, v); });
}

// Checks that Cpp2Ops<T> serializes `value` as op does `like` with `Tag`, and
// reads it back.
template <class Writer, class Tag, class T, class U>
void expectSerializesLike(const T& value, const U& like) {
  namespace op = apache::thrift::op;
  using Ops = apache::thrift::Cpp2Ops<T>;
  EXPECT_EQ(op::typeTagToTType<Tag>, Ops::thriftType());

  Writer sizer;
  EXPECT_EQ(
      (op::serialized_size<false, Tag>(sizer, like)),
      Ops::serializedSize(&sizer, &value));
  EXPECT_EQ(
      (op::serialized_size<true, Tag>(sizer, like)),
      Ops::serializedSizeZC(&sizer, &value));

  const auto expected = serializeWith<Writer>([&](Writer& w) {
    return static_cast<uint32_t>(op::encode<Tag>(w, like));
  });
  EXPECT_EQ(expected, serializeWith<Writer>([&](Writer& w) {
              return Ops::write(&w, &value);
            }));

  folly::IOBuf buf(
      folly::IOBuf::WRAP_BUFFER, folly::StringPiece(expected.first));
  typename Writer::ProtocolReader reader;
  reader.setInput(&buf);
  T read{};
  Ops::read(&reader, &read);
  EXPECT_EQ(value, read);
  EXPECT_EQ(expected.first.size(), reader.getCursorPosition());
}

cpp2::Native native(int32_t num, std::string str) {
  cpp2::Native ret;
  ret.num() = num;
  ret.str() = std::move(str);
  return ret;
}

template <class Writer>
class Cpp2OpsListTest : public testing::Test {};
TYPED_TEST_SUITE(Cpp2OpsListTest, Writers);

template <class Writer>
class Cpp2OpsSetTest : public testing::Test {};
TYPED_TEST_SUITE(Cpp2OpsSetTest, Writers);

template <class Writer>
class Cpp2OpsMapTest : public testing::Test {};
TYPED_TEST_SUITE(Cpp2OpsMapTest, Writers);

TYPED_TEST(Cpp2OpsListTest, Elements) {
  expectSerializesAs<TypeParam, type::list<type::i32_t>>(
      std::vector<int32_t>{3, -1, 70000});
  expectSerializesAs<TypeParam, type::list<type::i32_t>>(
      std::vector<int32_t>{});
  expectSerializesAs<TypeParam, type::list<type::bool_t>>(
      std::vector<bool>{true, false, true});
  expectSerializesAs<TypeParam, type::list<type::i16_t>>(
      std::deque<int16_t>{-2, 300});
  expectSerializesAs<
      TypeParam,
      type::list<type::cpp_type<uint8_t, type::byte_t>>>(
      std::vector<uint8_t>{0, 200, 255});
  expectSerializesAs<
      TypeParam,
      type::list<type::cpp_type<uint64_t, type::i64_t>>>(
      std::vector<uint64_t>{1, 18000000000000000000u});
  expectSerializesAs<TypeParam, type::list<type::string_t>>(
      std::vector<std::string>{"a", "", "h\xc3\xa9llo"});
  expectSerializesAs<TypeParam, type::list<type::enum_t<WideEnum>>>(
      std::vector<WideEnum>{WideEnum::Small, WideEnum::Wide});
  expectSerializesAs<TypeParam, type::list<type::struct_t<cpp2::Native>>>(
      std::vector<cpp2::Native>{native(1, "x"), native(2, "y")});
  expectSerializesAs<TypeParam, type::list<type::list<type::i64_t>>>(
      std::vector<std::vector<int64_t>>{{1, 2}, {}, {-5000000000}});
}

TYPED_TEST(Cpp2OpsListTest, ElementsWithUserCpp2Ops) {
  expectSerializesLike<TypeParam, type::list<type::double_t>>(
      std::vector<Celsius>{{1.5}, {-40}}, std::vector<double>{1.5, -40});
  expectSerializesLike<TypeParam, type::list<type::list<type::i32_t>>>(
      std::vector<Wrapped<std::vector<int32_t>>>{{{1, 2}}, {{}}},
      std::vector<std::vector<int32_t>>{{1, 2}, {}});
}

TYPED_TEST(Cpp2OpsSetTest, Elements) {
  expectSerializesAs<TypeParam, type::set<type::string_t>>(
      std::set<std::string>{"b", "a", "c"});
  expectSerializesAs<TypeParam, type::set<type::i64_t>>(
      folly::sorted_vector_set<int64_t>{9, -3, 4});
  expectSerializesAs<TypeParam, type::set<type::i32_t>>(
      std::unordered_set<int32_t>{5, 1, 3});
  expectSerializesAs<
      TypeParam,
      type::set<type::cpp_type<uint16_t, type::i16_t>>>(
      std::set<uint16_t>{60000, 1});
  expectSerializesAs<TypeParam, type::set<type::i32_t>>(
      folly::F14FastSet<int32_t>{5, 1, 3});
  expectSerializesAs<TypeParam, type::set<type::set<type::byte_t>>>(
      std::set<std::set<int8_t>>{{1, 2}, {}});
}

TYPED_TEST(Cpp2OpsSetTest, ElementsWithUserCpp2Ops) {
  expectSerializesLike<TypeParam, type::set<type::double_t>>(
      std::set<Celsius>{{1.5}, {-40}}, std::set<double>{1.5, -40});
  expectSerializesLike<TypeParam, type::set<type::set<type::i32_t>>>(
      std::set<Wrapped<std::set<int32_t>>>{{{1, 2}}, {{}}},
      std::set<std::set<int32_t>>{{1, 2}, {}});
}

// As in generated structs, F14 vector sets are written in insertion order.
TYPED_TEST(Cpp2OpsSetTest, F14VectorSetInInsertionOrder) {
  expectSerializesLike<TypeParam, type::set<type::i32_t>>(
      folly::F14VectorSet<int32_t>{1, 2, 3}, std::vector<int32_t>{1, 2, 3});
}

TYPED_TEST(Cpp2OpsMapTest, Elements) {
  expectSerializesAs<
      TypeParam,
      type::map<type::string_t, type::struct_t<cpp2::Native>>>(
      std::map<std::string, cpp2::Native>{
          {"b", native(1, "x")}, {"a", native(2, "y")}});
  expectSerializesAs<TypeParam, type::map<type::i16_t, type::double_t>>(
      folly::sorted_vector_map<int16_t, double>{{3, 1.5}, {-1, -2.25}});
  expectSerializesAs<
      TypeParam,
      type::map<type::i32_t, type::list<type::string_t>>>(
      std::unordered_map<int32_t, std::vector<std::string>>{
          {1, {"a", "b"}}, {2, {}}});
  expectSerializesAs<TypeParam, type::map<type::i64_t, type::bool_t>>(
      folly::F14NodeMap<int64_t, bool>{{7, true}, {8, false}});
  expectSerializesAs<
      TypeParam,
      type::map<
          type::cpp_type<uint32_t, type::i32_t>,
          type::cpp_type<uint8_t, type::byte_t>>>(
      std::map<uint32_t, uint8_t>{{4000000000, 200}, {1, 2}});
  expectSerializesAs<
      TypeParam,
      type::map<type::enum_t<WideEnum>, type::map<type::i32_t, type::i32_t>>>(
      std::map<WideEnum, std::map<int32_t, int32_t>>{
          {WideEnum::Wide, {{1, 2}}}, {WideEnum::Small, {}}});
}

TYPED_TEST(Cpp2OpsMapTest, ElementsWithUserCpp2Ops) {
  expectSerializesLike<TypeParam, type::map<type::double_t, type::double_t>>(
      std::map<Celsius, Celsius>{{{1.5}, {-40}}, {{3}, {4}}},
      std::map<double, double>{{1.5, -40}, {3, 4}});
  expectSerializesLike<
      TypeParam,
      type::map<type::i32_t, type::map<type::i32_t, type::i32_t>>>(
      std::map<int32_t, Wrapped<std::map<int32_t, int32_t>>>{
          {1, {{{2, 3}}}}, {4, {}}},
      std::map<int32_t, std::map<int32_t, int32_t>>{{1, {{2, 3}}}, {4, {}}});
}

// As in generated structs, F14 vector maps are written in insertion order.
TYPED_TEST(Cpp2OpsMapTest, F14VectorMapInInsertionOrder) {
  expectSerializesLike<TypeParam, type::map<type::i32_t, type::i32_t>>(
      folly::F14VectorMap<int32_t, int32_t>{{1, 10}, {2, 20}, {3, 30}},
      std::vector<std::pair<int32_t, int32_t>>{{1, 10}, {2, 20}, {3, 30}});
}

template <class T>
std::string writeCompact(const T& value) {
  apache::thrift::CompactProtocolWriter writer;
  folly::IOBufQueue queue;
  writer.setOutput(&queue);
  apache::thrift::Cpp2Ops<T>::write(&writer, &value);
  return queue.move()->toString();
}

// Writes `written` with Compact, which writes every integer width as the same
// varint, and checks that Cpp2Ops reads it back as `expected`.
template <class W, class T>
void expectReadsAs(const W& written, const T& expected) {
  const std::string bytes = writeCompact(written);
  const auto buf = folly::IOBuf::wrapBuffer(bytes.data(), bytes.size());
  apache::thrift::CompactProtocolReader reader;
  reader.setInput(buf.get());
  T read;
  apache::thrift::Cpp2Ops<T>::read(&reader, &read);
  EXPECT_EQ(read, expected);
  EXPECT_EQ(reader.getCursorPosition(), bytes.size());
}

template <class T>
uint32_t sizeCompact(const T& value) {
  apache::thrift::CompactProtocolWriter writer;
  const uint32_t size =
      apache::thrift::Cpp2Ops<T>::serializedSize(&writer, &value);
  EXPECT_EQ(
      size, apache::thrift::Cpp2Ops<T>::serializedSizeZC(&writer, &value));
  return size;
}

TEST(Cpp2OpsTest, ConcurrentHashMapWritesLikeMap) {
  folly::ConcurrentHashMap<std::string, std::string> map;
  map.insert("key", "value");
  EXPECT_EQ(
      writeCompact(map),
      writeCompact(std::map<std::string, std::string>{{"key", "value"}}));
  EXPECT_EQ(
      sizeCompact(map),
      sizeCompact(std::map<std::string, std::string>{{"key", "value"}}));
}

// Unlike generated structs, which skip it, Cpp2Ops reads a list whose wire
// element type differs from the C++ one as the C++ type, as it always has.
TEST(Cpp2OpsTest, ListOfOtherElementTypeIsReadAsTheCppType) {
  expectReadsAs(
      std::vector<int64_t>{1, -2, 300}, std::vector<int32_t>{1, -2, 300});
  expectReadsAs(
      std::vector<std::vector<int64_t>>{{1, -2}, {300}},
      std::vector<std::vector<int32_t>>{{1, -2}, {300}});
}

// As for lists, Cpp2Ops reads a set whose wire element type differs from the
// C++ one as the C++ type.
TEST(Cpp2OpsTest, SetOfOtherElementTypeIsReadAsTheCppType) {
  expectReadsAs(std::set<int64_t>{1, -2, 300}, std::set<int32_t>{1, -2, 300});
  expectReadsAs(
      std::vector<std::set<int64_t>>{{1, -2}, {300}},
      std::vector<std::set<int32_t>>{{1, -2}, {300}});
}

// As for lists, Cpp2Ops reads a map whose wire key or value type differs from
// the C++ one as the C++ type.
TEST(Cpp2OpsTest, MapOfOtherValueTypeIsReadAsTheCppType) {
  expectReadsAs(
      std::map<int32_t, int64_t>{{1, 10}, {2, -20}},
      std::map<int32_t, int32_t>{{1, 10}, {2, -20}});
  expectReadsAs(
      std::map<int64_t, std::map<int32_t, int64_t>>{{1, {{2, 3}}}},
      std::map<int32_t, std::map<int64_t, int32_t>>{{1, {{2, 3}}}});
}

// As in generated structs, the first of duplicate map keys wins.
template <class Map>
void expectFirstDuplicateKeyWins() {
  apache::thrift::CompactProtocolWriter writer;
  folly::IOBufQueue queue;
  writer.setOutput(&queue);
  writer.writeMapBegin(TType::T_I32, TType::T_STRING, 2);
  writer.writeI32(1);
  writer.writeString("first");
  writer.writeI32(1);
  writer.writeString("second");
  writer.writeMapEnd();
  const auto buf = queue.move();

  apache::thrift::CompactProtocolReader reader;
  reader.setInput(buf.get());
  Map read;
  apache::thrift::Cpp2Ops<Map>::read(&reader, &read);
  EXPECT_EQ(read, (Map{{1, "first"}}));
  EXPECT_EQ(reader.getCursorPosition(), buf->computeChainDataLength());
}

TEST(Cpp2OpsTest, FirstDuplicateMapKeyWins) {
  expectFirstDuplicateKeyWins<std::map<int32_t, std::string>>();
  expectFirstDuplicateKeyWins<std::unordered_map<int32_t, std::string>>();
  expectFirstDuplicateKeyWins<folly::F14FastMap<int32_t, std::string>>();
}

TEST(Cpp2OpsTest, StringWithCustomAllocator) {
  const char* const kTooLong =
      "This is too long for the small string optimization";
  const std::vector<std::string> expected{kTooLong, "b"};
  const std::pmr::vector<std::pmr::string> value{kTooLong, "b"};
  const std::string bytes = writeCompact(value);
  EXPECT_EQ(bytes, writeCompact(expected));
  EXPECT_EQ(sizeCompact(value), sizeCompact(expected));
  EXPECT_EQ(
      apache::thrift::debugString(value),
      apache::thrift::debugString(expected));

  std::pmr::monotonic_buffer_resource res;
  std::pmr::vector<std::pmr::string> read(&res);
  const auto buf = folly::IOBuf::wrapBuffer(bytes.data(), bytes.size());
  apache::thrift::CompactProtocolReader reader;
  reader.setInput(buf.get());
  apache::thrift::Cpp2Ops<decltype(read)>::read(&reader, &read);
  EXPECT_EQ(read, value);
  EXPECT_EQ(read[0].get_allocator().resource(), &res);
}

} // namespace thrift::test::cpp2ops

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  return RUN_ALL_TESTS();
}

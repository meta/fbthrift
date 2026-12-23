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

#include <thrift/compiler/ast/t_program.h>

#include <map>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/compiler/ast/t_const.h>
#include <thrift/compiler/ast/t_const_value.h>
#include <thrift/compiler/ast/t_enum.h>
#include <thrift/compiler/ast/t_struct.h>
#include <thrift/compiler/ast/t_union.h>
#include <thrift/compiler/ast/uri.h>

namespace apache::thrift::compiler {
namespace {

TEST(TProgram, GlobalEnumBindings) {
  t_program a("a/s.thrift", "a/s.thrift");
  t_program b("b/s.thrift", "b/s.thrift");
  t_struct first(&a, "First");
  t_struct second(&b, "Second");
  t_struct ordinary(&a, "Ordinary");
  t_global_scope scope;
  const auto full = scope::enum_id{{}, "s", "E", "V"};
  const auto alias = scope::scoped_id{{}, "s", "V"};
  scope.add_definition(first, "E", "V");
  scope.add_definition(second, "E", "V");
  EXPECT_EQ(scope.find(full), &second);
  EXPECT_EQ(scope.find(alias), &first);
  scope.add_definition(ordinary, "V");
  scope.add_definition(first, "F", "V");
  EXPECT_EQ(scope.find(alias), &ordinary);
  EXPECT_EQ(scope.find(full), &second);
  EXPECT_EQ(scope.find<t_const>(alias), nullptr);
  EXPECT_EQ(scope.find(scope::enum_id{{}, "s", "E", "W"}), nullptr);
}

TEST(TProgram, GlobalLookupMatchesMap) {
  t_program a("a/s.thrift", "a/s.thrift");
  t_program b("b/s.thrift", "b/s.thrift");
  t_program c("c.thrift", "c.thrift");
  std::vector<std::string> names;
  names.reserve(1500);
  for (int i = 0; i < 1500; ++i) {
    names.push_back("long_name_" + std::to_string(i));
  }
  std::vector<std::unique_ptr<t_struct>> nodes;
  for (auto* program : {&a, &b, &c}) {
    for (int i = 0; i < 100; ++i) {
      nodes.push_back(std::make_unique<t_struct>(program, names[i]));
    }
  }
  using key = std::tuple<std::string_view, std::string_view, std::string_view>;
  std::map<key, const t_named*> expected;
  t_global_scope scope;
  std::mt19937 rng(12368);
  for (int i = 0; i < 20000; ++i) {
    auto& node = *nodes[rng() % nodes.size()];
    const auto& program = node.program()->name();
    std::string_view name = names[rng() % 300];
    std::string_view value;
    if (i % 4 != 0) {
      value = i % 4 == 1 ? std::string_view("UNKNOWN")
                         : std::string_view(names[rng() % names.size()]);
      expected.try_emplace(key{program, value, ""}, &node);
    }
    expected[{program, name, value}] = &node;
    scope.add_definition(node, name, value);
  }
  for (const auto& [id, node] : expected) {
    auto [program, name, value] = id;
    EXPECT_EQ(scope.find(scope::enum_id{{}, program, name, value}), node);
    EXPECT_EQ(scope.find(scope::enum_id{{}, "missing", name, value}), nullptr);
    EXPECT_EQ(
        scope.find(scope::enum_id{{}, program, name, "missing"}), nullptr);
  }
}

TEST(TProgram, ConstValueContainers) {
  auto make = [] {
    auto map = t_const_value::make_map();
    for (int i = 0; i < 20; ++i) {
      auto list = t_const_value::make_list();
      list->add_list(std::make_unique<t_const_value>(i));
      list->add_list(
          std::make_unique<t_const_value>(
              "a string value long enough to allocate " + std::to_string(i)));
      map->add_map(std::make_unique<t_const_value>(i), std::move(list));
    }
    return map;
  };
  auto original = make();
  auto copy = original->clone();
  ASSERT_EQ(copy->get_map().size(), 20u);
  for (int i = 0; i < 20; ++i) {
    const auto& [key, value] = copy->get_map()[i];
    EXPECT_NE(key, original->get_map()[i].first);
    EXPECT_EQ(key->get_integer(), i);
    ASSERT_EQ(value->get_list().size(), 2u);
    EXPECT_EQ(value->get_list()[0]->get_integer(), i);
  }
  t_const_value moved(std::move(*copy));
  EXPECT_EQ(moved.get_map().size(), 20u);
  // Move-assign over a populated container and from an empty one.
  auto target = make();
  *target = std::move(moved);
  EXPECT_EQ(target->get_map().size(), 20u);
  // Self-move leaves a valid value; its contents are unspecified.
  auto& self = *target;
  self = std::move(*target);
  *target = t_const_value(5);
  EXPECT_EQ(target->get_integer(), 5);
  EXPECT_FALSE(original->is_empty());
}

TEST(PackageTest, Empty) {
  t_package pkg;
  EXPECT_TRUE(pkg.empty());
  EXPECT_THAT(pkg.domain(), ::testing::IsEmpty());
  EXPECT_THAT(pkg.path(), ::testing::IsEmpty());
  EXPECT_THAT(pkg.get_uri("hi"), "");
}

TEST(PackageTest, Simple) {
  t_package pkg("test.dev/foo/bar");
  EXPECT_FALSE(pkg.empty());
  EXPECT_THAT(pkg.domain(), ::testing::ElementsAre("test", "dev"));
  EXPECT_THAT(pkg.path(), ::testing::ElementsAre("foo", "bar"));
  EXPECT_THAT(pkg.get_uri("hi"), "test.dev/foo/bar/hi");

  t_package other(pkg.domain(), pkg.path());
  EXPECT_THAT(other.domain(), ::testing::ElementsAre("test", "dev"));
  EXPECT_THAT(other.path(), ::testing::ElementsAre("foo", "bar"));
  EXPECT_THAT(other.get_uri("hi"), "test.dev/foo/bar/hi");
}

TEST(TProgram, GetNamespace) {
  t_program program("", "");

  const std::string expect_1 = "this.namespace";
  program.set_namespace("java", expect_1);
  program.set_namespace("java.swift", expect_1);

  const std::string expect_2 = "other.namespace";
  program.set_namespace("cpp", expect_2);
  program.set_namespace("py", expect_2);

  const std::string expect_3;

  EXPECT_EQ(expect_1, program.get_namespace("java"));
  EXPECT_EQ(expect_1, program.get_namespace("java.swift"));
  EXPECT_EQ(expect_2, program.get_namespace("cpp"));
  EXPECT_EQ(expect_2, program.get_namespace("py"));
  EXPECT_EQ(expect_3, program.get_namespace("Non existent"));
}

TEST(TProgram, SetIncludePrefix) {
  t_program program("", "");

  const std::string dir_path_1 = "/this/is/a/dir";
  const std::string dir_path_2 = "/this/is/a/dir/";

  const std::string expect = "/this/is/a/dir/";

  program.set_include_prefix(dir_path_1);
  EXPECT_EQ(expect, program.include_prefix());
  program.set_include_prefix(dir_path_2);
  EXPECT_EQ(expect, program.include_prefix());
}

TEST(TProgram, ComputeNameFromFilePath) {
  t_program program("", "");

  const std::string expect = "tprogramtest";
  const std::string& file_path_1 = expect;
  const std::string file_path_2 = expect + ".thrift";
  const std::string file_path_3 = "/this/is/a/path/" + expect + ".thrift";

  EXPECT_EQ(expect, program.compute_name_from_file_path(file_path_1));
  EXPECT_EQ(expect, program.compute_name_from_file_path(file_path_2));
  EXPECT_EQ(expect, program.compute_name_from_file_path(file_path_3));
}

TEST(TProgram, AddDefinitionUri) {
  t_program program(
      "path/to/program.thrift", "/root/some/path/to/program.thrift");
  program.set_package(t_package{"test.dev/foo/bar"});

  EXPECT_EQ(program.name(), "program");
  EXPECT_THAT(
      program.package().domain(), ::testing::ElementsAre("test", "dev"));
  EXPECT_THAT(program.package().path(), ::testing::ElementsAre("foo", "bar"));

  { // Inherits uri and is accessible.
    auto& def = program.add_def(std::make_unique<t_struct>(&program, "Struct"));
    EXPECT_FALSE(def.explicit_uri());
    EXPECT_EQ(def.uri(), "test.dev/foo/bar/Struct");
    EXPECT_EQ(
        &def, program.global_scope()->find_by_uri("test.dev/foo/bar/Struct"));
  }
  { // Explicit override.
    auto& def = program.add_def(std::make_unique<t_enum>(&program, "Enum"), "");
    EXPECT_TRUE(def.explicit_uri());
    EXPECT_EQ(def.uri(), "");
  }
  { // Explicit annotation override.
    auto node = std::make_unique<t_union>(&program, "Union");
    auto& uri_type = program.add_def(
        std::make_unique<t_struct>(&program, "ThriftUri"), kUriUri);
    auto uri_value = t_const_value::make_map();
    uri_value->add_map(
        std::make_unique<t_const_value>("value"),
        std::make_unique<t_const_value>(""));
    node->add_structured_annotation(
        std::make_unique<t_const>(
            &program, uri_type, "", std::move(uri_value)));
    auto& def = program.add_def(std::move(node));
    EXPECT_TRUE(def.explicit_uri());
    EXPECT_EQ(def.uri(), "");
  }
}

} // namespace
} // namespace apache::thrift::compiler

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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <thrift/compiler/whisker/eval_context.h>

#include <vector>

#include <fmt/core.h>

namespace w = whisker::make;

namespace whisker {

namespace {
/**
 * An object with no properties.
 */
class empty_map : public map {
 public:
  std::optional<object> lookup_property(std::string_view) const override {
    return std::nullopt;
  }
};

/**
 * When looking up a property, always returns a whisker::string that is the
 * property name repeated twice.
 */
class double_property_name
    : public map,
      public std::enable_shared_from_this<double_property_name> {
 public:
  std::optional<object> lookup_property(std::string_view id) const override {
    return w::string(fmt::format("{0}{0}", id));
  }
};

/**
 * When looking up a property, always returns the same whisker::object as a
 * reference.
 */
class delegate_to : public map {
 public:
  explicit delegate_to(whisker::object delegate)
      : delegate_(std::move(delegate)) {}

 private:
  std::optional<object> lookup_property(std::string_view) const override {
    return delegate_;
  }

  whisker::object delegate_;
};

ast::variable_component make_variable_component_from_string(std::string name) {
  // The source range is not important for testing here
  ast::identifier property{source_range(), std::move(name)};
  return ast::variable_component{
      source_range(), std::nullopt /* prototype */, std::move(property)};
}

template <typename... Components>
ast::variable_lookup path(Components&&... components) {
  if constexpr (sizeof...(Components) == 0) {
    return ast::variable_lookup{
        source_range(), ast::variable_lookup::this_ref()};
  } else {
    std::vector<ast::variable_component> chain = {
        make_variable_component_from_string(
            std::string(std::forward<Components>(components)))...,
    };
    return ast::variable_lookup{source_range(), std::move(chain)};
  }
}

class EvalContextTest : public testing::Test {
 public:
  EvalContextTest() : diags_(diagnostics_engine::ignore_all(src_manager_)) {}

  diagnostics_engine& diags() { return diags_; }

 private:
  source_manager src_manager_;
  diagnostics_engine diags_;
};

} // namespace

TEST_F(EvalContextTest, basic_name_resolution) {
  auto root =
      w::map({{"foo", w::map({{"bar", w::i64(3)}, {"baz", w::i64(4)}})}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  EXPECT_EQ(**ctx.look_up_object(path("foo", "bar")), i64(3));
  EXPECT_EQ(**ctx.look_up_object(path("foo", "baz")), i64(4));
  EXPECT_EQ(
      **ctx.look_up_object(path("foo")),
      w::map({{"bar", w::i64(3)}, {"baz", w::i64(4)}}));
  EXPECT_EQ(**ctx.look_up_object(path()), root);
}

TEST_F(EvalContextTest, parent_scope) {
  object root = w::map(
      {{"foo", w::map({{"bar", w::i64(3)}, {"baz", w::i64(4)}})},
       {"parent", w::string("works")}});
  object child_1 = w::map({{"foo", w::map({{"abc", w::i64(5)}})}});
  object child_2 = w::map({{"bar", w::map({{"baz", w::boolean(true)}})}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  ctx.push_scope(child_1);
  ctx.push_scope(child_2);

  // Unknown top-level name should fail
  {
    auto err = get_error<eval_scope_lookup_error>(
        ctx.look_up_object(path("unknown", "bar")));
    EXPECT_EQ(err.property_name(), "unknown");
    EXPECT_EQ(
        err.searched_scopes(),
        std::vector<object>({child_2, child_1, root, ctx.global_scope()}));
  }

  EXPECT_EQ(**ctx.look_up_object(path()), child_2);
  EXPECT_EQ(**ctx.look_up_object(path("foo", "abc")), i64(5));
  // child_1 should shadow `foo` from root
  {
    auto err = get_error<eval_property_lookup_error>(
        ctx.look_up_object(path("foo", "bar")));
    EXPECT_EQ(err.missing_from(), w::map({{"abc", w::i64(5)}}));
    EXPECT_EQ(err.property_name(), "bar");
    EXPECT_EQ(err.success_path(), std::vector<std::string>{"foo"});
  }
  // Unshadowed names from root should still be accessible
  EXPECT_EQ(**ctx.look_up_object(path("parent")), "works");
  // Subobjects from shadowed names should be accessible
  EXPECT_EQ(**ctx.look_up_object(path("bar", "baz")), true);

  // Should still be shadowing after popping unrelated scope
  ctx.pop_scope();
  EXPECT_EQ(**ctx.look_up_object(path()), child_1);
  EXPECT_TRUE(
      has_error<eval_property_lookup_error>(
          ctx.look_up_object(path("foo", "bar"))));

  // Shadowing should stop
  ctx.pop_scope();
  EXPECT_EQ(**ctx.look_up_object(path()), root);
  EXPECT_EQ(**ctx.look_up_object(path("foo", "bar")), i64(3));
}

TEST_F(EvalContextTest, locals) {
  object root = w::map(
      {{"foo", w::map({{"bar", w::i64(3)}, {"baz", w::i64(4)}})},
       {"foo-2", w::f64(2.0)}});
  object child_1 = w::map({{"foo-2", w::string("shadowed")}});

  auto ctx = eval_context::with_root_scope(diags(), root);
  ctx.push_scope(child_1);

  EXPECT_EQ(**ctx.look_up_object(path("foo-2")), "shadowed");
  // Locals shadow objects in current scope.
  ctx.bind_local("foo-2", manage_owned<object>(w::string("local"))).value();
  EXPECT_EQ(**ctx.look_up_object(path("foo-2")), "local");

  // Locals shadow objects in parent scopes.
  ctx.bind_local("foo", manage_owned<object>(w::string("local"))).value();
  EXPECT_EQ(**ctx.look_up_object(path("foo")), "local");

  // Locals are unbound when the current scope is popped.
  ctx.pop_scope();
  EXPECT_EQ(
      **ctx.look_up_object(path("foo")),
      w::map({{"bar", w::i64(3)}, {"baz", w::i64(4)}}));
  EXPECT_EQ(**ctx.look_up_object(path("foo-2")), 2.0);
}

TEST_F(EvalContextTest, many_locals) {
  auto ctx = eval_context::with_root_scope(
      diags(), w::map({{"b", w::i64(-1)}, {"bc", w::i64(-2)}}));
  ctx.push_scope(w::null);
  const std::vector<std::string> names = {
      "zz", "a", "bb", "b", "aaa", "ab", "ba", "c", "abc", "abd", "long_name"};
  for (std::size_t i = 0; i < names.size(); ++i) {
    ctx.bind_local(names[i], w::i64(i64(i))).value();
    if (i == 3 || i == 4 || i == 7 || i == 8) {
      EXPECT_FALSE(ctx.bind_local(names[i], w::null).has_value());
      EXPECT_FALSE(ctx.look_up_value(path("absent")).has_value());
      for (std::size_t j = 0; j <= i; ++j) {
        EXPECT_EQ(ctx.look_up_value(path(names[j])).value(), w::i64(i64(j)));
      }
    }
  }
  for (std::size_t i = 0; i < names.size(); ++i) {
    EXPECT_EQ(**ctx.look_up_object(path(names[i])), i64(i)) << names[i];
  }
  // Names that are not locals resolve through the scope objects.
  EXPECT_EQ(**ctx.look_up_object(path("bc")), i64(-2));
  EXPECT_EQ(
      get_error<eval_scope_lookup_error>(ctx.look_up_object(path("ac")))
          .property_name(),
      "ac");

  // Rebinding fails, reports the name and keeps the existing binding.
  auto rebound = ctx.bind_local("ab", w::i64(100));
  ASSERT_FALSE(rebound.has_value());
  EXPECT_EQ(rebound.error().name(), "ab");
  EXPECT_EQ(**ctx.look_up_object(path("ab")), i64(5));

  // Copies have independent locals.
  eval_context copy = ctx;
  copy.bind_local("added", w::i64(7)).value();
  EXPECT_EQ(**copy.look_up_object(path("added")), i64(7));
  EXPECT_EQ(**copy.look_up_object(path("abd")), i64(9));
  EXPECT_TRUE(ctx.bind_local("added", w::i64(8)).has_value());
  EXPECT_EQ(**ctx.look_up_object(path("added")), i64(8));

  ctx.pop_scope();
  EXPECT_EQ(**ctx.look_up_object(path("b")), i64(-1));
  EXPECT_EQ(**copy.look_up_object(path("b")), i64(3));
}

TEST_F(EvalContextTest, binding_names_survive_context_copy) {
  auto copy = [&] {
    auto ctx = eval_context::with_root_scope(diags(), w::null);
    ctx.bind_local(std::string("short"), w::i64(5)).value();
    ctx.bind_local(std::string(80, 'x'), w::i64(80)).value();
    return eval_context(ctx);
  }();
  EXPECT_EQ(copy.look_up_value(path("short")).value(), w::i64(5));
  EXPECT_EQ(copy.look_up_value(path(std::string(80, 'x'))).value(), w::i64(80));
}

TEST_F(EvalContextTest, look_up_for_render_resets_error_and_null_scope_trace) {
  auto root = w::map({{"present", w::i64(11)}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  ctx.push_scope(w::null);
  std::optional<eval_context::lookup_error> error;
  EXPECT_EQ(ctx.look_up_for_render(path("absent"), error), w::null);
  ASSERT_TRUE(error.has_value());
  const auto& scope_err = std::get<eval_scope_lookup_error>(*error);
  ASSERT_EQ(scope_err.searched_scopes().size(), 3u);
  EXPECT_EQ(scope_err.searched_scopes()[0], w::null);
  EXPECT_EQ(scope_err.searched_scopes()[1], root);
  EXPECT_EQ(ctx.look_up_for_render(path("present"), error), w::i64(11));
  EXPECT_FALSE(error.has_value());
}

TEST_F(EvalContextTest, descriptor_inline_cache_polymorphic_and_lazy) {
  struct Tag {
    int v = 0;
  } tag;
  const auto lookup_val = path("v");
  const auto lookup_missing = path("absent");
  std::vector<prototype<>::ptr> protos;
  protos.reserve(6);
  for (int i = 0; i < 6; ++i) {
    protos.push_back(prototype<>::from({{"v", w::i64(i * 10)}}));
  }
  for (int round = 0; round < 3; ++round) {
    for (int i = 0; i < 6; ++i) {
      auto ctx = eval_context::with_root_scope(
          diags(), w::native_handle(manage_as_static(tag), protos[i]));
      EXPECT_EQ(ctx.look_up_value(lookup_val).value(), w::i64(i * 10));
      EXPECT_FALSE(ctx.look_up_value(lookup_missing).has_value());
    }
  }

  prototype_database db1;
  auto lazy_handle = w::native_handle(manage_as_static(tag), db1.of<Tag>());
  db1.define<Tag>(std::make_shared<basic_prototype<Tag>>(
      prototype<>::descriptors_map{{"v", w::i64(77)}}, nullptr, "Tag"));
  for (int i = 0; i < 2; ++i) {
    auto ctx = eval_context::with_root_scope(diags(), lazy_handle);
    EXPECT_EQ(ctx.look_up_value(lookup_val).value(), w::i64(77));
    auto created =
        eval_context::with_root_scope(diags(), object(db1.create<Tag>(tag)));
    EXPECT_EQ(created.look_up_value(lookup_val).value(), w::i64(77));
  }
  prototype_database db2;
  db2.define<Tag>(std::make_shared<basic_prototype<Tag>>(
      prototype<>::descriptors_map{{"v", w::i64(99)}}, nullptr, "Tag"));
  auto ctx2 =
      eval_context::with_root_scope(diags(), object(db2.create<Tag>(tag)));
  EXPECT_EQ(ctx2.look_up_value(lookup_val).value(), w::i64(99));
  EXPECT_THROW(db2.of<const Tag>(), std::runtime_error);
}

TEST_F(EvalContextTest, descriptor_cache_reset_on_assignment) {
  struct Tag {
  } tag;
  const auto proto = prototype<>::from({{"x", w::i64(1)}, {"y", w::i64(2)}});
  auto ctx = eval_context::with_root_scope(
      diags(), w::native_handle(manage_as_static(tag), proto));
  auto lookup = path("x");
  auto& component =
      std::get<std::vector<ast::variable_component>>(lookup.chain).front();
  EXPECT_EQ(ctx.look_up_value(lookup).value(), w::i64(1));

  component = make_variable_component_from_string("y");
  EXPECT_EQ(ctx.look_up_value(lookup).value(), w::i64(2));

  const auto x = make_variable_component_from_string("x");
  component = x;
  EXPECT_EQ(ctx.look_up_value(lookup).value(), w::i64(1));
}

TEST_F(EvalContextTest, look_up_object_for_render_and_short_name_boundaries) {
  object proxied(manage_owned<object>(w::i64(42)));
  ASSERT_NE(proxied.try_get<i64>(), nullptr);
  EXPECT_EQ(*proxied.try_get<i64>(), 42);
  EXPECT_EQ(proxied.try_get<string>(), nullptr);

  auto child = w::map({{"leaf", w::i64(42)}});
  auto root = w::map({{"child", child}, {"one", w::i64(1)}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  ctx.push_scope(w::null);
  for (int len : {1, 2, 3, 4, 5, 7, 8, 9, 16}) {
    std::string key(std::size_t(len), 'k');
    ctx.bind_local(key, w::i64(len)).value();
    std::string miss_head = key;
    miss_head.front() = 'j';
    std::string miss_tail = key;
    miss_tail.back() = 'z';
    EXPECT_EQ(ctx.look_up_value(path(key)).value(), w::i64(len));
    EXPECT_FALSE(ctx.look_up_value(path(miss_head)).has_value());
    EXPECT_FALSE(ctx.look_up_value(path(miss_tail)).has_value());
  }
  ctx.bind_local("loc", child).value();
  std::optional<eval_context::lookup_error> error;
  EXPECT_EQ(ctx.look_up_for_render(path("loc", "leaf"), error), w::i64(42));
  EXPECT_FALSE(error.has_value());
  EXPECT_EQ(ctx.look_up_for_render(path("loc", "absent"), error), w::null);
  EXPECT_TRUE(error.has_value());
  EXPECT_EQ(ctx.look_up_for_render(path("one"), error), w::i64(1));
  EXPECT_FALSE(error.has_value());

  EXPECT_EQ(*ctx.look_up_object_for_render(path("absent"), error), w::null);
  EXPECT_TRUE(error.has_value());
  auto obj = ctx.look_up_object_for_render(path("child", "leaf"), error);
  EXPECT_FALSE(error.has_value());
  EXPECT_EQ(obj.found, w::i64(42));
  EXPECT_EQ(obj.parent, child);
}

TEST_F(EvalContextTest, self_reference) {
  const std::vector<object> objects = {
      w::i64(1),
      w::f64(2.0),
      w::string("foo"),
      w::boolean(true),
      w::null,
      w::array({w::i64(1), w::f64(2.0), w::string("foo"), w::boolean(true)}),
      w::map({{"foo", w::i64(1)}, {"bar", w::f64(2.0)}}),
      w::make_map<empty_map>()};

  for (const auto& obj : objects) {
    auto ctx = eval_context::with_root_scope(diags(), obj);
    EXPECT_EQ(**ctx.look_up_object(path()), obj);
  }
}

TEST_F(EvalContextTest, custom_map_basic) {
  auto o = w::make_map<double_property_name>();
  auto ctx = eval_context::with_root_scope(diags(), o);
  EXPECT_EQ(**ctx.look_up_object(path("foo")), string("foofoo"));
  EXPECT_EQ(**ctx.look_up_object(path("bar")), string("barbar"));
}

TEST_F(EvalContextTest, custom_map_delegator) {
  map::ptr doubler_ref = std::make_shared<double_property_name>();

  object doubler = w::map(doubler_ref);
  object delegator = w::make_map<delegate_to>(doubler);

  auto ctx = eval_context::with_root_scope(diags(), delegator);
  EXPECT_EQ(**ctx.look_up_object(path("foo")), doubler);
  EXPECT_EQ(**ctx.look_up_object(path("foo", "bar")), string("barbar"));

  ctx.push_scope(delegator);
  EXPECT_EQ(**ctx.look_up_object(path("foo")), doubler);
  EXPECT_EQ(**ctx.look_up_object(path("foo", "bar")), string("barbar"));

  ctx.push_scope(doubler);
  EXPECT_EQ(**ctx.look_up_object(path("foo")), "foofoo");
}

TEST_F(EvalContextTest, value_lookup_matches_full_lookup) {
  auto child = w::map({{"leaf", w::string("a sufficiently long string")}});
  auto root = w::map({{"x", w::i64(42)}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  ctx.push_scope(w::map());
  ctx.bind_local("x", w::map({{"child", child}})).value();
  auto check = [&](const ast::variable_lookup& name) {
    auto value = ctx.look_up_value(name);
    auto full = ctx.look_up_object(name);
    ASSERT_TRUE(value.has_value());
    ASSERT_TRUE(full.has_value());
    EXPECT_EQ(*value, full->found);
  };
  check(path());
  check(path("x"));
  check(path("x", "child", "leaf"));
  auto full = ctx.look_up_object(path("x", "child", "leaf"));
  ASSERT_TRUE(full.has_value());
  EXPECT_EQ(full->parent, child);
  auto local = ctx.look_up_value(path("x")).value();
  auto err = get_error<eval_property_lookup_error>(
      ctx.look_up_value(path("x", "missing")));
  EXPECT_EQ(err.missing_from(), local);
  EXPECT_EQ(ctx.look_up_value(path("x")).value(), local);
  check(path("x", "child", "leaf"));
  ctx.pop_scope();
  EXPECT_EQ(ctx.look_up_value(path("x")).value(), w::i64(42));
}

TEST_F(EvalContextTest, value_lookup_matches_full_lookup_errors) {
  auto root = w::map({{"x", w::map({{"child", w::map()}})}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  ctx.push_scope(w::map());
  auto missing = path("unknown", "leaf");
  auto scope = get_error<eval_scope_lookup_error>(ctx.look_up_value(missing));
  auto full = get_error<eval_scope_lookup_error>(ctx.look_up_object(missing));
  EXPECT_EQ(scope.property_name(), full.property_name());
  EXPECT_EQ(scope.searched_scopes(), full.searched_scopes());
  EXPECT_EQ(scope.cause(), full.cause());

  auto name = path("x", "child", "unknown");
  auto err = get_error<eval_property_lookup_error>(ctx.look_up_value(name));
  auto ref = get_error<eval_property_lookup_error>(ctx.look_up_object(name));
  EXPECT_EQ(err.property_name(), ref.property_name());
  EXPECT_EQ(err.success_path(), ref.success_path());
  EXPECT_EQ(err.missing_from(), ref.missing_from());
  EXPECT_EQ(err.cause(), ref.cause());
}

TEST_F(EvalContextTest, value_lookup_preserves_throwing_getter_receiver) {
  struct Getter : native_function {
    object invoke(context ctx) override {
      EXPECT_TRUE(ctx.self().is_native_handle());
      throw eval_error("getter failed");
    }
  };
  struct Box {
  } box;
  auto proto = prototype<>::from(
      {{"fail", prototype<>::property(std::make_shared<Getter>())}});
  auto receiver = w::native_handle(manage_as_static(box), proto);
  auto root = w::map({{"x", w::map({{"box", receiver}})}});
  auto ctx = eval_context::with_root_scope(diags(), root);
  auto name = path("x", "box", "fail");
  auto err = get_error<eval_property_lookup_error>(ctx.look_up_value(name));
  auto ref = get_error<eval_property_lookup_error>(ctx.look_up_object(name));
  EXPECT_EQ(err.missing_from(), receiver);
  EXPECT_EQ(err.missing_from(), ref.missing_from());
  EXPECT_EQ(err.success_path(), ref.success_path());
  EXPECT_EQ(err.property_name(), ref.property_name());
  EXPECT_EQ(err.cause(), "getter failed");
  EXPECT_EQ(err.cause(), ref.cause());
}

TEST_F(EvalContextTest, custom_map_lookup_throws) {
  class throws_on_lookup : public map {
   public:
    std::optional<object> lookup_property(std::string_view) const override {
      throw eval_error{"I always throw!"};
    }
  };
  object thrower = w::make_map<throws_on_lookup>();

  {
    auto ctx = eval_context::with_root_scope(diags(), thrower);
    auto name = path("will-throw");
    auto err = get_error<eval_scope_lookup_error>(ctx.look_up_object(name));
    EXPECT_EQ(err.property_name(), "will-throw");
    EXPECT_EQ(err.cause(), "I always throw!");
    auto value = get_error<eval_scope_lookup_error>(ctx.look_up_value(name));
    EXPECT_EQ(value.property_name(), err.property_name());
    EXPECT_EQ(value.searched_scopes(), err.searched_scopes());
    EXPECT_EQ(value.cause(), err.cause());
  }

  {
    auto ctx =
        eval_context::with_root_scope(diags(), w::map({{"foo", thrower}}));
    auto name = path("foo", "will-throw");
    auto err = get_error<eval_property_lookup_error>(ctx.look_up_object(name));
    EXPECT_EQ(err.missing_from(), thrower);
    EXPECT_EQ(err.property_name(), "will-throw");
    EXPECT_EQ(err.success_path(), std::vector<std::string>{"foo"});
    EXPECT_EQ(err.cause(), "I always throw!");
    auto value = get_error<eval_property_lookup_error>(ctx.look_up_value(name));
    EXPECT_EQ(value.property_name(), err.property_name());
    EXPECT_EQ(value.success_path(), err.success_path());
    EXPECT_EQ(value.missing_from(), err.missing_from());
    EXPECT_EQ(value.cause(), err.cause());
  }
}

TEST_F(EvalContextTest, globals) {
  map::raw globals{{"global", w::i64(1)}};
  object root;

  auto ctx = eval_context::with_root_scope(diags(), root, globals);
  EXPECT_EQ(**ctx.look_up_object(path("global")), i64(1));

  object shadowing = w::map({{"global", w::i64(2)}});
  ctx.push_scope(shadowing);
  EXPECT_EQ(**ctx.look_up_object(path("global")), i64(2));

  ctx.pop_scope();
  EXPECT_EQ(**ctx.look_up_object(path("global")), i64(1));
}

} // namespace whisker

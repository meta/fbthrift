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

#include <thrift/compiler/whisker/dsl.h>
#include <thrift/compiler/whisker/source_location.h>

#include <memory>
#include <string>
#include <type_traits>

namespace whisker::dsl {

template <fixed_string Q, typename... Cases>
using make_poly = make_polymorphic_native_handle<Q, Cases...>;
template <fixed_string Q, typename... Cases>
using poly = polymorphic_native_handle<Q, Cases...>;

TEST(DslTest, make_polymorphic_native_handle) {
  struct t_A {
    virtual ~t_A() = default;
  };
  struct t_B : t_A {};
  struct t_B2 : t_B {};
  struct t_C : t_A {};
  struct t_C2 : t_C {};

  using C2 = make_poly<"C2", t_C2>;
  using C = make_poly<"C", t_C, C2>;
  using B2 = make_poly<"B2", t_B2>;
  using B = make_poly<"B", t_B, B2>;
  using A = make_poly<"A", t_A, B, C>;

  EXPECT_TRUE((std::is_same_v<C2, poly<"C2", t_C2>>));
  EXPECT_TRUE((std::is_same_v<C, poly<"C", t_C, t_C2>>));
  EXPECT_TRUE((std::is_same_v<B2, poly<"B2", t_B2>>));
  EXPECT_TRUE((std::is_same_v<B, poly<"B", t_B, t_B2>>));
  EXPECT_TRUE((std::is_same_v<A, poly<"A", t_A, t_B, t_B2, t_C, t_C2>>));
}

TEST(DslTest, try_polymorphic_handle) {
  struct Base {
    virtual ~Base() = default;
  };
  struct First : Base {};
  struct Middle : Base {};
  struct Last : Base {};
  struct Other : Base {};
  using Handle = poly<"base", Base, First, Middle, Last>;
  auto check = [](const auto& value, bool matches) {
    auto handle = native_handle<>(manage_as_static(value));
    for (int i = 0; i < 2; ++i) {
      auto converted = Handle::try_as(handle);
      ASSERT_EQ(converted.has_value(), matches);
      if (matches) {
        EXPECT_EQ(converted->ptr().get(), static_cast<const Base*>(&value));
      }
    }
  };
  check(Base{}, true);
  check(First{}, true);
  check(Middle{}, true);
  check(Last{}, true);
  check(Other{}, false);
}

TEST(DslTest, make_named_non_polymorphic_native_handle) {
  struct t_struct {};

  using handle = whisker::dsl::named_native_handle<"foo", t_struct>;
  EXPECT_TRUE((std::is_same_v<t_struct, handle::element_type>));

  prototype_builder<handle> proto_builder;

  // This tests named_native_handle gets successfully converted to native_handle
  // for self argument resolution, by ensuring the "property" template is
  // instantiated and compiles.
  proto_builder.property(
      "prop", [](const t_struct&) { return whisker::null(); });

  std::shared_ptr<const prototype<t_struct>> proto =
      std::move(proto_builder).make();

  EXPECT_EQ("foo", proto->name());
  EXPECT_NE(nullptr, proto->find_descriptor("", "prop"));
  EXPECT_NE(nullptr, proto->find_descriptor("foo", "prop"));
  EXPECT_EQ(nullptr, proto->find_descriptor("bar", "prop"));
}

TEST(DslTest, test_alias_inheritance) {
  struct t_Base {
    virtual ~t_Base() = default;
  };
  struct t_Child : public t_Base {
    ~t_Child() override;
  };

  using h_Child = make_poly<"child", t_Child>;
  using h_Base = make_poly<"base", t_Base, h_Child>;

  EXPECT_TRUE((std::is_same_v<h_Child, poly<"child", t_Child>>));
  EXPECT_TRUE((std::is_same_v<h_Base, poly<"base", t_Base, t_Child>>));

  prototype_builder<h_Base> proto_builder_base;
  std::shared_ptr<const prototype<t_Base>> proto_base =
      std::move(proto_builder_base).make();

  EXPECT_EQ("base", proto_base->name()) << "Base should take its handle's name";

  prototype_builder<h_Child> proto_builder_child =
      prototype_builder<h_Child>::extends(proto_base);
  std::shared_ptr<const prototype<t_Child>> proto_child =
      std::move(proto_builder_child).make();

  EXPECT_EQ("child", proto_child->name())
      << "Extending a parent type should use the child handle's name";

  prototype_builder<h_Child> proto_builder_child_extension =
      prototype_builder<h_Child>::extends(proto_child);
  std::shared_ptr<const prototype<t_Child>> proto_child_extension =
      std::move(proto_builder_child_extension).make();

  EXPECT_EQ("child", proto_child_extension->name())
      << "Extending the same type should inherit its name";
}

TEST(DslTest, borrowed_property_does_not_copy_self) {
  struct Box {};
  struct Wrong {
  } wrong;
  source_manager sm;
  auto diags = diagnostics_engine::ignore_all(sm);
  auto check = [&]<typename Handle>() {
    auto box = std::make_shared<const Box>();
    prototype_builder<Handle> def;
    def.property("owners", [&](const Box&) -> i64 { return box.use_count(); });
    auto proto = std::move(def).make();
    auto fn =
        std::get<prototype<>::property>(*proto->find_descriptor("", "owners"))
            .function;
    auto self = whisker::make::native_handle(box, proto);
    auto before = box.use_count();
    EXPECT_EQ(fn->invoke_property({}, diags, self).as_i64(), before);
    EXPECT_GT(fn->invoke({{}, diags, self, {}, {}}).as_i64(), before);
    auto bad = whisker::make::native_handle(manage_as_static(wrong), proto);
    EXPECT_THROW(fn->invoke_property({}, diags, bad), eval_error);
  };
  check.template operator()<native_handle<Box>>();
  check.template operator()<named_native_handle<"box", Box>>();
}

TEST(DslTest, borrowed_property_and_context_fallback) {
  struct left {
    virtual ~left() = default;
  };
  struct base {
    virtual ~base() = default;
    i64 i = 37;
  };
  struct derived : left, base {};
  source_manager sm;
  auto diags = diagnostics_engine::ignore_all(sm);
  auto derived_ptr = std::make_shared<const derived>();
  prototype_builder<poly<"base", base, derived>> def;
  def.property("i", [](const base& b) { return b.i; });
  def.property(
      "owners", [&](const base&) -> i64 { return derived_ptr.use_count(); });
  def.property("flag", [](const base& b) -> boolean { return b.i == 37; });
  def.property("empty", [](const base&) -> null { return {}; });
  def.property(
      "obj", [](const base& b) -> object { return whisker::make::i64(b.i); });
  auto proto = std::move(def).make();
  auto fn = std::get<prototype<>::property>(*proto->find_descriptor("", "i"))
                .function;
  auto fn_owners =
      std::get<prototype<>::property>(*proto->find_descriptor("", "owners"))
          .function;
  auto fn_flag =
      std::get<prototype<>::property>(*proto->find_descriptor("", "flag"))
          .function;
  auto fn_empty =
      std::get<prototype<>::property>(*proto->find_descriptor("", "empty"))
          .function;
  auto fn_obj =
      std::get<prototype<>::property>(*proto->find_descriptor("", "obj"))
          .function;
  auto self = whisker::make::native_handle(derived_ptr, proto);
  auto before = derived_ptr.use_count();
  EXPECT_EQ(fn_owners->invoke_property({}, diags, self).as_i64(), before);
  EXPECT_GT(fn_owners->invoke({{}, diags, self, {}, {}}).as_i64(), before);
  EXPECT_EQ(fn->invoke_property({}, diags, self), whisker::make::i64(37));
  EXPECT_EQ(fn->invoke({{}, diags, self, {}, {}}), whisker::make::i64(37));
  EXPECT_EQ(
      fn_flag->invoke_property({}, diags, self), whisker::make::true_value);
  EXPECT_EQ(fn_empty->invoke_property({}, diags, self), whisker::make::null);
  EXPECT_EQ(fn_obj->invoke_property({}, diags, self), whisker::make::i64(37));
  const auto failure = [&](bool direct) -> std::string {
    try {
      if (direct) {
        fn->invoke_property({}, diags, whisker::make::null);
      } else {
        fn->invoke({{}, diags, whisker::make::null, {}, {}});
      }
    } catch (const eval_error& e) {
      return e.what();
    }
    return {};
  };
  EXPECT_FALSE(failure(true).empty());
  EXPECT_EQ(failure(true), failure(false));
  struct unlisted : base {
  } other;
  auto bad = whisker::make::native_handle(manage_as_static(other), proto);
  EXPECT_THROW(fn->invoke_property({}, diags, bad), eval_error);
  auto fallback = make_function([&](function::context ctx) -> object {
    EXPECT_EQ(&ctx.raw().diagnostics(), &diags);
    EXPECT_EQ(ctx.arity(), 0u);
    EXPECT_TRUE(ctx.raw().named_arguments().empty());
    return ctx.raw().self();
  });
  EXPECT_EQ(fallback->invoke_property({}, diags, self), self);
}

TEST(DslTest, make_function_invoke_paths) {
  source_manager src_manager;
  auto diags = diagnostics_engine::ignore_all(src_manager);
  const auto raw = [&](native_function::named_arguments_t named = {}) {
    native_function::positional_arguments_t positional;
    positional.push_back(whisker::make::i64(2));
    return native_function::context{
        source_range{},
        diags,
        whisker::make::string("self"),
        std::move(positional),
        std::move(named)};
  };
  // Calls through the type-erased native_function interface and through
  // dsl::function::invoke(context), which subclasses may call directly.
  const auto both = [&](const function::ptr& f,
                        native_function::named_arguments_t named = {}) {
    object via_native = f->invoke(raw(named));
    object via_dsl = dynamic_cast<function&>(*f).invoke(
        function::context{raw(std::move(named))});
    EXPECT_EQ(via_native, via_dsl);
    return via_native;
  };

  auto returns_object = make_function("o", [](function::context ctx) -> object {
    return whisker::make::string(
        ctx.raw().self().as_string() + std::to_string(ctx.argument<i64>(0)) +
        std::to_string(ctx.raw().named_arguments().size()));
  });
  EXPECT_EQ(both(returns_object), whisker::make::string("self20"));
  auto named =
      native_function::named_arguments_t{{"k", whisker::make::true_value}};
  EXPECT_EQ(both(returns_object, named), whisker::make::string("self21"));

  auto returns_named = make_function("n", [](function::context ctx) -> boolean {
    return ctx.named_argument<boolean>("k", function::context::optional)
        .value_or(false);
  });
  EXPECT_EQ(both(returns_named), whisker::make::false_value);
  EXPECT_EQ(both(returns_named, named), whisker::make::true_value);

  auto returns_null = make_function("z", [](function::context ctx) -> null {
    ctx.declare_arity(1);
    return {};
  });
  EXPECT_EQ(both(returns_null), whisker::make::null);

  auto returns_i64 = make_function("i", [](function::context ctx) -> i64 {
    return ctx.argument<i64>(0) + 1;
  });
  EXPECT_EQ(both(returns_i64), whisker::make::i64(3));

  auto returns_string = make_function("s", [](function::context ctx) -> string {
    return ctx.raw().self().as_string();
  });
  EXPECT_EQ(both(returns_string), whisker::make::string("self"));
  EXPECT_EQ(returns_string->describe_type(), "<function s>");

  auto throws = make_function([](function::context ctx) -> boolean {
    ctx.declare_arity(0);
    return true;
  });
  EXPECT_THROW(throws->invoke(raw()), eval_error);
  EXPECT_THROW(
      dynamic_cast<function&>(*throws).invoke(function::context{raw()}),
      eval_error);
  EXPECT_EQ(throws->describe_type(), "<function>");
}

} // namespace whisker::dsl

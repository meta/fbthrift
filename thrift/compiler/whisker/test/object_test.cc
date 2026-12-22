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
#include <thrift/compiler/whisker/object.h>

#include <vector>

namespace w = whisker::make;

namespace whisker {

TEST(ObjectTest, empty) {
  object o;
  EXPECT_TRUE(o.is_null());
  EXPECT_EQ(o, w::null);
  EXPECT_EQ(w::null, o);
  EXPECT_EQ(o, object());
  EXPECT_EQ(object(), o);
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, i64) {
  std::vector<object> objects = {
      w::i64(1),
      w::i64(0L),
      w::i64(short(-1)),
      w::i64(std::int32_t(4)),
      w::i64(std::int8_t(5)),
  };
  for (auto& o : objects) {
    EXPECT_TRUE(o.is_i64());
    EXPECT_FALSE(o.is_f64());
    EXPECT_EQ(o, o);
  }
  EXPECT_EQ(objects.front(), w::i64(1));
  EXPECT_EQ(i64(1), objects.front());
  EXPECT_NE(objects.front(), w::i64(2));
  EXPECT_NE(objects.front(), w::f64(2.));
}

TEST(ObjectTest, f64) {
  object o = w::f64(2.);
  EXPECT_TRUE(o.is_f64());
  EXPECT_FALSE(o.is_string());
  EXPECT_EQ(o, 2.);
  EXPECT_EQ(2., o);
  EXPECT_NE(o, 3.);
  EXPECT_NE(o, std::string("bar"));
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, string) {
  object o = w::string("foo");
  EXPECT_TRUE(o.is_string());
  EXPECT_FALSE(o.is_boolean());
  EXPECT_EQ(o, std::string("foo"));
  EXPECT_EQ(std::string("foo"), o);
  EXPECT_NE(o, std::string("bar"));
  EXPECT_NE(o, true);
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, boolean) {
  object o = w::boolean(true);
  EXPECT_TRUE(o.is_boolean());
  EXPECT_FALSE(o.is_null());
  EXPECT_EQ(o, true);
  EXPECT_EQ(true, o);
  EXPECT_NE(o, false);
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, null) {
  object o = null();
  EXPECT_TRUE(o.is_null());
  EXPECT_FALSE(o.is_array());
  EXPECT_EQ(o, null());
  EXPECT_EQ(null(), o);
  EXPECT_NE(o, array::of({}));
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, array) {
  object o =
      w::array({w::i64(1), w::array({w::string("foo")}), w::boolean(true)});
  EXPECT_TRUE(o.is_array());
  EXPECT_FALSE(o.is_map());
  EXPECT_EQ(
      o, w::array({w::i64(1), w::array({w::string("foo")}), w::boolean(true)}));
  EXPECT_EQ(
      w::array({w::i64(1), w::array({w::string("foo")}), w::boolean(true)}), o);
  EXPECT_NE(o, w::array({w::string("foo"), w::i64(1), w::boolean(true)}));
  EXPECT_NE(o, w::array({w::i64(0), w::string("foo"), w::boolean(true)}));
  EXPECT_NE(o, map::of({}));
  EXPECT_NE(o, array::ptr());
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, map) {
  object o = w::map(
      {{"foo", w::i64(1)},
       {"bar", w::array({w::string("foo"), w::boolean(true)})}});
  EXPECT_TRUE(o.is_map());
  EXPECT_FALSE(o.is_array());
  EXPECT_EQ(
      o,
      w::map(
          {{"foo", w::i64(1)},
           {"bar", w::array({w::string("foo"), w::boolean(true)})}}));
  EXPECT_NE(
      o,
      w::map(
          {{"foo-bar", w::i64(1)},
           {"bar", w::array({w::string("foo"), w::boolean(true)})}}));
  EXPECT_NE(o, map::ptr());
  EXPECT_EQ(o, o);
}

TEST(ObjectTest, map_array_equality) {
  struct always_zero_map : map {
    explicit always_zero_map(std::set<std::string> keys)
        : keys_(std::move(keys)) {}

    std::optional<object> lookup_property(std::string_view) const override {
      return w::i64(0);
    }

    std::optional<std::set<std::string>> keys() const override { return keys_; }

    void print_to(
        tree_printer::scope& scope,
        const object_print_options& options) const override {
      default_print_to("always_zero_map", keys_, scope, options);
    }

   private:
    std::set<std::string> keys_;
  };

  struct always_zero_array : array {
    explicit always_zero_array(std::size_t sz) : size_(sz) {}

    std::size_t size() const override { return size_; }

    object at(std::size_t) const override { return w::i64(0); }

    void print_to(
        tree_printer::scope& scope,
        const object_print_options& options) const override {
      default_print_to("always_zero_array", scope, options);
    }

   private:
    std::size_t size_;
  };

  map::ptr m1 = std::make_shared<always_zero_map>(std::set<std::string>{"foo"});
  map::ptr m2 = std::make_shared<always_zero_map>(std::set<std::string>{"foo"});
  map::ptr m3 =
      std::make_shared<always_zero_map>(std::set<std::string>{"foo", "bar"});
  map::ptr raw_m3 = map::of({{"foo", w::i64(0)}, {"bar", w::i64(0)}});

  object o1{m1};
  EXPECT_TRUE(o1.is_map());
  EXPECT_FALSE(o1.is_i64());
  EXPECT_EQ(o1, m1);
  EXPECT_EQ(m1, o1);
  EXPECT_EQ(o1, m2);
  EXPECT_EQ(m2, o1);
  EXPECT_NE(o1, m3);
  EXPECT_NE(m3, o1);
  EXPECT_NE(o1, raw_m3);
  EXPECT_EQ(raw_m3, object{m3});
  EXPECT_EQ(object{m3}, raw_m3);

  array::ptr a1 = std::make_shared<always_zero_array>(2);
  array::ptr a2 = std::make_shared<always_zero_array>(2);
  array::ptr a3 = std::make_shared<always_zero_array>(3);
  array::ptr raw_a3 = array::of({w::i64(0), w::i64(0), w::i64(0)});

  object o2{a1};
  EXPECT_TRUE(o2.is_array());
  EXPECT_FALSE(o2.is_i64());
  EXPECT_EQ(o2, a1);
  EXPECT_EQ(a1, o2);
  EXPECT_EQ(o2, a2);
  EXPECT_EQ(a2, o2);
  EXPECT_NE(o2, a3);
  EXPECT_NE(a3, o2);
  EXPECT_NE(o2, raw_a3);
  EXPECT_EQ(raw_a3, object{a3});
  EXPECT_EQ(object{a3}, raw_a3);

  EXPECT_EQ(o1, o1);
  EXPECT_EQ(o2, o2);

  EXPECT_NE(o1, map::ptr());
  EXPECT_NE(map::ptr(), o1);
  EXPECT_NE(o2, array::ptr());
  EXPECT_NE(array::ptr(), o2);
}

TEST(ObjectTest, prototype_find_descriptor) {
  auto parent = prototype<>::from(
      {{"parent_prop", w::true_value}, {"overridden", w::string("base")}},
      nullptr,
      "parent");
  auto child = prototype<>::from(
      {{"child_prop", w::true_value}, {"overridden", w::string("inherited")}},
      parent,
      "child");

  // Unwrap a descriptor to a fixed value, or w::null
  const auto unwrap_descriptor =
      [](const prototype<>::descriptor* descriptor) -> object {
    return descriptor == nullptr
        ? w::null
        : detail::variant_match(
              *descriptor,
              [](const prototype<>::fixed_object& fixed) -> object {
                return fixed.value;
              },
              [](const auto&) -> object { return w::null; });
  };

  // Parent
  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(parent->find_descriptor("", "parent_prop")))
      << "parent_prop should be accessible with no name qualifier";
  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(parent->find_descriptor("parent", "parent_prop")))
      << "parent_prop should be accessible with parent's name qualifier";

  EXPECT_EQ(
      w::string("base"),
      unwrap_descriptor(parent->find_descriptor("", "overridden")))
      << "overridden should be accessible with no name qualifier";
  EXPECT_EQ(
      w::string("base"),
      unwrap_descriptor(parent->find_descriptor("parent", "overridden")))
      << "overridden should be accessible with parent's name qualifier";

  EXPECT_EQ(
      w::null, unwrap_descriptor(parent->find_descriptor("", "child_prop")))
      << "Non-existent property child_prop should not be accessible on parent";
  EXPECT_EQ(
      w::null,
      unwrap_descriptor(parent->find_descriptor("child", "parent_prop")))
      << "Child's name qualifier should not be accessible directly on parent";

  // Child
  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(child->find_descriptor("", "parent_prop")))
      << "parent_prop should be accessible on child without name qualifier";
  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(child->find_descriptor("child", "parent_prop")))
      << "parent_prop should be accessible with child's name qualifier";
  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(child->find_descriptor("parent", "parent_prop")))
      << "parent_prop should be accessible with parent's name qualifier";

  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(child->find_descriptor("", "child_prop")))
      << "child_prop should be accessible on child";
  EXPECT_EQ(
      w::true_value,
      unwrap_descriptor(child->find_descriptor("child", "child_prop")))
      << "child_prop should be accessible with child's name qualifier";

  EXPECT_EQ(w::null, unwrap_descriptor(child->find_descriptor("", "bar")))
      << "Non-existent property bar should return a null descriptor";

  // By using "parent" as a name qualifier, child is being up-cast to parent, so
  // "child_prop" is not accessible
  EXPECT_EQ(
      w::null,
      unwrap_descriptor(child->find_descriptor("parent", "child_prop")))
      << "child_prop should not be accessible with parent name qualifier";

  EXPECT_EQ(
      w::string("inherited"),
      unwrap_descriptor(child->find_descriptor("", "overridden")))
      << "overridden with no name qualifier should return the child's value";
  EXPECT_EQ(
      w::string("inherited"),
      unwrap_descriptor(child->find_descriptor("child", "overridden")))
      << "overridden with child's name qualifier should return the child's value";
  EXPECT_EQ(
      w::string("base"),
      unwrap_descriptor(child->find_descriptor("parent", "overridden")))
      << "overridden with parent's name qualifier should return the parent's value";
}

TEST(ObjectTest, prototype_hash_boundaries_and_collisions) {
  prototype<>::descriptors_map descriptors;
  std::vector<std::string> keys;
  for (int n = 1; n <= 25; ++n) {
    keys.emplace_back(n, 'a');
  }
  // For 30 entries (64 slots) under detail::hash_name in object.cc, these
  // short keys hash to slot 63 and wrap around.
  for (auto name : {"p80", "p96", "p136", "p165", "p205", "p305"}) {
    keys.emplace_back(name);
  }
  ASSERT_EQ(keys.size(), 31u);
  for (std::size_t i = 0; i < 30; ++i) {
    descriptors.emplace(keys[i], w::i64(i64(i)));
  }
  auto proto = prototype<>::from(std::move(descriptors));
  for (std::size_t i = 0; i < 30; ++i) {
    auto* d = proto->find_descriptor("", keys[i]);
    ASSERT_NE(d, nullptr);
    EXPECT_EQ(std::get<prototype<>::fixed_object>(*d).value, w::i64(i64(i)));
    EXPECT_EQ(
        proto->find_descriptor("", std::string(keys[i].size(), 'b')), nullptr);
  }
  EXPECT_EQ(proto->find_descriptor("", keys.back()), nullptr);
}

TEST(ObjectTest, prototype_find_descriptor_flattened_chain) {
  auto grandparent = prototype<>::from(
      {{"a", w::i64(1)},
       {"ab", w::i64(2)},
       {"abc", w::i64(3)},
       {"xyz", w::i64(4)},
       {"", w::i64(5)}},
      nullptr,
      "grandparent");
  auto parent = prototype<>::from(
      {{"ab", w::i64(20)}, {"abd", w::i64(21)}}, grandparent, "parent");
  auto child = prototype<>::from(
      {{"abc", w::i64(300)}, {"b", w::i64(301)}}, parent, "child");

  // Repeated lookups use the same descriptors as the prototype that defines
  // each name.
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(
        child->find_descriptor("", "a"), grandparent->find_descriptor("", "a"));
    EXPECT_EQ(
        child->find_descriptor("", "ab"), parent->find_descriptor("", "ab"));
    EXPECT_NE(
        child->find_descriptor("", "ab"),
        grandparent->find_descriptor("", "ab"));
    EXPECT_EQ(
        child->find_descriptor("", "abd"), parent->find_descriptor("", "abd"));
    EXPECT_EQ(
        child->find_descriptor("", "abc"),
        child->find_descriptor("child", "abc"));
    EXPECT_NE(
        child->find_descriptor("", "abc"),
        grandparent->find_descriptor("", "abc"));
    EXPECT_EQ(
        child->find_descriptor("", "xyz"),
        grandparent->find_descriptor("", "xyz"));
    EXPECT_EQ(
        child->find_descriptor("", ""), grandparent->find_descriptor("", ""));
    EXPECT_NE(child->find_descriptor("", ""), nullptr);
    EXPECT_EQ(child->find_descriptor("", "abe"), nullptr);
    EXPECT_EQ(child->find_descriptor("", "xy"), nullptr);
    EXPECT_EQ(child->find_descriptor("", "abcd"), nullptr);
    // Qualified lookups are unchanged.
    EXPECT_EQ(
        child->find_descriptor("parent", "abc"),
        grandparent->find_descriptor("", "abc"));
    EXPECT_EQ(
        child->find_descriptor("grandparent", "ab"),
        grandparent->find_descriptor("", "ab"));
    EXPECT_EQ(child->find_descriptor("parent", "b"), nullptr);
    EXPECT_EQ(child->find_descriptor("other", "a"), nullptr);
  }
}

namespace {
// A prototype whose names are not known in advance.
class dynamic_prototype final : public prototype<> {
 public:
  const descriptor* find_descriptor(
      std::string_view, std::string_view property) const override {
    ++lookups;
    return property.starts_with("dyn_") ? &value_ : nullptr;
  }
  std::set<std::string> keys() const override { return {}; }
  const ptr& parent() const override { return parent_; }
  const std::string_view& name() const override { return name_; }

  mutable int lookups = 0;

 private:
  descriptor value_ = fixed_object(w::i64(7));
  ptr parent_;
  std::string_view name_ = "dynamic";
};
} // namespace

TEST(ObjectTest, prototype_find_descriptor_unknown_parent) {
  auto dynamic = std::make_shared<dynamic_prototype>();
  auto parent = prototype<>::from({{"p", w::i64(1)}}, dynamic, "parent");
  auto child = prototype<>::from({{"c", w::i64(2)}}, parent, "child");

  EXPECT_EQ(
      child->find_descriptor("", "c"), child->find_descriptor("child", "c"));
  EXPECT_EQ(child->find_descriptor("", "p"), parent->find_descriptor("", "p"));
  EXPECT_EQ(dynamic->lookups, 0);
  EXPECT_EQ(
      child->find_descriptor("", "dyn_a"),
      dynamic->find_descriptor("", "dyn_x"));
  EXPECT_EQ(dynamic->lookups, 2);
  EXPECT_NE(child->find_descriptor("", "dyn_b"), nullptr);
  EXPECT_EQ(child->find_descriptor("", "missing"), nullptr);
  EXPECT_EQ(dynamic->lookups, 4);
}

namespace {
struct lazy_self {};
} // namespace

TEST(ObjectTest, cyclic_lazy_parent_does_not_block_own_property) {
  prototype_database db;
  auto lazy = db.of<lazy_self>();
  db.define<lazy_self>(std::make_shared<basic_prototype<lazy_self>>(
      prototype<>::descriptors_map{{"own", w::i64(1)}}, lazy, "lazy_self"));
  EXPECT_NE(lazy->find_descriptor("", "own"), nullptr);
}

TEST(ObjectTest, prototype_find_descriptor_lazy_parent) {
  prototype_database db;
  auto child =
      prototype<>::from({{"own", w::i64(1)}}, db.of<lazy_self>(), "child");

  // The parent is not defined yet: own names resolve, inherited lookups throw.
  EXPECT_NE(child->find_descriptor("", "own"), nullptr);
  EXPECT_THROW(child->find_descriptor("", "inherited"), std::runtime_error);
  EXPECT_NE(child->find_descriptor("", "own"), nullptr);

  db.define<lazy_self>(std::make_shared<basic_prototype<lazy_self>>(
      prototype<>::descriptors_map{
          {"inherited", w::i64(2)}, {"own", w::i64(3)}},
      nullptr,
      "lazy_self"));
  const auto& defined = db.of<lazy_self>();
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(
        child->find_descriptor("", "inherited"),
        defined->find_descriptor("", "inherited"));
    EXPECT_NE(
        child->find_descriptor("", "own"), defined->find_descriptor("", "own"));
    EXPECT_EQ(child->find_descriptor("", "missing"), nullptr);
    EXPECT_EQ(
        child->find_descriptor("lazy_self", "own"),
        defined->find_descriptor("", "own"));
  }
  EXPECT_EQ(db.of<lazy_self>()->name(), "lazy_self");
}

TEST(ObjectTest, copy) {
  object o1 = w::array(
      {w::i64(1),
       w::array({w::string("foo"), w::f64(4.)}),
       w::map({{"bar", w::null}, {"baz", w::string("xyz")}})});
  object o2 = o1;

  EXPECT_EQ(
      o2,
      w::array(
          {w::i64(1),
           w::array({w::string("foo"), w::f64(4.)}),
           w::map({{"bar", w::null}, {"baz", w::string("xyz")}})}));
  EXPECT_EQ(o1, o2);

  o1 = "foo";
  EXPECT_EQ(o1, "foo");
  EXPECT_NE(o1, o2);

  o1 = o2;
  EXPECT_EQ(o2, o1);
  EXPECT_EQ(
      o2,
      w::array(
          {w::i64(1),
           w::array({w::string("foo"), w::f64(4.)}),
           w::map({{"bar", w::null}, {"baz", w::string("xyz")}})}));
}

TEST(ObjectTest, move) {
  object o1 = w::array(
      {w::i64(1),
       w::array({w::string("foo")}),
       w::map({{"bar", w::boolean(true)}, {"baz", w::string("xyz")}})});
  object o2 = std::move(o1);

  EXPECT_EQ(
      o2,
      w::array(
          {w::i64(1),
           w::array({w::string("foo")}),
           w::map({{"bar", w::boolean(true)}, {"baz", w::string("xyz")}})}));
  // @lint-ignore CLANGTIDY bugprone-use-after-move
  EXPECT_EQ(o1, null());

  // @lint-ignore CLANGTIDY bugprone-use-after-move
  o1 = std::move(o2);
  // @lint-ignore CLANGTIDY bugprone-use-after-move
  EXPECT_EQ(
      o1,
      w::array(
          {w::i64(1),
           w::array({w::string("foo")}),
           w::map({{"bar", w::boolean(true)}, {"baz", w::string("xyz")}})}));
  // @lint-ignore CLANGTIDY bugprone-use-after-move
  EXPECT_EQ(o2, null());
}

TEST(ObjectTest, swap) {
  object o1 = w::array(
      {w::i64(1),
       w::array({w::string("foo")}),
       w::map({{"bar", w::boolean(true)}, {"baz", w::string("xyz")}})});
  object o2 = w::array(
      {w::array({w::boolean(true), w::string("foo"), w::f64(4.)}),
       w::map({{"bar", w::string("xyz")}, {"baz", w::string("xyz")}})});
  EXPECT_NE(o1, o2);

  o1.swap(o2);
  EXPECT_EQ(
      o1,
      w::array(
          {w::array({w::boolean(true), w::string("foo"), w::f64(4.)}),
           w::map({{"bar", w::string("xyz")}, {"baz", w::string("xyz")}})}));
  EXPECT_EQ(
      o2,
      w::array(
          {w::i64(1),
           w::array({w::string("foo")}),
           w::map({{"bar", w::boolean(true)}, {"baz", w::string("xyz")}})}));
}

TEST(ObjectTest, assign_copy_alternatives) {
  object o;
  EXPECT_EQ(o, null());
  {
    i64 i = 1;
    o = i;
    EXPECT_EQ(i64(1), o);
  }
  {
    f64 f = 2.;
    o = f;
    EXPECT_EQ(f64(2.), o);
  }
  {
    string str = "foobar";
    o = str;
    EXPECT_EQ("foobar", o);
    EXPECT_EQ("foobar", str);
  }
  {
    boolean b = true;
    o = b;
    EXPECT_EQ(true, o);
  }
  {
    null n = null{};
    o = n;
    EXPECT_EQ(null(), o);
  }
  {
    array::ptr a = array::of({w::i64(1), w::string("2"), w::i64(3)});
    o = a;
    EXPECT_EQ(w::array({w::i64(1), w::string("2"), w::i64(3)}), o);
    EXPECT_EQ(a, w::array({w::i64(1), w::string("2"), w::i64(3)}));
  }
  {
    map::ptr m = map::of({{"foo", w::i64(3)}, {"bar", w::string("baz")}});
    o = m;
    EXPECT_EQ((w::map({{"foo", w::i64(3)}, {"bar", w::string("baz")}})), o);
    EXPECT_EQ(m, (w::map({{"foo", w::i64(3)}, {"bar", w::string("baz")}})));
  }
}

TEST(ObjectTest, native_handle_equality) {
  {
    native_handle handle1{manage_owned<int>(42), nullptr /* prototype */};
    native_handle handle2{manage_owned<int>(42), nullptr /* prototype */};
    // Points to different objects, even though they have the same value.
    EXPECT_NE(handle1, handle2);
  }

  {
    auto integer = manage_owned<int>(42);
    native_handle handle1{integer, nullptr /* prototype */};
    native_handle handle2{integer, nullptr /* prototype */};
    EXPECT_EQ(handle1, handle2);

    // The underlying object is the same, even though the handles are of
    // different types.
    native_handle<void> untyped_handle{integer};
    EXPECT_EQ(handle1, untyped_handle);
    EXPECT_EQ(untyped_handle, handle2);
  }
}

// External linkage to avoid noise in demangled type name.
struct ObjectTestSomeNativeType {};

TEST(ObjectTest, to_string) {
  const auto constant = [](auto x) {
    return dsl::make_function([x](auto&&) { return x; });
  };
  ObjectTestSomeNativeType cpp_object;

  class custom_array final : public array {
   public:
    std::size_t size() const final { return 0; }
    [[noreturn]] object at(std::size_t) const final {
      throw std::runtime_error("Should never be called");
    }
  };

  class custom_map final : public map {
   public:
    std::optional<object> lookup_property(std::string_view) const final {
      return std::nullopt;
    }
    std::optional<std::set<std::string>> keys() const final {
      return std::set<std::string>{};
    }
  };

  object o = w::map({
      {"foo", w::i64(1)},
      {"baz",
       w::array(
           {w::string("foo"),
            w::boolean(true),
            w::make_array<custom_array>(),
            w::make_map<custom_map>()})},
      {"abc", w::null},
      {"fun",
       w::array(
           {w::f64(2.f),
            w::array({w::string("foo")}),
            w::map({{"bar", w::i64(1)}, {"baz", w::array({w::null})}})})},
      {"native",
       w::native_handle(
           manage_as_static(cpp_object),
           prototype<>::from(
               {{"foo", constant(w::string("bar"))}},
               prototype<>::from({{"abc", constant(w::string("xyz"))}})))},
  });

  constexpr std::string_view full_output =
      "map (size=5)\n"
      "├─ 'abc' → null\n"
      "├─ 'baz' → array (size=4)\n"
      "│  ├─ [0] 'foo'\n"
      "│  ├─ [1] true\n"
      "│  ├─ [2] array [custom] (size=0)\n"
      "│  ╰─ [3] map [custom] (size=0)\n"
      "├─ 'foo' → i64(1)\n"
      "├─ 'fun' → array (size=3)\n"
      "│  ├─ [0] f64(2)\n"
      "│  ├─ [1] array (size=1)\n"
      "│  │  ╰─ [0] 'foo'\n"
      "│  ╰─ [2] map (size=2)\n"
      "│     ├─ 'bar' → i64(1)\n"
      "│     ╰─ 'baz' → array (size=1)\n"
      "│        ╰─ [0] null\n"
      "╰─ 'native' → <native_handle type='whisker::ObjectTestSomeNativeType'>\n"
      "   ╰─ <prototype (size=1)>\n"
      "      ├─ 'foo'\n"
      "      ╰─ <prototype (size=1)>\n"
      "         ╰─ 'abc'\n";

  EXPECT_EQ(to_string(o), full_output);

  const auto with_depth = [](unsigned depth) {
    return object_print_options{depth};
  };

  // Trying to print with depth 0 is not meaningful but it should not crash.
  EXPECT_EQ(to_string(o, with_depth(0)), "...\n");

  EXPECT_EQ(
      to_string(o, with_depth(1)),
      "map (size=5)\n"
      "├─ 'abc' → null\n"
      "├─ 'baz' → ...\n"
      "├─ 'foo' → i64(1)\n"
      "├─ 'fun' → ...\n"
      "╰─ 'native' → ...\n");

  EXPECT_EQ(
      to_string(o, with_depth(2)),
      "map (size=5)\n"
      "├─ 'abc' → null\n"
      "├─ 'baz' → array (size=4)\n"
      "│  ├─ [0] 'foo'\n"
      "│  ├─ [1] true\n"
      "│  ├─ [2] ...\n"
      "│  ╰─ [3] ...\n"
      "├─ 'foo' → i64(1)\n"
      "├─ 'fun' → array (size=3)\n"
      "│  ├─ [0] f64(2)\n"
      "│  ├─ [1] ...\n"
      "│  ╰─ [2] ...\n"
      "╰─ 'native' → <native_handle type='whisker::ObjectTestSomeNativeType'>\n"
      "   ╰─ ...\n");

  EXPECT_EQ(
      to_string(o, with_depth(3)),
      "map (size=5)\n"
      "├─ 'abc' → null\n"
      "├─ 'baz' → array (size=4)\n"
      "│  ├─ [0] 'foo'\n"
      "│  ├─ [1] true\n"
      "│  ├─ [2] array [custom] (size=0)\n"
      "│  ╰─ [3] map [custom] (size=0)\n"
      "├─ 'foo' → i64(1)\n"
      "├─ 'fun' → array (size=3)\n"
      "│  ├─ [0] f64(2)\n"
      "│  ├─ [1] array (size=1)\n"
      "│  │  ╰─ [0] 'foo'\n"
      "│  ╰─ [2] map (size=2)\n"
      "│     ├─ 'bar' → i64(1)\n"
      "│     ╰─ 'baz' → ...\n"
      "╰─ 'native' → <native_handle type='whisker::ObjectTestSomeNativeType'>\n"
      "   ╰─ <prototype (size=1)>\n"
      "      ├─ 'foo'\n"
      "      ╰─ ...\n");

  EXPECT_EQ(
      // Proxied objects should be printed the same as the underlying object.
      to_string(object(manage_as_static(o)), with_depth(3)),
      "map (size=5)\n"
      "├─ 'abc' → null\n"
      "├─ 'baz' → array (size=4)\n"
      "│  ├─ [0] 'foo'\n"
      "│  ├─ [1] true\n"
      "│  ├─ [2] array [custom] (size=0)\n"
      "│  ╰─ [3] map [custom] (size=0)\n"
      "├─ 'foo' → i64(1)\n"
      "├─ 'fun' → array (size=3)\n"
      "│  ├─ [0] f64(2)\n"
      "│  ├─ [1] array (size=1)\n"
      "│  │  ╰─ [0] 'foo'\n"
      "│  ╰─ [2] map (size=2)\n"
      "│     ├─ 'bar' → i64(1)\n"
      "│     ╰─ 'baz' → ...\n"
      "╰─ 'native' → <native_handle type='whisker::ObjectTestSomeNativeType'>\n"
      "   ╰─ <prototype (size=1)>\n"
      "      ├─ 'foo'\n"
      "      ╰─ ...\n");
  // Proxied objects should compare equal to the underlying object.
  EXPECT_EQ(object(manage_as_static(o)), o);

  EXPECT_EQ(to_string(o, with_depth(4)), full_output);
  EXPECT_EQ(to_string(o, with_depth(5)), full_output);
}

} // namespace whisker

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

#include <thrift/compiler/whisker/detail/string.h>
#include <thrift/compiler/whisker/eval_context.h>

#include <algorithm>
#include <concepts>
#include <iterator>
#include <utility>

#include <fmt/core.h>

namespace w = whisker::make;

namespace whisker {

namespace {

/**
 * A class representing the bag of properties at the global scope (even before
 * the root scope).
 *
 * This is a bespoke implementation primarily for debugging purposes.
 */
class global_scope_object : public map {
 public:
  explicit global_scope_object(map::raw properties)
      : properties_(std::move(properties)) {}

  std::optional<object> lookup_property(
      std::string_view identifier) const override {
    if (auto property = properties_.find(identifier);
        property != properties_.end()) {
      return property->second;
    }
    return std::nullopt;
  }

  void print_to(tree_printer::scope& scope, const object_print_options& options)
      const override {
    scope.print("<global scope> (size={})", properties_.size());
    for (const auto& [key, value] : properties_) {
      whisker::print_to(value, scope.make_child("'{}' → ", key), options);
    }
  }

 private:
  map::raw properties_;
};

} // namespace

namespace detail {

struct variable_component_cache {
  static std::uint64_t& slot(
      const ast::variable_component& component,
      std::uint64_t index_id) noexcept {
    return component.descriptor_cache_.slots[index_id & 3];
  }
};

template <typename Result, typename Missing>
Result find_property_or(
    diagnostics_engine& diags,
    const object& self,
    const ast::variable_component& component,
    Missing missing) {
  const object& target = self.resolved();
  if (const auto* h = target.try_get<native_handle<>>()) {
    const prototype<>::descriptor* descriptor = nullptr;
    if (!component.qualifier.has_value()) {
      if (const auto* index = h->proto()->complete_flat_index()) {
        descriptor = index->find_cached(
            component.property.name,
            variable_component_cache::slot(component, index->id()));
      } else {
        descriptor = h->proto()->find_descriptor("", component.property.name);
      }
    } else {
      descriptor = h->proto()->find_descriptor(
          component.qualifier->name, component.property.name);
    }
    if (descriptor != nullptr) {
      if (const auto* prop = std::get_if<prototype<>::property>(descriptor)) {
        return prop->function->invoke_property(component.loc, diags, self);
      }
      return std::get<prototype<>::fixed_object>(*descriptor).value;
    }
    return missing();
  }
  if (const auto* m = target.try_get<map::ptr>()) {
    // A map doesn't have a prototype, so we treat the lookup as just a
    // simple string key regardless of qualifier.
    if constexpr (std::same_as<Result, object>) {
      if (auto value = (*m)->lookup_property(component.as_string())) {
        return std::move(*value);
      }
      return missing();
    } else {
      return (*m)->lookup_property(component.as_string());
    }
  }
  return missing();
}

std::optional<object> find_property(
    diagnostics_engine& diags,
    const object& self,
    const ast::variable_component& component) {
  return find_property_or<std::optional<object>>(
      diags, self, component, [] { return std::nullopt; });
}

} // namespace detail

namespace {
constexpr std::size_t kMaxScanned = 8;

bool shorter_or_less(std::string_view lhs, std::string_view rhs) {
  if (lhs.size() != rhs.size()) {
    return lhs.size() < rhs.size();
  }
  return lhs < rhs;
}
} // namespace

const object* eval_context::lexical_scope::find_local_slow(
    std::string_view name) const {
  // Most scopes have a handful of locals, where a scan that mostly compares
  // lengths beats a binary search.
  if (locals_.size() <= kMaxScanned) {
    for (const auto& [key, value, owner] : locals_) {
      if (detail::equal_names(key, name)) {
        return &value;
      }
    }
    return nullptr;
  }
  auto local = std::lower_bound(
      locals_.begin(), locals_.end(), name, [](const auto& entry, auto key) {
        return shorter_or_less(entry.name, key);
      });
  if (local != locals_.end() && detail::equal_names(local->name, name)) {
    return &local->value;
  }
  return nullptr;
}

bool eval_context::lexical_scope::bind_local(
    std::string_view name,
    object& value,
    std::shared_ptr<const std::string> owner) {
  return bind_local(name, value, nullptr, std::move(owner));
}

bool eval_context::lexical_scope::bind_local(
    std::string_view name,
    object& value,
    std::vector<binding>* free_locals,
    std::shared_ptr<const std::string> owner) {
  if (locals_.size() < kMaxScanned) {
    if (find_local(name)) {
      return false;
    }
    if (locals_.empty()) {
      if (free_locals != nullptr && free_locals->capacity() > 0) {
        locals_ = std::move(*free_locals);
      } else {
        locals_.reserve(4);
      }
    }
    locals_.emplace_back(name, std::move(value), std::move(owner));
    return true;
  }
  if (locals_.size() == kMaxScanned) {
    if (find_local(name)) {
      return false;
    }
    std::sort(locals_.begin(), locals_.end(), [](const auto& a, const auto& b) {
      return shorter_or_less(a.name, b.name);
    });
  }
  auto local = std::lower_bound(
      locals_.begin(), locals_.end(), name, [](const auto& entry, auto& key) {
        return shorter_or_less(entry.name, key);
      });
  if (local != locals_.end() && local->name == name) {
    return false;
  }
  locals_.emplace(local, name, std::move(value), std::move(owner));
  return true;
}

eval_context::eval_context(diagnostics_engine& diags, object globals)
    : diags_(diags), global_scope_(std::move(globals)) {
  // Most contexts are derived for a partial, whose body adds a few scopes.
  stack_.reserve(8);
  stack_.emplace_back(global_scope_);
}

eval_context::eval_context(diagnostics_engine& diags, map::raw globals)
    : eval_context(
          diags, w::make_map<global_scope_object>(std::move(globals))) {}

/* static */ eval_context eval_context::with_root_scope(
    diagnostics_engine& diags, object root_scope, map::raw globals) {
  eval_context result{diags, std::move(globals)};
  result.push_scope(std::move(root_scope));
  return result;
}

eval_context::~eval_context() noexcept = default;

std::size_t eval_context::stack_depth() const {
  // The global scope is always on the stack but should not count towards the
  // depth (it's at depth 0).
  return stack_.size() - 1;
}

void eval_context::push_scope(object object) {
  stack_.emplace_back(std::move(object));
}

void eval_context::pop_scope() {
  // The global scope cannot be popped.
  assert(stack_depth() > 0);
  stack_.back().recycle_locals(free_locals_);
  stack_.pop_back();
}

const object& eval_context::global_scope() const {
  return global_scope_;
}

expected<std::monostate, eval_name_already_bound_error>
eval_context::bind_local(std::string name, object value) {
  assert(!stack_.empty());
  auto owner = std::make_shared<const std::string>(std::move(name));
  if (!stack_.back().bind_local(*owner, value, &free_locals_, owner)) {
    return unexpected(eval_name_already_bound_error(*owner));
  }
  return {};
}

expected<eval_context::lookup_result, eval_context::lookup_error>
eval_context::look_up_object(const ast::variable_lookup& lookup) {
  std::optional<lookup_error> error;
  auto value = look_up_object_for_render(lookup, error);
  if (error) {
    return unexpected(std::move(*error));
  }
  return value;
}

expected<object, eval_context::lookup_error> eval_context::look_up_value(
    const ast::variable_lookup& lookup) {
  std::optional<lookup_error> error;
  auto value = look_up_for_render(lookup, error);
  if (error) {
    return unexpected(std::move(*error));
  }
  return value;
}

object eval_context::look_up_for_render(
    const ast::variable_lookup& lookup, std::optional<lookup_error>& error) {
  error.reset();
  return look_up_impl<object>(lookup, error);
}

eval_context::lookup_result eval_context::look_up_object_for_render(
    const ast::variable_lookup& lookup, std::optional<lookup_error>& error) {
  error.reset();
  return look_up_impl<lookup_result>(lookup, error);
}

template <typename T>
T eval_context::look_up_impl(
    const ast::variable_lookup& lookup, std::optional<lookup_error>& error) {
  assert(!stack_.empty());
  auto fail = [&](auto why) -> T {
    error.emplace(std::move(why));
    return {};
  };

  if (std::holds_alternative<ast::variable_lookup::this_ref>(lookup.chain)) {
    if constexpr (std::same_as<T, object>) {
      return stack_.back().this_ref();
    } else {
      return lookup_result::without_parent(stack_.back().this_ref());
    }
  }
  const auto& path =
      std::get<std::vector<ast::variable_component>>(lookup.chain);
  {
    const auto make_searched_scopes = [&]() -> std::vector<object> {
      std::vector<object> result;
      result.reserve(stack_.size());
      // Searching happened in reverse order.
      std::transform(
          stack_.rbegin(),
          stack_.rend(),
          std::back_inserter(result),
          [](const auto& scope) { return scope.this_ref(); });
      return result;
    };

    using component_iterator =
        std::vector<ast::variable_component>::const_iterator;
    const auto make_success_path =
        [](component_iterator begin,
           component_iterator end) -> std::vector<std::string> {
      std::vector<std::string> result;
      result.reserve(std::distance(begin, end));
      std::transform(
          begin, end, std::back_inserter(result), [](const auto& component) {
            return component.as_string();
          });
      return result;
    };

    // The value reached so far. A local is used in place, and only copied
    // when it is returned. `owned` holds the value whenever it is not a
    // local.
    const ast::variable_component& first = path.front();
    const std::string_view first_name = first.as_string();
    const object* current = nullptr;
    std::optional<object> owned;
    // Crawl up through the scope stack since names can be shadowed.
    for (auto scope = stack_.rbegin(); scope != stack_.rend(); ++scope) {
      if (const object* local = scope->find_local(first_name)) {
        if constexpr (std::same_as<T, object>) {
          if (path.size() == 1) {
            return *local;
          }
          if (path.size() == 2) {
            try {
              return detail::find_property_or<object>(
                  diags_, *local, path[1], [&] {
                    return fail(eval_property_lookup_error(
                        *local,
                        make_success_path(
                            path.begin(), std::next(path.begin())),
                        path[1].as_string()));
                  });
            } catch (const eval_error& err) {
              return fail(eval_property_lookup_error(
                  *local,
                  make_success_path(path.begin(), std::next(path.begin())),
                  path[1].as_string(),
                  err.what()));
            }
          }
        }
        current = local;
        break;
      }
      // Empty lexical scopes have no receiver properties, only locals.
      if (scope->this_ref().is_null()) {
        continue;
      }
      try {
        if constexpr (std::same_as<T, object>) {
          if (path.size() == 1) {
            bool found = true;
            object value = detail::find_property_or<object>(
                diags_, scope->this_ref(), first, [&]() -> object {
                  found = false;
                  return {};
                });
            if (found) {
              return value;
            }
            continue;
          }
        }
        owned = detail::find_property(diags_, scope->this_ref(), first);
      } catch (const eval_error& err) {
        return fail(eval_scope_lookup_error(
            std::string(first_name),
            make_searched_scopes(),
            err.what() /* cause */));
      }
      if (owned.has_value()) {
        current = &*owned;
        break;
      }
    }

    if (current == nullptr) {
      return fail(eval_scope_lookup_error(
          std::string(first_name), make_searched_scopes()));
    }
    const auto take_current = [&]() -> object {
      if (owned.has_value()) {
        return std::move(*owned);
      }
      return *current;
    };
    object parent;

    for (auto component = std::next(path.begin()); component != path.end();
         ++component) {
      std::optional<object> next;
      try {
        if constexpr (std::same_as<T, object>) {
          // Keep both preceding owners until the last getter returns.
          if (std::next(component) == path.end()) {
            return detail::find_property_or<object>(
                diags_, *current, *component, [&] {
                  return fail(eval_property_lookup_error(
                      *current,
                      make_success_path(path.begin(), component),
                      component->as_string()));
                });
          }
        }
        next = detail::find_property(diags_, *current, *component);
      } catch (const eval_error& err) {
        return fail(eval_property_lookup_error(
            *current, /* missing_from */
            make_success_path(path.begin(), component),
            component->as_string() /* missing_name */,
            err.what() /* cause */));
      }
      if (!next.has_value()) {
        return fail(eval_property_lookup_error(
            *current, /* missing_from */
            make_success_path(path.begin(), component),
            component->as_string() /* missing_name */));
      }
      // The receiver may own what the next getter's receiver refers to.
      parent = take_current();
      owned = std::move(next);
      current = &*owned;
    }

    if constexpr (std::same_as<T, object>) {
      if (owned.has_value()) {
        return std::move(*owned);
      }
      return *current;
    } else {
      return lookup_result{take_current(), std::move(parent)};
    }
  }
}

} // namespace whisker

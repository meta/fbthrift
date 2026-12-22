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

#pragma once

#include <thrift/compiler/whisker/ast.h>
#include <thrift/compiler/whisker/expected.h>
#include <thrift/compiler/whisker/object.h>

#include <cassert>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace whisker {

/**
 * Error reported when a name spelled in a template is not found in the current
 * eval_context's lexical scope.
 *
 * This error only applies to top-level identifiers. That is, if there is a
 * lookup for `foo.bar.abc`, then this error is only reported if `foo` is not
 * found in the eval_context. The reason is that after the initial lookup in the
 * language scope, name resolution no longer pertains to the templating language
 * scope — it's a matter of the Whisker object model afterwards
 * (whisker::object).
 */
class eval_scope_lookup_error {
 public:
  explicit eval_scope_lookup_error(
      std::string property_name,
      std::vector<object> searched_scopes,
      std::string cause = {})
      : property_name_(std::move(property_name)),
        searched_scopes_(std::move(searched_scopes)),
        cause_(std::move(cause)) {}

  /**
   * The name of the property that was missing.
   */
  const std::string& property_name() const { return property_name_; }
  /**
   * The stack of objects that were searched for the property from the current
   * eval_context.
   *
   * The order of objects on the stack is the order of search (most to least
   * local).
   */
  const std::vector<object>& searched_scopes() const {
    return searched_scopes_;
  }
  /**
   * The underlying cause of the failed lookup, or empty string if simply
   * missing.
   */
  const std::string& cause() const { return cause_; }

 private:
  std::string property_name_;
  std::vector<object> searched_scopes_;
  std::string cause_;
};

/**
 * Error reported when a property name on a whisker::object is missing.
 *
 * This error is reported when a non-top-level property is accessed. That is, if
 * there is a lookup for `foo.bar.abc`, then this error is only reported if
 * `bar` is not found on the object `foo`, or `abc` is not found on the object
 * `foo.bar`.
 */
class eval_property_lookup_error {
 public:
  explicit eval_property_lookup_error(
      object missing_from,
      std::vector<std::string> success_path,
      std::string property_name,
      std::string cause = std::string())
      : missing_from_(std::move(missing_from)),
        success_path_(std::move(success_path)),
        property_name_(std::move(property_name)),
        cause_(std::move(cause)) {}

  /**
   * The object on which the property named by property_name() was missing.
   */
  const object& missing_from() const { return missing_from_; }
  /**
   * The path of property lookups that succeeded before the failure.
   */
  const std::vector<std::string>& success_path() const { return success_path_; }
  /**
   * The name of the property that was missing.
   */
  const std::string& property_name() const { return property_name_; }
  /**
   * The underlying cause of the failed lookup, or empty string if simply
   * missing.
   */
  const std::string& cause() const { return cause_; }

 private:
  object missing_from_;
  std::vector<std::string> success_path_;
  std::string property_name_;
  std::string cause_;
};

/**
 * Error reported when a name is bound more than once in the same scope.
 *
 * While names can shadow each other in the same eval_context, the shadowed
 * names must be in a different lexical scope.
 */
class eval_name_already_bound_error {
 public:
  explicit eval_name_already_bound_error(std::string name)
      : name_(std::move(name)) {}

  const std::string& name() const { return name_; }

 private:
  std::string name_;
};

namespace detail {

struct render_locals;

/**
 * Try resolve a property on a Whisker object.
 * Returns std::nullopt if the property is not found.
 */
std::optional<object> find_property(
    diagnostics_engine& diags,
    const object& self,
    const ast::variable_component& component);

} // namespace detail

/**
 * An eval_context is responsible for name resolution within Whisker templates
 * and maintains necessary state to achieve when a template is rendered (aka
 * evaluated).
 *
 * The eval_context is responsible for:
 *   - Maintaining the "stack" of lexical scopes required for name resolution.
 *   - Resolving names (array of identifier strings, e.g. variable-lookup) to
 *     whisker::object instances.
 *
 * The top of the stack is the "current" scope — this is where name resolution
 * begins before falling back to parent scopes. See eval_context::lexical_scope
 * for more details.
 *
 * The bottom of the stack is the "global" scope (where global bindings are
 * stored) followed by the provided "root" scope.
 *
 * The eval_context is also responsible for binding local names to objects in
 * the current scope (analogous to local variables in programming languages).
 * See eval_context::bind_local().
 */
class eval_context {
 public:
  explicit eval_context(diagnostics_engine& diags)
      : eval_context(diags, map::raw()) {}
  eval_context(diagnostics_engine&, map::raw globals);

  /**
   * Creates an eval_context with an initial root scope.
   *
   * Post-conditions:
   *   - stack_depth() == 1
   */
  static eval_context with_root_scope(
      diagnostics_engine&, object root_scope, map::raw globals = {});

  eval_context(const eval_context&) = default;
  eval_context(eval_context&&) noexcept = default;
  eval_context& operator=(const eval_context&) = default;
  eval_context& operator=(eval_context&&) noexcept = default;
  ~eval_context() noexcept;

  /**
   * Returns the number of frames (lexical_scopes) currently in the stack.
   *
   * The stack depth changes with push_scope() and pop_scope() calls.
   */
  std::size_t stack_depth() const;

  /**
   * Pushes a new lexical scope onto the top of the stack backed by the provided
   * object. This scope becomes the current scope.
   *
   * Calling push_scope() increases the stack depth by 1.
   */
  void push_scope(object);

  /**
   * Pops the top-most lexical scope from the stack. The previous scope becomes
   * the current scope.
   *
   * Calling pop_scope() decreases the stack depth by 1. The global scope cannot
   * be popped.
   *
   * Preconditions:
   *   - The stack depth is greater than 0.
   */
  void pop_scope();

  /**
   * Returns the global scope. That is, the bottom-most lexical scope that is
   * implicitly present before the stack.
   *
   * The global scope cannot be popped off the stack.
   */
  const object& global_scope() const;

  /**
   * Binds a name to an object. This binding is local to the current scope,
   * which means that pop_scope() will unbound this name. Locals shadow names in
   * the current scope as well as parent scopes.
   *
   * Errors:
   *   - eval_name_already_bound_error if the name already exists as a local in
   *     the current scope.
   */
  [[nodiscard]] expected<std::monostate, eval_name_already_bound_error>
  bind_local(std::string name, object value);

  struct lookup_result {
    /**
     * The found object at the end of a lookup path. That is, for the lookup
     * `a.b.c`, the result is `c`.
     */
    object found;
    const object* operator->() const noexcept { return &found; }
    const object& operator*() const noexcept { return found; }

    /**
     * The found object's predecessor. That is, for the lookup `a.b.c`, the
     * parent is `b`.
     *
     * When the path only has one component, this points to a null whisker
     * object (see whisker::make::null).
     */
    object parent;
    static lookup_result without_parent(object found) {
      return lookup_result{std::move(found), whisker::make::null};
    }
  };
  using lookup_error =
      std::variant<eval_scope_lookup_error, eval_property_lookup_error>;
  /**
   * Performs a lexical search for an object by name (chain of properties)
   * within the current scope (top of the stack).
   *
   * If the provided path is empty, the object backing the current scope is
   * returned. That is, the "{{.}}" object. This is infallible.
   *
   * This function returns the object at the provided path as well as its
   * predecessor.
   *
   * Preconditions:
   *   - The provided path is a series of valid Whisker identifiers
   *
   * Errors:
   *   - eval_scope_lookup_error if the first identifier of the path is not
   *     found in the current scope.
   *   - eval_property_lookup_error if any subsequent identifier is not found in
   *     the chain of resolved whisker::objects.
   */
  expected<lookup_result, lookup_error> look_up_object(
      const ast::variable_lookup& path);

  /**
   * Returns the value with the same errors as look_up_object, but no receiver.
   * Use look_up_object for function calls that need the receiver as `self`.
   */
  expected<object, lookup_error> look_up_value(
      const ast::variable_lookup& path);

  // Return the value in the caller's result slot. On failure, populate error
  // and return null; the caller decides whether to report the error.
  object look_up_for_render(
      const ast::variable_lookup& path, std::optional<lookup_error>& error);
  lookup_result look_up_object_for_render(
      const ast::variable_lookup& path, std::optional<lookup_error>& error);

  /**
   * Creates a new "derived" eval_context from the current one.
   *
   * A derived eval_context has a fresh stack (empty) but retains the same
   * global scope from the current one.
   */
  eval_context make_derived() const {
    return eval_context(diags_, global_scope_);
  }

 private:
  friend struct detail::render_locals;
  explicit eval_context(diagnostics_engine&, object globals);

  template <typename T>
  T look_up_impl(
      const ast::variable_lookup&, std::optional<lookup_error>& error);

  /**
   * A lexical scope which determines how name lookups are performed within the
   * Whisker templating language.
   *   https://en.wikipedia.org/wiki/Scope_(computer_science)#Lexical_scope
   *
   * In Whisker, the program has an initial lexical scope (called the root
   * scope). Block elements (such as section blocks) can introduce child scopes.
   *
   * Child scopes implicitly inherit the parent scope's bindings, but can shadow
   * these inherited names in case of collision. This class, however, represents
   * a single lexical scope with no reference to parent scopes. The actual
   * lexical lookup algorithm is implemented in eval_context (which stores a
   * stack of lexical_scope).
   *
   * In Whisker, all lexical scopes are backed by whisker::object. However, only
   * whisker::map and whisker::native_handle<> have enumerable property names.
   * Other types only allow the self-referential {{.}} lookup.
   *
   * Lexical scopes can also have "locals" — these are names bound to the
   * current scope independent of the backing whisker::object. These bindings
   * are analogous to local variables in programming languages. Local bindings
   * shadow names from the backing whisker::object.
   */
  class lexical_scope {
   public:
    explicit lexical_scope(object this_ref) : this_ref_(std::move(this_ref)) {}

    // The {{.}} object is always available in the current scope (or else the
    // scope couldn't exist).
    const object& this_ref() const { return this_ref_; }

    /**
     * Returns the local bound to the name, or nullptr. Locals shadow the
     * properties of the backing object (this_ref()).
     */
    const object* find_local(std::string_view name) const {
      return locals_.empty() ? nullptr : find_local_slow(name);
    }

    /**
     * Binds a local name. Returns false, leaving the arguments unchanged, if
     * the name is already bound in this scope.
     */
    bool bind_local(
        std::string_view name,
        object& value,
        std::shared_ptr<const std::string> owner = nullptr);

   private:
    friend class eval_context;
    friend struct detail::render_locals;

    // Small scopes append in binding order. Larger scopes are sorted by
    // name length and then by name for binary search.
    struct binding {
      binding(
          std::string_view name_arg,
          object&& value_arg,
          std::shared_ptr<const std::string>&& owner_arg) noexcept
          : name(name_arg),
            value(std::move(value_arg)),
            owner(std::move(owner_arg)) {}

      std::string_view name;
      object value;
      // Only public bind_local calls need to own the spelling.
      std::shared_ptr<const std::string> owner;
    };

    bool bind_local(
        std::string_view name,
        object& value,
        std::vector<binding>* free_locals,
        std::shared_ptr<const std::string> owner);
    const object* find_local_slow(std::string_view name) const;

    object this_ref_;
    std::vector<binding> locals_;

    void recycle_locals(std::vector<binding>& pool) noexcept {
      locals_.clear();
      if (locals_.capacity() > pool.capacity() && locals_.capacity() <= 64) {
        // A moved-from std::vector is empty in libstdc++, libc++, and MSVC.
        pool = std::move(locals_);
      }
    }
  };

  std::reference_wrapper<diagnostics_engine> diags_;
  // The bottom of the stack that holds all global bindings.
  object global_scope_;
  // References to scopes are not kept across push_scope() / pop_scope(), so a
  // vector is enough. It is also cheap to move into a new source frame.
  std::vector<lexical_scope> stack_;
  // Recycled empty binding buffer from the most recently popped scope.
  std::vector<lexical_scope::binding> free_locals_;
};
static_assert(std::is_copy_constructible_v<eval_context>);
static_assert(std::is_move_constructible_v<eval_context>);

} // namespace whisker

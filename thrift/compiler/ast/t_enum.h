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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include <thrift/compiler/ast/node_list.h>
#include <thrift/compiler/ast/t_const.h>
#include <thrift/compiler/ast/t_enum_value.h>
#include <thrift/compiler/ast/t_primitive_type.h>
#include <thrift/compiler/ast/t_type.h>

namespace apache::thrift::compiler {

/**
 * Represents an enum definition.
 */
class t_enum final : public t_type {
 public:
  // An ~arbitrary, unlikely yet small number.
  static constexpr int32_t default_unused = 113;

  t_enum(const t_program* program, std::string name)
      : t_type(program, std::move(name)) {}

  // Leaves the enum empty if an implicit value overflows.
  void set_values(t_enum_value_list values);
  // Takes O(n) time to keep the indexes sorted. Use set_values for batches.
  void append_value(std::unique_ptr<t_enum_value> enum_value);
  node_list_view<t_enum_value> values() { return values_; }
  node_list_view<const t_enum_value> values() const { return values_; }

  // A value that does not currently have an associated name.
  int32_t unused() const { return unused_; }

  // Returns the enum_value with the given value, or nullptr.
  const t_enum_value* find_value(int32_t enum_value) const;

  // The t_consts associated with each value.
  node_list_view<const t_const> consts() const { return constants_; }
  const t_const* find_const_by_name(std::string_view name) const;

  bool is_sealed() const override;

  ~t_enum() override;

 private:
  t_enum_value_list values_;
  node_list<t_const> constants_;
  // Sorted (value, position) pairs with the first position for each value.
  std::vector<std::pair<int32_t, std::size_t>> value_index_;
  // Sorted (name hash, position) pairs.
  std::vector<std::pair<std::size_t, std::size_t>> name_index_;
  int32_t unused_ = default_unused;

  /**
   * Update unused integer value in the enum, in O(NlnN) worst case total time.
   *
   * @param val - The enum value being added. If this does not match the current
   * unused value, this call will be a no-op.
   */
  void update_unused(int32_t val);

  std::unique_ptr<t_const> make_constant(const t_enum_value& enum_value) const;
};

} // namespace apache::thrift::compiler

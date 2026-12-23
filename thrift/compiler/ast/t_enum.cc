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

#include <thrift/compiler/ast/t_enum.h>

#include <algorithm>
#include <functional>
#include <stdexcept>

namespace apache::thrift::compiler {

namespace {

template <typename Index, typename Key>
auto find_key(const Index& index, const Key& key) {
  return std::lower_bound(
      index.begin(), index.end(), key, [](const auto& entry, const Key& k) {
        return entry.first < k;
      });
}

std::size_t hash_name(std::string_view name) {
  return std::hash<std::string_view>{}(name);
}

void assign_implicit_value(t_enum_value& enum_value, int32_t last_value) {
  if (enum_value.has_value()) {
    return;
  }
  if (last_value == INT32_MAX) {
    throw std::runtime_error("enum value overflow: " + enum_value.name());
  }
  enum_value.set_implicit_value(last_value + 1);
}

} // namespace

void t_enum::set_values(t_enum_value_list values) {
  values_.clear();
  constants_.clear();
  value_index_.clear();
  name_index_.clear();
  unused_ = default_unused;
  int32_t last_value = -1;
  for (auto& value : values) {
    assign_implicit_value(*value, last_value);
    last_value = value->get_value();
  }
  values_ = std::move(values);
  constants_.reserve(values_.size());
  value_index_.reserve(values_.size());
  name_index_.reserve(values_.size());
  for (std::size_t i = 0; i < values_.size(); ++i) {
    const t_enum_value& value = *values_[i];
    constants_.push_back(make_constant(value));
    value_index_.emplace_back(value.get_value(), static_cast<uint32_t>(i));
    name_index_.emplace_back(hash_name(value.name()), i);
  }
  // Pairs order by key, then position, so the first value wins.
  std::sort(value_index_.begin(), value_index_.end());
  value_index_.erase(
      std::unique(
          value_index_.begin(),
          value_index_.end(),
          [](const auto& a, const auto& b) { return a.first == b.first; }),
      value_index_.end());
  std::sort(name_index_.begin(), name_index_.end());
  update_unused(unused_);
}

void t_enum::append_value(std::unique_ptr<t_enum_value> enum_value) {
  assign_implicit_value(
      *enum_value, values_.empty() ? -1 : values_.back()->get_value());
  auto constant = make_constant(*enum_value);
  const std::size_t position = values_.size();
  const int32_t value = enum_value->get_value();
  const std::size_t name_hash = hash_name(enum_value->name());
  values_.push_back(std::move(enum_value));
  constants_.push_back(std::move(constant));
  auto itr = find_key(value_index_, value);
  if (itr == value_index_.end() || itr->first != value) {
    value_index_.emplace(itr, value, static_cast<uint32_t>(position));
  }
  name_index_.emplace(
      std::upper_bound(
          name_index_.begin(),
          name_index_.end(),
          std::pair(name_hash, position)),
      name_hash,
      position);
  update_unused(value);
}

std::unique_ptr<t_const> t_enum::make_constant(
    const t_enum_value& enum_value) const {
  auto const_val = std::make_unique<t_const_value>(enum_value.get_value());
  const_val->set_is_enum();
  const_val->set_enum(this);
  const_val->set_enum_value(&enum_value);
  return std::make_unique<t_const>(
      program(),
      t_primitive_type::t_i32(),
      enum_value.name(),
      std::move(const_val));
}

const t_enum_value* t_enum::find_value(int32_t value) const {
  auto itr = find_key(value_index_, value);
  if (itr != value_index_.end() && itr->first == value) {
    return values_[itr->second].get();
  }
  return nullptr;
}

const t_const* t_enum::find_const_by_name(std::string_view name) const {
  const std::size_t name_hash = hash_name(name);
  for (auto itr = find_key(name_index_, name_hash);
       itr != name_index_.end() && itr->first == name_hash;
       ++itr) {
    if (values_[itr->second]->name() == name) {
      return constants_[itr->second].get();
    }
  }
  return nullptr;
}

void t_enum::update_unused(int32_t val) {
  if (unused_ != val) {
    return;
  }
  // Find next unused value in O(NlnN) worst case total time.
  for (auto itr = find_key(value_index_, unused_);
       itr != value_index_.end() && itr->first == unused_;
       ++itr, ++unused_) {
  }
}

bool t_enum::is_sealed() const {
  return true;
}

t_enum::~t_enum() = default;

} // namespace apache::thrift::compiler

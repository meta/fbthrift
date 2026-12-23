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

#include <functional>

#include <thrift/compiler/ast/scope_identifier.h>
#include <thrift/compiler/ast/t_const.h>
#include <thrift/compiler/ast/t_global_scope.h>
#include <thrift/compiler/ast/t_program.h>

namespace apache::thrift::compiler {

t_type_ref t_global_scope::ref_type(
    const t_program& program,
    const std::string& name,
    const source_range& range) {
  // Try to resolve the type.
  if (const t_type* type = program.find_type({name, range})) {
    return {*type, range}; // We found the type!
  }

  // Type has not yet been declared. Represent it as an unresolved placeholder.
  // Semantic analysis will try resolve it, and produce a diagnostic if it was
  // never declared.
  return t_type_ref::for_unresolved(program, name, range);
}

const t_named* t_global_scope::add_def_by_uri(const t_named& node) {
  if (!node.uri().empty()) {
    auto result = definitions_by_uri_.emplace(node.uri(), &node);
    if (!result.second) {
      return result.first->second;
    }
  }
  return nullptr;
}

void t_global_scope::add_program(const t_program& program) {
  const auto [it, _] = program_scopes_.try_emplace(
      program.name(), std::vector<const scope::program_scope*>{});
  it->second.push_back(&program.program_scope());
  program_order_.emplace(&program, program_order_.size());
}

const t_global_scope::ProgramScopes& t_global_scope::program_scopes() const {
  return program_scopes_;
}

void t_global_scope::add_definition(
    const t_named& node, std::string_view name, std::string_view value_name) {
  all_definitions_.add({node.program()->name(), name, value_name}, node);
}

namespace {

using global_id = t_global_scope::global_id;

std::string_view leaf(global_id id) {
  return id.value_name.empty() ? id.name : id.value_name;
}

size_t combine(size_t seed, std::string_view name) {
  return seed * 31 + std::hash<std::string_view>{}(name);
}

size_t short_hash(global_id id) {
  return combine(std::hash<std::string_view>{}(id.scope), leaf(id));
}

} // namespace

size_t t_global_scope::definition_index::lookup(
    global_id id, size_t hash) const {
  if (buckets_.empty()) {
    return 0;
  }
  const bool full = !id.value_name.empty();
  size_t pos = buckets_[hash & (buckets_.size() - 1)].head[full];
  while (pos != 0) {
    const auto& e = entries_[pos - 1];
    const auto& b = e.names[full];
    if (b.hash == hash) {
      if (full ? e.id == id : e.id.scope == id.scope && leaf(e.id) == id.name) {
        return pos;
      }
    }
    pos = b.next;
  }
  return 0;
}

const t_named* t_global_scope::definition_index::find(global_id id) const {
  auto hash = short_hash(id);
  const bool full = !id.value_name.empty();
  auto pos = lookup(id, full ? combine(hash, id.name) : hash);
  return pos == 0 ? nullptr : entries_[pos - 1].names[full].node;
}

void t_global_scope::definition_index::link(
    bucket& b, entry& e, size_t pos, bool full) {
  e.names[full].next = std::exchange(b.head[full], pos);
}

void t_global_scope::definition_index::grow() {
  std::vector<bucket> buckets(buckets_.empty() ? 16 : 2 * buckets_.size());
  for (size_t i = 0; i < entries_.size(); ++i) {
    auto& e = entries_[i];
    for (bool full : {false, true}) {
      const auto& b = e.names[full];
      if (b.node) {
        link(buckets[b.hash & (buckets.size() - 1)], e, i + 1, full);
      }
    }
  }
  buckets_.swap(buckets);
}

void t_global_scope::definition_index::add(global_id id, const t_named& node) {
  const bool full = !id.value_name.empty();
  const size_t hash = short_hash(id);
  const size_t key_hash = full ? combine(hash, id.name) : hash;
  if (auto pos = lookup(id, key_hash)) {
    entries_[pos - 1].names[full].node = &node;
    return;
  }
  const bool bind_short = !full || !lookup({id.scope, id.value_name, {}}, hash);
  if (entries_.size() == buckets_.size()) {
    grow();
  }
  entries_.push_back(entry{id, {}});
  auto& e = entries_.back();
  auto add_binding = [&](bool qualified, size_t h) {
    e.names[qualified] = {&node, h, 0};
    link(buckets_[h & (buckets_.size() - 1)], e, entries_.size(), qualified);
  };
  if (bind_short) {
    add_binding(false, hash);
  }
  if (full) {
    add_binding(true, key_hash);
  }
}

scope::program_scope::ScopePriority t_global_scope::global_priority(
    const t_program& program) const {
  const auto it = program_order_.find(&program);
  if (it == program_order_.end()) {
    // Only the root program should be missing.
    return scope::program_scope::ROOT_PROGRAM_PRIORITY;
  }
  return it->second;
}

} // namespace apache::thrift::compiler

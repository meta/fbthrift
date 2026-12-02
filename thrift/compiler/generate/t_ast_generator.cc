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
#include <filesystem>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <thrift/compiler/ast/ast_visitor.h>
#include <thrift/compiler/ast/t_include.h>
#include <thrift/compiler/ast/t_type.h>
#include <thrift/compiler/ast/type_visitor.h>
#include <thrift/compiler/detail/pluggable_functions.h>
#include <thrift/compiler/generate/schema_populator.h>
#include <thrift/compiler/generate/t_generator.h>
#include <thrift/compiler/sema/schematizer.h>

#include <folly/compression/Compression.h>
#include <thrift/lib/cpp2/op/Sha256Hasher.h>
#include <thrift/lib/cpp2/protocol/BinaryProtocol.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/protocol/DebugProtocol.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/protocol/SimpleJSONProtocol.h>
#include <thrift/lib/thrift/gen-cpp2/schema_types_custom_protocol.h>

using apache::thrift::compiler::detail::schema_populator;
using apache::thrift::compiler::detail::schematizer;

namespace apache::thrift::compiler {
namespace {

enum class ast_protocol {
  json,
  debug,
  compact,
  binary,
};

template <typename Writer, typename T>
std::string serialize(const T& val) {
  folly::IOBufQueue queue;
  Writer proto;
  proto.setOutput(&queue);
  op::encode<type::struct_t<T>>(proto, val);
  auto buf = queue.move();
  auto br = buf->coalesce();
  return std::string(reinterpret_cast<const char*>(br.data()), br.size());
}

// op::hash ignores map and set order, so this hashes the value as written,
// in container order.
std::string ordered_value_bytes(const protocol::Value& value) {
  return CompactSerializer::serialize<std::string>(value.toThrift());
}

std::array<uint8_t, SHA256_DIGEST_LENGTH> ordered_value_hash(
    folly::StringPiece bytes) {
  op::Sha256Hasher hasher;
  hasher.combine(folly::ByteRange(bytes));
  hasher.finalize();
  return hasher.getResult();
}

protocol::Value make_string_value(std::string value) {
  protocol::Value ret;
  ret.emplace_string(std::move(value));
  return ret;
}
} // namespace

/**
 * AST generator.
 */
class t_ast_generator : public t_generator {
 public:
  using t_generator::t_generator;

  const std::set<std::string_view>& supported_options() const override {
    static const std::set<std::string_view> options = {
        "include_generated",
        "no_backcompat",
        "ordered_container_values",
        "protocol",
        "pruned",
        "root_program_only",
        "source_ranges",
        "use_hash",
    };
    return options;
  }

  static type::Schema gen_schema(
      schematizer::options& schema_opts,
      source_manager& source_mgr,
      const t_program& root_program);

  void process_options(
      const std::map<std::string, std::string>& options) override {
    out_dir_base_ = "gen-ast";
    bool protocol_set = false;
    for (auto& pair : options) {
      if (pair.first == "protocol") {
        protocol_set = true;
        if (pair.second == "json") {
          protocol_ = ast_protocol::json;
        } else if (pair.second == "debug") {
          protocol_ = ast_protocol::debug;
        } else if (pair.second == "compact") {
          protocol_ = ast_protocol::compact;
        } else if (pair.second == "binary") {
          protocol_ = ast_protocol::binary;
        } else {
          throw std::runtime_error(
              fmt::format("Unknown protocol `{}`", pair.second));
        }
      } else if (pair.first == "include_generated") {
        schema_opts_.include_generated_ = true;
      } else if (pair.first == "source_ranges") {
        schema_opts_.source_ranges_ = true;
      } else if (pair.first == "no_backcompat") {
        schema_opts_.double_writes = false;
      } else if (pair.first == "use_hash") {
        schema_opts_.use_hash = true;
      } else if (pair.first == "root_program_only") {
        schema_opts_.only_root_program_ = true;
      } else if (pair.first == "ordered_container_values") {
        schema_opts_.ordered_container_values_ = true;
      } else if (pair.first == "pruned") {
        schema_opts_.pruned_ = true;
      } else {
        throw std::runtime_error(
            fmt::format("Unknown option `{}`", pair.first));
      }
    }
    if (!protocol_set) {
      throw std::runtime_error(
          "Missing required argument protocol=json|debug|compact");
    }

    if (schema_opts_.only_root_program_ && !schema_opts_.use_hash) {
      throw std::runtime_error(
          "root_program_only requires use_hash to be enabled");
    }
  }

  void generate_program() override;

 private:
  template <typename Id>
  static Id position_to_id(size_t pos) {
    return Id{int64_t(pos + 1)};
  }

  std::ofstream f_out_;
  ast_protocol protocol_;
  schematizer::options schema_opts_;
};

namespace {
class source_range_builder {
 public:
  source_range_builder(
      source_manager& source_mgr,
      const std::unordered_map<const t_program*, type::ProgramId>&
          program_index)
      : source_mgr_(source_mgr), program_index_(program_index) {}

  type::SourceRange resolve(source_range in, const t_program& program) const {
    resolved_location begin = source_mgr_.resolve_location(in.begin);
    resolved_location end = source_mgr_.resolve_location(in.end);
    type::SourceRange range;
    range.programId() = program_index_.at(&program);
    range.beginLine() = begin.line();
    range.beginColumn() = begin.column();
    range.endLine() = end.line();
    range.endColumn() = end.column();
    return range;
  }

  void set(
      const t_named& node,
      type::DefinitionAttrs& attrs,
      const t_program* program = nullptr) const {
    program = program ? program : node.program();
    attrs.sourceRange() = resolve(node.src_range(), *program);
    if (node.has_doc()) {
      attrs.docs()->sourceRange() = resolve(node.doc_range(), *program);
    }
  }

  template <typename Node, typename Definition>
  void set_children(const Node& node, Definition& parent_def) const {
    if constexpr (std::is_base_of_v<t_structured, Node>) {
      int i = 0;
      for (const auto& field : node.fields()) {
        auto& def = parent_def.fields()[i++];
        assert(def.name() == field.name());
        set(field, *def.attrs(), node.program());
      }
    } else if constexpr (std::is_same_v<Node, t_enum>) {
      int i = 0;
      for (const auto& value : node.values()) {
        auto& def = parent_def.values()[i++];
        assert(def.name() == value.name());
        set(value, *def.attrs(), node.program());
      }
    } else if constexpr (std::is_base_of_v<t_interface, Node>) {
      int i = 0;
      for (const auto& function : node.functions()) {
        auto& def = parent_def.functions()[i++];
        assert(def.name() == function.name());
        set(function, *def.attrs(), node.program());

        for (size_t p = 0; p < function.params().fields().size(); p++) {
          const auto& param = function.params().fields()[p];
          auto& param_def = def.paramlist()->fields()[p];
          assert(param_def.name() == param.name());
          set(param, *param_def.attrs(), node.program());
        }
        if (function.exceptions() != nullptr) {
          for (size_t e = 0; e < function.exceptions()->fields().size(); e++) {
            const auto& exception = function.exceptions()->fields()[e];
            auto& exception_def = def.exceptions()[e];
            assert(exception_def.name() == exception.name());
            set(exception, *exception_def.attrs(), node.program());
          }
        }
      }
    }
  }

 private:
  source_manager& source_mgr_;
  const std::unordered_map<const t_program*, type::ProgramId>& program_index_;
};

schematizer::value_id intern_schema_value(
    type::Schema& ast,
    const schematizer::options& opts,
    protocol::Value value) {
  if (opts.use_hash) {
    // Values differing only in container order must not share a key when
    // that order is written, since each key carries one order.
    std::optional<std::string> ordered_bytes;
    std::array<uint8_t, SHA256_DIGEST_LENGTH> hash;
    if (opts.ordered_container_values_) {
      ordered_bytes = ordered_value_bytes(value);
      hash = ordered_value_hash(*ordered_bytes);
    } else {
      hash = op::hash<
          type::struct_t<protocol::Value>,
          apache::thrift::op::Sha256Hasher>(value);
    }
    type::ValueKey key;
    memcpy(&key, hash.data(), sizeof(key));
    if (ast.valuesMap()->count(key)) {
      const auto& existing = ast.valuesMap()->at(key);
      const bool matches = ordered_bytes
          ? ordered_value_bytes(existing) == *ordered_bytes
          : existing == value;
      if (!matches) {
        throw std::runtime_error(
            fmt::format(
                "Hash collision on value: {}", debugStringViaEncode(value)));
      }
    } else {
      ast.valuesMap()->insert({key, std::move(value)});
    }
    return static_cast<schematizer::value_id>(key);
  }

  auto& values = ast.values().value();
  auto ret = static_cast<schematizer::value_id>(values.size() + 1);
  values.push_back(std::move(value));
  return ret;
}

std::unordered_set<const t_named*> reachable_definitions(
    const t_program& root_program, bool include_generated) {
  std::unordered_set<const t_named*> reachable;
  std::deque<const t_named*> pending;
  auto mark = [&](const t_named* node) {
    if (!node || (node->generated() && !include_generated) ||
        !reachable.insert(node).second) {
      return;
    }
    pending.push_back(node);
  };

  auto mark_type = [&](const t_type* type, const auto& recurse) -> void {
    if (!type) {
      return;
    }
    if (const auto* list = type->try_as<t_list>()) {
      recurse(&list->elem_type().deref(), recurse);
    } else if (const auto* set = type->try_as<t_set>()) {
      recurse(&set->elem_type().deref(), recurse);
    } else if (const auto* map = type->try_as<t_map>()) {
      recurse(&map->key_type().deref(), recurse);
      recurse(&map->val_type().deref(), recurse);
    } else if (type->program()) {
      mark(type);
    }
  };
  auto mark_ref = [&](const t_type_ref& ref) {
    if (ref) {
      mark_type(&ref.deref(), mark_type);
    }
  };

  auto mark_value = [&](const t_const_value* value,
                        const auto& recurse) -> void {
    if (!value) {
      return;
    }
    mark(value->get_owner());
    mark(value->get_enum());
    if (value->kind() == t_const_value::CV_LIST) {
      for (const auto* element : value->get_list()) {
        recurse(element, recurse);
      }
    } else if (value->kind() == t_const_value::CV_MAP) {
      for (const auto& [key, element] : value->get_map()) {
        recurse(key, recurse);
        recurse(element, recurse);
      }
    }
  };

  auto mark_annotations = [&](const t_named& node) {
    for (const auto& annotation : node.structured_annotations()) {
      mark_ref(annotation.type_ref());
      mark_value(annotation.value(), mark_value);
    }
  };

  const_ast_visitor visitor;
  visitor.add_named_visitor(mark_annotations);
  auto mark_field = [&](const t_field& field) {
    mark_ref(field.type());
    mark_value(field.default_value(), mark_value);
  };
  visitor.add_field_visitor(mark_field);
  visitor.add_function_param_visitor(mark_field);
  visitor.add_thrown_exception_visitor(mark_field);
  visitor.add_function_visitor([&](const t_function& function) {
    mark_ref(function.return_type());
    mark_ref(function.interaction());
  });
  visitor.add_stream_visitor(
      [&](const t_stream& stream) { mark_ref(stream.elem_type()); });
  visitor.add_sink_visitor([&](const t_sink& sink) {
    mark_ref(sink.elem_type());
    mark_ref(sink.final_response_type());
  });
  visitor.add_typedef_visitor(
      [&](const t_typedef& type) { mark_ref(type.type()); });
  visitor.add_const_visitor([&](const t_const& constant) {
    mark_ref(constant.type_ref());
    mark_value(constant.value(), mark_value);
  });
  visitor.add_service_visitor(
      [&](const t_service& service) { mark(service.extends()); });

  // All root definitions are retained. Included programs still have metadata,
  // so their structured annotations also contribute dependency edges.
  for (const auto& definition : root_program.definitions()) {
    mark(&definition);
  }
  std::unordered_set<const t_program*> visited_programs;
  auto mark_programs = [&](const t_program& program,
                           const auto& recurse) -> void {
    if (!visited_programs.insert(&program).second) {
      return;
    }
    mark_annotations(program);
    for (const auto* include : program.get_included_programs()) {
      recurse(*include, recurse);
    }
  };
  mark_programs(root_program, mark_programs);

  while (!pending.empty()) {
    const auto* node = pending.back();
    pending.pop_back();
    if (const auto* constant = dynamic_cast<const t_const*>(node)) {
      visitor(*constant);
    } else if (const auto* type = dynamic_cast<const t_type*>(node)) {
      type->visit([&](const auto& concrete) {
        using T = std::decay_t<decltype(concrete)>;
        if constexpr (
            std::is_base_of_v<t_interface, T> ||
            std::is_base_of_v<t_structured, T> ||
            std::is_same_v<T, t_typedef> || std::is_same_v<T, t_enum>) {
          visitor(concrete);
        }
      });
    }
  }

  return reachable;
}
} // namespace

type::Schema t_ast_generator::gen_schema(
    schematizer::options& schema_opts,
    source_manager& source_mgr,
    const t_program& root_program) {
  type::Schema ast;
  std::unordered_map<const t_program*, apache::thrift::type::ProgramId>
      program_index;
  std::unordered_map<apache::thrift::type::ProgramId, size_t> program_pos_index;
  std::unordered_map<const t_named*, apache::thrift::type::DefinitionId>
      definition_index;
  std::unordered_map<const t_named*, apache::thrift::type::DefinitionKey>
      definition_key_index;
  source_range_builder ranges{source_mgr, program_index};

  auto intern_value = [&](protocol::Value value, t_program* = nullptr) {
    return intern_schema_value(ast, schema_opts, std::move(value));
  };

  auto populate_defs = [&](const t_program& program) {
    auto& prog =
        ast.programs()->at(program_pos_index.at(program_index.at(&program)));
    auto& defs = prog.definitions().value();
    auto& defKeys = prog.definitionKeys().value();
    for (auto& def : program.definitions()) {
      if (def.generated() && !schema_opts.include_generated_) {
        continue;
      }
      if (schema_opts.pruned_ && !definition_index.contains(&def)) {
        continue;
      }
      if (!schema_opts.use_hash) {
        defs.push_back(definition_index.at(&def));
      }
      defKeys.push_back(definition_key_index.at(&def));
    }
  };

  if (!root_program.global_scope()->find_by_uri(
          "facebook.com/thrift/type/TypeUri")) {
    throw std::runtime_error(
        "thrift/lib/thrift/schema.thrift must be present in one of the include paths.");
  }

  schematizer schema_source(
      *root_program.global_scope(), source_mgr, schema_opts);
  schema_populator schema_defs{schema_source, intern_value};
  const_ast_visitor visitor;
  bool is_root_program = true;
  const auto pruning_set = schema_opts.pruned_
      ? reachable_definitions(root_program, schema_opts.include_generated_)
      : std::unordered_set<const t_named*>{};
  visitor.add_program_visitor([&](const t_program& program) {
    assert(!program_index.count(&program));

    auto& programs = *ast.programs();
    auto pos = programs.size();
    auto program_id = schema_opts.use_hash
        ? apache::thrift::type::ProgramId{schema_source.identify_program(
              program)}
        : position_to_id<apache::thrift::type::ProgramId>(pos);
    program_index[&program] = program_id;
    program_pos_index[program_id] = pos;
    programs.emplace_back(schema_defs.gen_schema(program));
    programs.back().id() = program_id;
    if (program.has_doc() && schema_opts.include_docs &&
        schema_opts.include_source_ranges) {
      programs.back().attrs()->docs()->sourceRange() =
          ranges.resolve(program.doc_range(), program);
    }

    auto was_root_program = std::exchange(is_root_program, false);
    for (auto* include : program.get_included_programs()) {
      // This could invalidate references into `programs`.
      if (!program_index.count(include)) {
        visitor(*include);
        populate_defs(*include);
      }
      programs.at(pos).includes().value().push_back(program_index.at(include));
    }
    is_root_program = was_root_program;

    // Double write to deprecated externed path. (T161963504)
    // The new path is populated in the Program struct by the schematizer.
    if (schema_opts.double_writes) {
      type::SourceInfo info;
      info.fileName() = source_mgr.found_include_file(program.path())
                            .value_or(program.path());

      for (const auto& [lang, incs] : program.language_includes()) {
        for (const auto& inc : incs) {
          info.languageIncludes()[lang].push_back(
              static_cast<type::ValueId>(intern_value(make_string_value(inc))));
        }
      }

      for (const auto& [lang, langNamespace] : program.namespaces()) {
        info.namespaces()[lang] = static_cast<type::ValueId>(
            intern_value(make_string_value(langNamespace->ns())));
      }

      ast.sources()[program_id] = std::move(info);
    }

    // Note: have to populate `definitions` after the visitor completes since it
    // visits the children after this lambda returns.
  });

  auto add_definition = [&](const auto& node, auto kind_ref_fn) {
    if (node.generated() && !schema_opts.include_generated_) {
      return;
    }
    auto key = schema_source.identify_definition(node);
    definition_key_index[&node] = key;
    if (!is_root_program &&
        (schema_opts.only_root_program_ ||
         (schema_opts.pruned_ && !pruning_set.contains(&node)))) {
      return;
    }
    auto& definitions = *ast.definitions();
    auto pos = definitions.size();
    definition_index[&node] =
        position_to_id<apache::thrift::type::DefinitionId>(pos);
    auto& def = kind_ref_fn(definitions.emplace_back()).ensure();
    def = schema_defs.gen_schema(node);
    if (schema_opts.include_source_ranges) {
      ranges.set(node, *def.attrs());
      ranges.set_children(node, def);
    }
    if (ast.definitionsMap()->count(key)) {
      throw std::runtime_error(
          fmt::format(
              "Duplicate definition key: {}",
              node.uri().empty() ? node.name() : node.uri()));
    }
    ast.definitionsMap()[std::move(key)] = definitions.back();
  };

#define THRIFT_ADD_VISITOR(kind)                                         \
  visitor.add_##kind##_visitor([&](const t_##kind& node) {               \
    add_definition(node, [](auto& def) { return def.kind##Def_ref(); }); \
  })
  THRIFT_ADD_VISITOR(service);
  THRIFT_ADD_VISITOR(interaction);
  THRIFT_ADD_VISITOR(struct);
  THRIFT_ADD_VISITOR(union);
  THRIFT_ADD_VISITOR(exception);
  THRIFT_ADD_VISITOR(typedef);
  THRIFT_ADD_VISITOR(enum);
  THRIFT_ADD_VISITOR(const);
#undef THRIFT_ADD_VISITOR

  // Populate identifier source range map if enabled.
  auto span = [&](t_type_ref ref) {
    auto combinator = [&](t_type_ref ref, auto& recurse) -> void {
      if (!ref || !schema_opts.source_ranges_ || !is_root_program) {
        return;
      }

      if (const auto* list_type = ref->try_as<t_list>()) {
        recurse(list_type->elem_type(), recurse);
      } else if (const auto* set_type = ref->try_as<t_set>()) {
        recurse(set_type->elem_type(), recurse);
      } else if (const auto* map_type = ref->try_as<t_map>()) {
        recurse(map_type->key_type(), recurse);
        recurse(map_type->val_type(), recurse);
      } else if (ref->is<t_primitive_type>()) {
      } else {
        try {
          type::IdentifierRef ident;
          ident.range() = ranges.resolve(ref.src_range(), root_program);
          if (const auto& uri = ref->uri(); !uri.empty()) {
            ident.uri()->uri_ref() = uri;
          } else {
            ident.uri()->scopedName_ref() = ref->get_scoped_name();
          }
          ast.identifierSourceRanges()->push_back(std::move(ident));
        } catch (const std::invalid_argument&) {
          fmt::print(
              stderr, "No source range set for reference to {}\n", ref->name());
        }
      }
    };
    return combinator(ref, combinator);
  };

  auto const_spans = [&](const t_const_value* val) {
    auto combinator = [&](const t_const_value* val, auto recurse) -> void {
      if (!val || !schema_opts.source_ranges_ || !is_root_program) {
        return;
      }
      if (auto rng = val->ref_range(); rng.begin != source_location{}) {
        try {
          type::IdentifierRef ident;
          ident.range() = ranges.resolve(rng, root_program);
          if (auto enum_owner = val->get_enum()) {
            if (const auto& uri = enum_owner->uri(); !uri.empty()) {
              ident.uri()->uri_ref() = uri;
            } else {
              ident.uri()->scopedName_ref() =
                  enum_owner->program()->scoped_name(*enum_owner);
            }
            ident.enumValue() = val->get_owner()->name();
            ast.identifierSourceRanges()->push_back(std::move(ident));
          } else if (auto owner = val->get_owner()) {
            if (const auto& uri = owner->uri(); !uri.empty()) {
              ident.uri()->uri_ref() = uri;
            } else {
              ident.uri()->scopedName_ref() =
                  owner->program()->scoped_name(*owner);
            }
            ast.identifierSourceRanges()->push_back(std::move(ident));
          } else {
            // Const used before being defined. The compiler already emitted a
            // warning so do nothing.
          }
        } catch (const std::invalid_argument&) {
          fmt::print(
              stderr,
              "No source range set for reference to {}\n",
              val->get_owner() ? val->get_owner()->name()
                               : "unnamed const val");
        }
      } else if (val->kind() == t_const_value::CV_LIST) {
        for (auto item : val->get_list()) {
          recurse(item, recurse);
        }
      } else if (val->kind() == t_const_value::CV_MAP) {
        for (auto [k, v] : val->get_map()) {
          recurse(k, recurse);
          recurse(v, recurse);
        }
      }
    };
    combinator(val, combinator);
  };

  visitor.add_field_visitor([&](const t_field& node) {
    span(node.type());
    const_spans(node.default_value());
  });
  visitor.add_function_visitor([&](const t_function& node) {
    span(node.return_type());
    if (auto stream_type = node.stream()) {
      span(stream_type->elem_type());
      for (const auto& exn : get_elems(stream_type->exceptions())) {
        span(exn.type());
      }
    } else if (auto sink_type = node.sink()) {
      span(sink_type->elem_type());
      for (const auto& exn : get_elems(sink_type->sink_exceptions())) {
        span(exn.type());
      }
      span(sink_type->final_response_type());
      for (const auto& exn :
           get_elems(sink_type->final_response_exceptions())) {
        span(exn.type());
      }
    }

    for (const auto& param : node.params().fields()) {
      span(param.type());
      const_spans(param.default_value());
    }
    for (const auto& exn : get_elems(node.exceptions())) {
      span(exn.type());
    }
  });
  visitor.add_typedef_visitor(
      [&](const t_typedef& node) { span(node.type()); });
  visitor.add_service_visitor([&](const t_service& node) {
    if (auto extends = node.extends()) {
      span({*extends, node.extends_range()});
    }
  });
  visitor.add_const_visitor([&](const t_const& node) {
    if (node.generated()) {
      return;
    }
    span(node.type_ref());
    const_spans(node.value());
  });

  visitor(root_program);
  populate_defs(root_program);
  if (schema_opts.use_hash) {
    ast.definitions()->clear();
  }
  if (schema_opts.source_ranges_) {
    for (auto inc : root_program.includes()) {
      type::IncludeRef ident;
      ident.range() = ranges.resolve(inc->str_range(), root_program);
      ident.target() = program_index.at(inc->get_program());
      ast.includeSourceRanges()->push_back(std::move(ident));
    }
  }

  return ast;
}

namespace {
template <typename Writer>
struct SortingProtocolWriter : Writer {
  static constexpr KeyOrder keyOrder() { return KeyOrder::NativeAscending; }
};

// With ordered container values the plain writer is still deterministic in
// opt builds, where F14 does not perturb iteration order: protocol.Value's map
// and set iterate in IDL order, object members in F14NodeMap's hash order, and
// every other map in the schema is a std::map. Member order carries nothing:
// codegen writes a struct literal in the struct's declaration order. Debug
// output remains sorted because F14 iteration order is not portable there.
template <typename Writer>
std::string serialize_schema(
    const type::Schema& ast, const schematizer::options& opts) {
  return opts.ordered_container_values_
      ? serialize<Writer>(ast)
      : serialize<SortingProtocolWriter<Writer>>(ast);
}
} // namespace

void t_ast_generator::generate_program() {
  std::filesystem::create_directory(get_out_dir());
  std::string fname = fmt::format("{}/{}.ast", get_out_dir(), program_->name());
  f_out_.open(fname.c_str(), std::ios::out | std::ios::binary);

  auto ast = gen_schema(schema_opts_, source_mgr_, *program_);

  switch (protocol_) {
    case ast_protocol::json:
      f_out_ << serialize_schema<SimpleJSONProtocolWriter>(ast, schema_opts_);
      break;
    case ast_protocol::debug:
      f_out_ << serialize<SortingProtocolWriter<DebugProtocolWriter>>(ast);
      break;
    case ast_protocol::compact:
      f_out_ << serialize_schema<CompactProtocolWriter>(ast, schema_opts_);
      break;
    case ast_protocol::binary:
      f_out_ << serialize_schema<BinaryProtocolWriter>(ast, schema_opts_);
      break;
  }
  f_out_.close();
}

THRIFT_REGISTER_GENERATOR(
    ast,
    "AST",
    R"(protocol:          Which of [json|debug|compact] protocols to use for serialization.
include_generated: Enables schematization of generated (patch) types.
source_ranges:     Enables population of the identifier source range map.
no_backcompat:     Disables double writes (breaking changes possible!).
use_hash:          Uses definitionKey in typeUri and instead of extern ids.
                   (Required for use with the SyntaxGraph API)
root_program_only: Only schematize the root program.
pruned:            Only schematize the root program and definitions reachable from it.
ordered_container_values: Writes map and set values in IDL order, except in
                          debug output, which remains sorted. Also writes an
                          integer literal given a floating-point type as an
                          integer value.)");

namespace {
std::string gen_schema(
    schematizer::options& schema_opts,
    source_manager& source_mgr,
    const t_program& root_program) {
  auto schema =
      t_ast_generator::gen_schema(schema_opts, source_mgr, root_program);
  auto serialized =
      serialize<SortingProtocolWriter<CompactProtocolWriter>>(schema);
  auto compressed = folly::compression::getCodec(
                        folly::compression::CodecType::ZSTD,
                        folly::compression::COMPRESSION_LEVEL_BEST)
                        ->compress(serialized);
  return compressed;
}

static bool register_schema_generation = []() {
  detail::pluggable_functions().set<detail::get_schema_tag>(gen_schema);
  return true;
}();
} // namespace

namespace detail {
type::Schema gen_schema(
    schematizer::options& schema_opts,
    source_manager& source_mgr,
    const t_program& root_program) {
  return t_ast_generator::gen_schema(schema_opts, source_mgr, root_program);
}
} // namespace detail
} // namespace apache::thrift::compiler

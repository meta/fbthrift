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

#include <algorithm>
#include <deque>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include <fmt/core.h>

#include <thrift/compiler/ast/t_enum.h>
#include <thrift/compiler/ast/t_field.h>
#include <thrift/compiler/ast/t_list.h>
#include <thrift/compiler/ast/t_map.h>
#include <thrift/compiler/ast/t_primitive_type.h>
#include <thrift/compiler/ast/t_program.h>
#include <thrift/compiler/ast/t_set.h>
#include <thrift/compiler/ast/t_struct.h>
#include <thrift/compiler/ast/t_structured.h>
#include <thrift/compiler/ast/t_typedef.h>
#include <thrift/compiler/ast/t_union.h>
#include <thrift/compiler/ast/uri.h>
#include <thrift/compiler/generate/rust/uri.h>
#include <thrift/compiler/generate/rust/util.h>
#include <thrift/compiler/generate/t_whisker_generator.h>
#include <thrift/compiler/generate/templates.h>

namespace apache::thrift::compiler::rust {

namespace {

constexpr std::string_view kRuntimeCrate = "::fbthrift_safe_patch";
constexpr std::string_view kStaticPatchMod =
    "::fbthrift_safe_patch::static_patch";
constexpr std::string_view kAnyStructUri = "facebook.com/thrift/type/AnyStruct";
constexpr std::string_view kThriftTypePackage = "facebook.com/thrift/type";

std::string replace_dashes(std::string_view input) {
  std::string out(input);
  std::replace(out.begin(), out.end(), '-', '_');
  return out;
}

std::string strip_raw_prefix(std::string_view ident) {
  if (ident.starts_with("r#")) {
    ident.remove_prefix(2);
  }
  return std::string(ident);
}

std::optional<std::string> rust_name_override(const t_named& node) {
  if (const t_const* ann =
          node.find_structured_annotation_or_null(kRustNameUri)) {
    std::string val = get_annotation_property_string(ann, "name");
    if (!val.empty()) {
      return val;
    }
  }
  if (const std::string* val =
          node.find_unstructured_annotation_or_null("rust.name");
      val != nullptr && !val->empty()) {
    return *val;
  }
  return std::nullopt;
}

std::optional<std::string> custom_rust_type_override(const t_named& node) {
  if (const t_const* ann =
          node.find_structured_annotation_or_null(kRustTypeUri)) {
    std::string val = get_annotation_property_string(ann, "name");
    if (!val.empty()) {
      return val;
    }
  }
  if (const std::string* val =
          node.find_unstructured_annotation_or_null("rust.type");
      val != nullptr && !val->empty()) {
    return *val;
  }
  return std::nullopt;
}

bool has_rust_box(const t_named& node) {
  return node.has_structured_annotation(kRustBoxUri) ||
      node.has_unstructured_annotation("rust.box") ||
      node.has_structured_annotation(kBoxUri) ||
      node.has_unstructured_annotation("thrift.box");
}

bool has_rust_newtype(const t_named& node) {
  return node.has_structured_annotation(kRustNewTypeUri) ||
      node.has_unstructured_annotation("rust.newtype");
}

bool has_assign_only_patch(const t_named& node) {
  return node.has_structured_annotation(kAssignOnlyPatchUri);
}

bool is_any_struct(const t_structured& s) {
  if (s.uri() == kAnyStructUri) {
    return true;
  }
  return s.name() == "AnyStruct" && s.program() != nullptr &&
      s.program()->package().name() == kThriftTypePackage;
}

std::string rust_type_ident(const t_named& node) {
  std::string raw = rust_name_override(node).value_or(node.name());
  if (raw.starts_with("r#")) {
    return raw;
  }
  return mangle_type(raw);
}

std::string rust_type_ident_stem(const t_named& node) {
  return strip_raw_prefix(rust_type_ident(node));
}

std::string rust_field_ident(const t_field& field) {
  std::string raw = rust_name_override(field).value_or(field.name());
  if (raw.starts_with("r#")) {
    return raw;
  }
  return mangle(raw);
}

std::string rust_field_method_suffix(const t_field& field) {
  return strip_raw_prefix(rust_name_override(field).value_or(field.name()));
}

std::string first_namespace_segment(const t_program& program) {
  const std::string ns = program.get_namespace("rust");
  if (ns.empty()) {
    return program.name();
  }
  const std::size_t dot = ns.find('.');
  return dot == std::string::npos ? ns : ns.substr(0, dot);
}

struct rust_patch_options {
  const t_program* root_program = nullptr;
  std::string types_crate;
  std::optional<std::string> safe_patch_crate;
  bool types_multifile_mode = false;
  bool patch_multifile_mode = false;
  rust_crate_index types_index;
  rust_crate_index patch_index;
  std::string namespace_rust;

  std::string types_crate_path(const t_program* prog) const {
    if (prog == root_program) {
      if (types_multifile_mode) {
        return fmt::format(
            "::{}::{}", types_crate, multifile_module_name(prog));
      }
      return fmt::format("::{}", types_crate);
    }
    if (const rust_crate* entry = types_index.find(prog)) {
      if (entry->dependency_path.empty()) {
        if (entry->multifile) {
          return fmt::format(
              "::{}::{}", types_crate, multifile_module_name(prog));
        }
        return fmt::format("::{}", types_crate);
      }
      std::string path;
      for (const std::string& dep : entry->dependency_path) {
        path += path.empty() ? "::" : "::dependencies::";
        path += mangle_crate_name(dep);
      }
      if (entry->multifile) {
        path += "::" + multifile_module_name(prog);
      }
      return path;
    }
    return fmt::format(
        "::{}__types", mangle_crate_name(first_namespace_segment(*prog)));
  }

  std::string patch_crate_path(const t_program* prog) const {
    if (prog == root_program) {
      if (patch_multifile_mode) {
        return fmt::format("crate::{}", multifile_module_name(prog));
      }
      return "crate";
    }
    if (const rust_crate* entry = patch_index.find(prog)) {
      if (entry->dependency_path.empty()) {
        if (entry->multifile) {
          return fmt::format("crate::{}", multifile_module_name(prog));
        }
        return "crate";
      }
      std::string path;
      for (const std::string& dep : entry->dependency_path) {
        path += path.empty() ? "::" : "::dependencies::";
        path += mangle_crate_name(dep);
      }
      if (entry->multifile) {
        path += "::" + multifile_module_name(prog);
      }
      return path;
    }
    return fmt::format(
        "::{}_patch", mangle_crate_name(first_namespace_segment(*prog)));
  }

  std::optional<std::string> safe_patch_struct_path(
      const t_program* prog, const std::string& thrift_name) const {
    if (!safe_patch_crate.has_value()) {
      return std::nullopt;
    }
    std::string base;
    if (types_multifile_mode) {
      const std::string ns = prog->get_namespace("rust");
      const std::size_t dot = ns.find('.');
      std::string submod = dot != std::string::npos
          ? mangle(ns.substr(dot + 1) + "_gen_safe_patch")
          : mangle("gen_safe_patch_" + prog->name());
      base = fmt::format("::{}::{}", *safe_patch_crate, submod);
    } else {
      base = fmt::format("::{}", *safe_patch_crate);
    }
    return fmt::format("{}::{}SafePatch", base, thrift_name);
  }
};

struct static_type_info {
  std::string rust_type;
  std::string codec_type;
  std::string patch_type;
  bool box_in_enum = false;
};

static_type_info resolve_static_type(
    const rust_patch_options& opts, const t_type& ty, bool in_ordered_key) {
  if (const auto* prim = ty.try_as<t_primitive_type>()) {
    switch (prim->primitive_type()) {
      case t_primitive_type::type::t_bool:
        return {
            "::std::primitive::bool",
            fmt::format(
                "{}::PrimitiveCodec<::std::primitive::bool>", kStaticPatchMod),
            fmt::format("{}::BoolPatch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_byte:
        return {
            "::std::primitive::i8",
            fmt::format(
                "{}::PrimitiveCodec<::std::primitive::i8>", kStaticPatchMod),
            fmt::format("{}::BytePatch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_i16:
        return {
            "::std::primitive::i16",
            fmt::format(
                "{}::PrimitiveCodec<::std::primitive::i16>", kStaticPatchMod),
            fmt::format("{}::I16Patch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_i32:
        return {
            "::std::primitive::i32",
            fmt::format(
                "{}::PrimitiveCodec<::std::primitive::i32>", kStaticPatchMod),
            fmt::format("{}::I32Patch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_i64:
        return {
            "::std::primitive::i64",
            fmt::format(
                "{}::PrimitiveCodec<::std::primitive::i64>", kStaticPatchMod),
            fmt::format("{}::I64Patch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_float: {
        std::string rty = in_ordered_key
            ? "::fbthrift::export::OrderedFloat<::std::primitive::f32>"
            : "::std::primitive::f32";
        return {
            rty,
            fmt::format("{}::PrimitiveCodec<{}>", kStaticPatchMod, rty),
            fmt::format("{}::FloatPatch", kRuntimeCrate),
            false,
        };
      }
      case t_primitive_type::type::t_double: {
        std::string rty = in_ordered_key
            ? "::fbthrift::export::OrderedFloat<::std::primitive::f64>"
            : "::std::primitive::f64";
        return {
            rty,
            fmt::format("{}::PrimitiveCodec<{}>", kStaticPatchMod, rty),
            fmt::format("{}::DoublePatch", kRuntimeCrate),
            false,
        };
      }
      case t_primitive_type::type::t_string:
        return {
            "::std::string::String",
            fmt::format(
                "{}::PrimitiveCodec<::std::string::String>", kStaticPatchMod),
            fmt::format("{}::StringPatch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_binary:
        return {
            "::std::vec::Vec<::std::primitive::u8>",
            fmt::format(
                "{}::PrimitiveCodec<::std::vec::Vec<::std::primitive::u8>>",
                kStaticPatchMod),
            fmt::format("{}::BinaryPatch", kRuntimeCrate),
            false,
        };
      case t_primitive_type::type::t_void:
        throw std::runtime_error("unsupported void type in rust_patch");
    }
  }

  if (const auto* list_ty = ty.try_as<t_list>()) {
    const static_type_info inner =
        resolve_static_type(opts, list_ty->elem_type().deref(), in_ordered_key);
    return {
        fmt::format("::std::vec::Vec<{}>", inner.rust_type),
        fmt::format("{}::ListCodec<{}>", kStaticPatchMod, inner.codec_type),
        fmt::format(
            "{}::StaticListPatch<{}>", kStaticPatchMod, inner.codec_type),
        true,
    };
  }

  if (const auto* set_ty = ty.try_as<t_set>()) {
    const static_type_info inner =
        resolve_static_type(opts, set_ty->elem_type().deref(), true);
    return {
        fmt::format("::std::collections::BTreeSet<{}>", inner.rust_type),
        fmt::format("{}::SetCodec<{}>", kStaticPatchMod, inner.codec_type),
        fmt::format(
            "{}::StaticSetPatch<{}>", kStaticPatchMod, inner.codec_type),
        true,
    };
  }

  if (const auto* map_ty = ty.try_as<t_map>()) {
    const static_type_info key =
        resolve_static_type(opts, map_ty->key_type().deref(), true);
    const static_type_info val =
        resolve_static_type(opts, map_ty->val_type().deref(), in_ordered_key);
    return {
        fmt::format(
            "::std::collections::BTreeMap<{}, {}>",
            key.rust_type,
            val.rust_type),
        fmt::format(
            "{}::MapCodec<{}, {}>",
            kStaticPatchMod,
            key.codec_type,
            val.codec_type),
        fmt::format(
            "{}::StaticMapPatch<{}, {}, {}>",
            kStaticPatchMod,
            key.codec_type,
            val.codec_type,
            val.patch_type),
        true,
    };
  }

  if (const auto* enum_ty = ty.try_as<t_enum>()) {
    const std::string rust_path = fmt::format(
        "{}::{}",
        opts.types_crate_path(enum_ty->program()),
        rust_type_ident(*enum_ty));
    return {
        rust_path,
        fmt::format("{}::ThriftEnumCodec<{}>", kStaticPatchMod, rust_path),
        fmt::format("{}::StaticEnumPatch<{}>", kStaticPatchMod, rust_path),
        false,
    };
  }

  if (const auto* structured = ty.try_as<t_structured>()) {
    if (is_any_struct(*structured)) {
      return {
          fmt::format("{}::ThriftAny", kRuntimeCrate),
          fmt::format(
              "{}::ThriftStructCodec<{}::ThriftAny>",
              kStaticPatchMod,
              kRuntimeCrate),
          fmt::format("{}::StaticAnyPatch", kStaticPatchMod),
          true,
      };
    }
    const std::string rust_path = fmt::format(
        "{}::{}",
        opts.types_crate_path(structured->program()),
        rust_type_ident(*structured));
    const std::string patch_base = opts.patch_crate_path(structured->program());
    return {
        rust_path,
        fmt::format("{}::ThriftStructCodec<{}>", kStaticPatchMod, rust_path),
        fmt::format(
            "{}::__field_patches::{}Patch",
            patch_base,
            rust_type_ident_stem(*structured)),
        true,
    };
  }

  if (const auto* td = ty.try_as<t_typedef>()) {
    if (auto custom = custom_rust_type_override(*td)) {
      throw std::runtime_error(
          fmt::format(
              "typedef '{}' uses unsupported @rust.Type override '{}' in rust_patch",
              td->name(),
              *custom));
    }
    if (has_rust_newtype(*td)) {
      const std::string rust_path = fmt::format(
          "{}::{}", opts.types_crate_path(td->program()), rust_type_ident(*td));
      const std::string patch_base = opts.patch_crate_path(td->program());
      const std::string stem = rust_type_ident_stem(*td);
      return {
          rust_path,
          fmt::format("{}::__patch_markers::{}Codec", patch_base, stem),
          fmt::format("{}::__patch_markers::{}Patch", patch_base, stem),
          false,
      };
    }
    return resolve_static_type(opts, td->type().deref(), in_ordered_key);
  }

  throw std::runtime_error(
      fmt::format("unsupported field type '{}' in rust_patch", ty.name()));
}

void enqueue_type_defs(
    const t_type& ty,
    std::unordered_set<const t_named*>& visited,
    std::deque<const t_named*>& queue) {
  if (const auto* s = ty.try_as<t_structured>()) {
    if (visited.insert(s).second) {
      queue.push_back(s);
    }
  } else if (const auto* td = ty.try_as<t_typedef>()) {
    if (visited.insert(td).second) {
      queue.push_back(td);
    }
  } else if (const auto* list_ty = ty.try_as<t_list>()) {
    enqueue_type_defs(list_ty->elem_type().deref(), visited, queue);
  } else if (const auto* set_ty = ty.try_as<t_set>()) {
    enqueue_type_defs(set_ty->elem_type().deref(), visited, queue);
  } else if (const auto* map_ty = ty.try_as<t_map>()) {
    enqueue_type_defs(map_ty->key_type().deref(), visited, queue);
    enqueue_type_defs(map_ty->val_type().deref(), visited, queue);
  }
}

std::vector<const t_structured*> select_root_definitions(
    const t_program& program) {
  std::vector<const t_structured*> candidates;
  bool selective = false;
  for (const t_structured* s : program.structured_definitions()) {
    if (!s->is<t_struct>() && !s->is<t_union>()) {
      continue;
    }
    candidates.push_back(s);
    if (s->has_structured_annotation(kGeneratePatchNewUri)) {
      selective = true;
    }
  }
  if (!selective) {
    return candidates;
  }
  std::vector<const t_structured*> selected;
  for (const t_structured* s : candidates) {
    if (s->has_structured_annotation(kGeneratePatchNewUri)) {
      selected.push_back(s);
    }
  }
  return selected;
}

whisker::object build_field_object(
    const rust_patch_options& opts, const t_field& field, bool is_union) {
  if (auto custom = custom_rust_type_override(field)) {
    throw std::runtime_error(
        fmt::format(
            "field '{}' uses unsupported @rust.Type override '{}' in rust_patch",
            field.name(),
            *custom));
  }
  static_type_info info =
      resolve_static_type(opts, field.type().deref(), false);
  if (has_rust_box(field)) {
    info = {
        fmt::format("::std::boxed::Box<{}>", info.rust_type),
        fmt::format("{}::BoxCodec<{}>", kStaticPatchMod, info.codec_type),
        fmt::format("{}::StaticBoxPatch<{}>", kStaticPatchMod, info.patch_type),
        false,
    };
  }
  const bool assign_only = has_assign_only_patch(field);
  if (assign_only) {
    info.patch_type = fmt::format(
        "{}::StaticAssignOnlyPatch<{}>", kStaticPatchMod, info.codec_type);
    info.box_in_enum = true;
  }
  const bool is_optional =
      !is_union && field.qualifier() == t_field_qualifier::optional;
  const bool is_terse =
      !is_union && field.qualifier() == t_field_qualifier::terse;
  const bool accepts_ensure_value = is_union || is_optional;
  const int16_t fid = field.id();
  std::string variant = fid < 0
      ? fmt::format("Neg{}", -static_cast<int32_t>(fid))
      : fmt::format("F{}", fid);

  return whisker::make::map({
      {"fid", whisker::make::string(std::to_string(fid))},
      {"variant", whisker::make::string(std::move(variant))},
      {"rust_field", whisker::make::string(rust_field_ident(field))},
      {"method_suffix", whisker::make::string(rust_field_method_suffix(field))},
      {"is_optional?", whisker::make::boolean(is_optional)},
      {"is_terse?", whisker::make::boolean(is_terse)},
      {"accepts_ensure_value?", whisker::make::boolean(accepts_ensure_value)},
      {"assign_only?", whisker::make::boolean(assign_only)},
      {"rust_type", whisker::make::string(std::move(info.rust_type))},
      {"codec_type", whisker::make::string(std::move(info.codec_type))},
      {"patch_type", whisker::make::string(std::move(info.patch_type))},
      {"box_in_enum?", whisker::make::boolean(info.box_in_enum)},
  });
}

whisker::object build_newtype_object(
    const rust_patch_options& opts, const t_typedef& td) {
  const static_type_info inner =
      resolve_static_type(opts, td.type().deref(), false);
  const std::string rust_path = fmt::format(
      "{}::{}", opts.types_crate_path(opts.root_program), rust_type_ident(td));
  return whisker::make::map({
      {"ident", whisker::make::string(rust_type_ident_stem(td))},
      {"rust_path", whisker::make::string(rust_path)},
      {"inner_codec_type", whisker::make::string(inner.codec_type)},
      {"inner_patch_type", whisker::make::string(inner.patch_type)},
  });
}

whisker::object build_structured_object(
    const rust_patch_options& opts, const t_structured& s) {
  const bool is_union = s.is<t_union>();
  const bool assign_only = has_assign_only_patch(s);
  const std::string rust_path = fmt::format(
      "{}::{}", opts.types_crate_path(opts.root_program), rust_type_ident(s));
  const auto sp_path = opts.safe_patch_struct_path(opts.root_program, s.name());

  whisker::array::raw fields;
  if (!assign_only) {
    fields.reserve(s.fields().size());
    for (const t_field& field : s.fields()) {
      fields.push_back(build_field_object(opts, field, is_union));
    }
  }

  return whisker::make::map({
      {"ident", whisker::make::string(rust_type_ident_stem(s))},
      {"rust_path", whisker::make::string(rust_path)},
      {"is_union?", whisker::make::boolean(is_union)},
      {"ensure_op",
       whisker::make::string(is_union ? "EnsureUnion" : "EnsureStruct")},
      {"dynamic_kind",
       whisker::make::string(is_union ? "UnionPatch" : "StructPatch")},
      {"has_uri?", whisker::make::boolean(!s.uri().empty())},
      {"has_safe_patch_struct?", whisker::make::boolean(sp_path.has_value())},
      {"safe_patch_struct_path", whisker::make::string(sp_path.value_or(""))},
      {"has_fields?", whisker::make::boolean(!fields.empty())},
      {"fields", whisker::make::array(std::move(fields))},
  });
}

class t_rust_patch_generator : public t_whisker_generator {
 public:
  using t_whisker_generator::t_whisker_generator;

  const std::set<std::string_view>& supported_options() const override {
    static const std::set<std::string_view> kOptions = {
        "crate_name",
        "cratemap",
        "default_crate_name",
        "patch_cratemap",
        "safe_patch_crate",
        "standalone",
        "types_crate",
    };
    return kOptions;
  }

  std::string template_prefix() const override { return "rust_patch"; }

  whisker::source_manager template_source_manager() const final {
    return whisker::source_manager{
        std::make_unique<in_memory_source_manager_backend>(
            create_templates_by_path())};
  }

  void process_options(
      const std::map<std::string, std::string>& options) override {
    t_whisker_generator::process_options(options);
    out_dir_base_ = "gen-rust-patch";
    options_.root_program = program_;

    if (auto cratemap_path = get_compiler_option("cratemap");
        cratemap_path && !cratemap_path->empty()) {
      auto map = load_crate_map(std::string(*cratemap_path));
      options_.types_multifile_mode = map.multifile_mode;
      options_.types_index =
          rust_crate_index(program_, std::move(map.cratemap));
    }
    if (auto patch_cratemap_path = get_compiler_option("patch_cratemap");
        patch_cratemap_path && !patch_cratemap_path->empty()) {
      auto map = load_crate_map(std::string(*patch_cratemap_path));
      options_.patch_multifile_mode = map.multifile_mode;
      options_.patch_index =
          rust_crate_index(program_, std::move(map.cratemap));
    }

    if (auto tc = get_compiler_option("types_crate"); tc && !tc->empty()) {
      options_.types_crate = replace_dashes(*tc);
    } else {
      const std::string ns = program_->get_namespace("rust");
      if (!ns.empty()) {
        options_.types_crate = first_namespace_segment(*program_);
      } else {
        options_.types_crate = mangle_crate_name(program_->name()) + "__types";
      }
    }

    if (!has_compiler_option("standalone")) {
      if (auto sp = get_compiler_option("safe_patch_crate");
          sp && !sp->empty()) {
        options_.safe_patch_crate = replace_dashes(*sp);
      } else {
        options_.safe_patch_crate = "safe_patch_types";
      }
    }

    options_.namespace_rust = resolve_patch_namespace();
  }

  void generate_program() override {
    const std::vector<const t_structured*> selected_roots =
        select_root_definitions(*program_);

    std::unordered_set<const t_named*> visited;
    std::deque<const t_named*> queue;
    for (const t_structured* s : selected_roots) {
      if (visited.insert(s).second) {
        queue.push_back(s);
      }
    }
    while (!queue.empty()) {
      const t_named* node = queue.front();
      queue.pop_front();
      if (const auto* s = dynamic_cast<const t_structured*>(node)) {
        if (has_assign_only_patch(*s)) {
          continue;
        }
        for (const t_field& f : s->fields()) {
          enqueue_type_defs(f.type().deref(), visited, queue);
        }
      } else if (const auto* td = dynamic_cast<const t_typedef*>(node)) {
        enqueue_type_defs(td->type().deref(), visited, queue);
      }
    }

    // Emit __patch_markers and __field_patches for every compatible local
    // definition so downstream programs including this file can reference them
    // even when this file has no structs of its own or uses @GeneratePatchNew
    // selectively. Reachable definitions fail loudly on unsupported
    // annotations; unreferenced non-selected definitions with unsupported
    // overrides are skipped.
    whisker::array::raw newtypes;
    for (const t_typedef* td : program_->typedefs()) {
      if (!has_rust_newtype(*td)) {
        continue;
      }
      if (visited.contains(td)) {
        newtypes.push_back(build_newtype_object(options_, *td));
      } else {
        try {
          newtypes.push_back(build_newtype_object(options_, *td));
        } catch (const std::runtime_error&) {
        }
      }
    }

    whisker::array::raw structured_defs;
    for (const t_structured* s : program_->structured_definitions()) {
      if (!s->is<t_struct>() && !s->is<t_union>()) {
        continue;
      }
      if (visited.contains(s)) {
        structured_defs.push_back(build_structured_object(options_, *s));
      } else {
        try {
          structured_defs.push_back(build_structured_object(options_, *s));
        } catch (const std::runtime_error&) {
        }
      }
    }

    whisker::array::raw roots_arr;
    roots_arr.reserve(selected_roots.size());
    for (const t_structured* s : selected_roots) {
      roots_arr.push_back(
          whisker::make::map({
              {"ident", whisker::make::string(rust_type_ident_stem(*s))},
          }));
    }

    whisker::object context = whisker::make::map({
        {"newtypes", whisker::make::array(std::move(newtypes))},
        {"structured_defs", whisker::make::array(std::move(structured_defs))},
        {"selected_roots", whisker::make::array(std::move(roots_arr))},
        {"namespace_rust", whisker::make::string(options_.namespace_rust)},
    });

    t_whisker_generator::render_to_file("patch.rs", "patch.rs", context);
    t_whisker_generator::render_to_file(
        "namespace-rust", "namespace-rust", context);
  }

 private:
  std::string resolve_patch_namespace() const {
    if (auto cn = get_compiler_option("crate_name"); cn && !cn->empty()) {
      return std::string(*cn);
    }
    const std::string ns = program_->get_namespace("rust");
    if (!ns.empty()) {
      const std::size_t dot = ns.find('.');
      if (options_.patch_multifile_mode && dot != std::string::npos &&
          ns.find('.', dot + 1) == std::string::npos) {
        return fmt::format(
            "{}_patch.{}", ns.substr(0, dot), ns.substr(dot + 1));
      }
      return first_namespace_segment(*program_) + "_patch";
    }
    if (auto dcn = get_compiler_option("default_crate_name");
        dcn && !dcn->empty()) {
      return std::string(*dcn);
    }
    return mangle_crate_name(program_->name()) + "_patch";
  }

  rust_patch_options options_;
};

} // namespace

THRIFT_REGISTER_GENERATOR(
    rust_patch,
    "Rust patch",
    R"(cratemap=map:          Mapping file from Thrift files to Rust types crate names
patch_cratemap=map:    Mapping file from Thrift files to Rust patch crate names
types_crate=:          Crate name used to refer to the sibling Rust types crate
safe_patch_crate=:     Crate name used to refer to the sibling gen_safe_patch Rust crate
crate_name=:           Override crate name written to namespace-rust
default_crate_name=:   Fallback crate name when namespace rust is absent
standalone:            Omit to_safe_patch/from_safe_patch methods that depend on gen_safe_patch)");

} // namespace apache::thrift::compiler::rust

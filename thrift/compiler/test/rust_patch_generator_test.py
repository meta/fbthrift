# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# pyre-strict

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


def _thrift_bin() -> str:
    return os.environ["THRIFT_COMPILER"]


def _implicit_includes() -> str:
    return os.environ["IMPLICIT_INCLUDES"]


class RustPatchGeneratorTest(unittest.TestCase):
    def _run_gen(
        self,
        tmp: Path,
        thrift_name: str,
        thrift_src: str,
        gen_opts: str = "",
        extra_files: dict[str, str] | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        if extra_files:
            for rel, content in extra_files.items():
                p = tmp / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(content, encoding="utf-8")
        thrift_file = tmp / thrift_name
        thrift_file.parent.mkdir(parents=True, exist_ok=True)
        thrift_file.write_text(thrift_src, encoding="utf-8")
        gen_arg = f"rust_patch:{gen_opts}" if gen_opts else "rust_patch"
        return subprocess.run(
            [
                _thrift_bin(),
                "--gen",
                gen_arg,
                "-I",
                str(tmp),
                "-I",
                _implicit_includes(),
                "-o",
                str(tmp),
                str(thrift_file),
            ],
            check=check,
            capture_output=True,
            text=True,
        )

    def test_generates_struct_union_newtype_and_safe_patch_methods(self) -> None:
        thrift_src = """
include "thrift/annotation/rust.thrift"
include "thrift/annotation/thrift.thrift"

package "facebook.com/thrift/test/rust_patch"
namespace rust demo_types

@rust.NewType
typedef i64 UserId

enum Status {
  UNKNOWN = 0,
  ACTIVE = 1,
}

struct Item {
  1: UserId id;
  2: optional string name;
  3: Status status;
  4: list<i32> scores;
  5: set<string> tags;
  6: map<string, i64> counts;
  @thrift.Box
  7: optional Item next;
}

union Payload {
  1: i32 num;
  2: Item item;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            self._run_gen(
                tmp,
                "demo.thrift",
                thrift_src,
                gen_opts="types_crate=demo_types,safe_patch_crate=gen_safe_patch_demo",
            )
            patch_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(encoding="utf-8")
            ns = (
                (tmp / "gen-rust-patch" / "namespace-rust")
                .read_text(encoding="utf-8")
                .strip()
            )

        self.assertEqual(ns, "demo_types_patch")
        self.assertIn("pub struct UserIdCodec;", patch_rs)
        self.assertIn(
            "pub struct UserIdPatch(pub ::fbthrift_safe_patch::I64Patch);", patch_rs
        )
        self.assertIn("pub struct ItemPatch {", patch_rs)
        self.assertIn("pub struct PayloadPatch {", patch_rs)
        self.assertIn("pub use self::__field_patches::ItemPatch;", patch_rs)
        self.assertIn("pub use self::__field_patches::PayloadPatch;", patch_rs)
        self.assertIn(
            "pub fn to_safe_patch(&self) -> ::gen_safe_patch_demo::ItemSafePatch",
            patch_rs,
        )
        self.assertIn("pub fn to_safe_patch_any(&self)", patch_rs)
        self.assertIn("pub fn apply_to_compact_chunks<'a>", patch_rs)
        self.assertIn("pub fn patch_next(&mut self)", patch_rs)
        self.assertIn("::fbthrift_safe_patch::static_patch::StaticBoxPatch<", patch_rs)
        self.assertIn("::fbthrift_safe_patch::PatchOp::EnsureUnion", patch_rs)
        self.assertIn("::fbthrift_safe_patch::PatchOp::EnsureStruct", patch_rs)

    def test_standalone_omits_safe_patch_struct_methods(self) -> None:
        thrift_src = """
struct Simple {
  1: i32 x;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            self._run_gen(tmp, "simple.thrift", thrift_src, gen_opts="standalone")
            patch_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(encoding="utf-8")

        self.assertIn("pub struct SimplePatch {", patch_rs)
        self.assertIn("pub fn to_safe_patch_envelope(&self)", patch_rs)
        self.assertNotIn("pub fn to_safe_patch(&self)", patch_rs)
        self.assertNotIn("pub fn from_safe_patch(", patch_rs)

    def test_multifile_cratemap_and_cross_crate_includes(self) -> None:
        inc_src = """
package "facebook.com/thrift/test/inc"
namespace rust inc_crate

struct Shared {
  1: i32 code;
}
"""
        root_src = """
include "inc.thrift"

package "facebook.com/thrift/test/root"
namespace rust multi_crate.part_a

struct Container {
  1: inc.Shared shared;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            types_map = tmp / "types.cratemap"
            types_map.write_text(
                "part_a.thrift crate\npart_b.thrift crate\ninc.thrift inc_crate\n",
                encoding="utf-8",
            )
            patch_map = tmp / "patch.cratemap"
            patch_map.write_text(
                "part_a.thrift crate\npart_b.thrift crate\ninc.thrift inc_crate_patch\n",
                encoding="utf-8",
            )
            self._run_gen(
                tmp,
                "part_a.thrift",
                root_src,
                gen_opts=(
                    f"cratemap={types_map},patch_cratemap={patch_map},"
                    "types_crate=multi_crate,safe_patch_crate=gen_safe_patch_multi"
                ),
                extra_files={
                    "inc.thrift": inc_src,
                    "part_b.thrift": "struct Unused {}",
                },
            )
            patch_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(encoding="utf-8")
            ns = (
                (tmp / "gen-rust-patch" / "namespace-rust")
                .read_text(encoding="utf-8")
                .strip()
            )

        self.assertEqual(ns, "multi_crate_patch.part_a")
        self.assertIn("::multi_crate::part_a::Container", patch_rs)
        self.assertIn("::inc_crate_patch::__field_patches::SharedPatch", patch_rs)
        self.assertIn(
            "::gen_safe_patch_multi::part_a_gen_safe_patch::ContainerSafePatch",
            patch_rs,
        )

    def test_rejects_unsupported_rust_type_override(self) -> None:
        thrift_src = """
include "thrift/annotation/rust.thrift"

struct BadField {
  @rust.Type{name = "bytes::Bytes"}
  1: binary raw;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            res = self._run_gen(tmp, "bad.thrift", thrift_src, check=False)

        self.assertNotEqual(res.returncode, 0)
        self.assertIn("unsupported @rust.Type override", res.stderr)

    def test_map_inside_set_propagates_ordered_float(self) -> None:
        thrift_src = """
struct OrderedMaps {
  1: set<map<i32, double>> score_maps;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            self._run_gen(tmp, "ordered.thrift", thrift_src, gen_opts="standalone")
            patch_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(encoding="utf-8")

        self.assertIn(
            "::std::collections::BTreeSet<::std::collections::BTreeMap<::std::primitive::i32, ::fbthrift::export::OrderedFloat<::std::primitive::f64>>>",
            patch_rs,
        )

    def test_emits_newtypes_and_non_selected_structs_for_downstream_includers(
        self,
    ) -> None:
        newtype_only = """
include "thrift/annotation/rust.thrift"

@rust.NewType
typedef i64 SharedId
"""
        selective = """
include "thrift/lib/thrift/patch.thrift"

struct Helper {
  1: i32 x;
}

@patch.GeneratePatchNew
struct RootOnly {
  1: string label;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            self._run_gen(tmp, "common.thrift", newtype_only, gen_opts="standalone")
            common_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(
                encoding="utf-8"
            )
            self._run_gen(tmp, "selective.thrift", selective, gen_opts="standalone")
            selective_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(
                encoding="utf-8"
            )

        self.assertIn("pub struct SharedIdCodec;", common_rs)
        self.assertIn("pub struct SharedIdPatch(", common_rs)
        self.assertIn("pub struct HelperPatch {", selective_rs)
        self.assertIn("pub use self::__field_patches::RootOnlyPatch;", selective_rs)
        self.assertNotIn("pub use self::__field_patches::HelperPatch;", selective_rs)

    def test_terse_and_unqualified_ensure_and_clear_semantics(self) -> None:
        thrift_src = """
include "thrift/annotation/thrift.thrift"

struct Qualifiers {
  1: i32 unqual;
  2: optional i32 opt;
  @thrift.TerseWrite
  3: i32 terse_val;
}
"""
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            self._run_gen(tmp, "qual.thrift", thrift_src, gen_opts="standalone")
            patch_rs = (tmp / "gen-rust-patch" / "patch.rs").read_text(encoding="utf-8")

        self.assertIn("pub fn ensure_unqual(&mut self) ->", patch_rs)
        self.assertIn("pub fn ensure_terse_val(&mut self) ->", patch_rs)
        self.assertIn(
            "pub fn ensure_opt(&mut self, value: &::std::primitive::i32) ->", patch_rs
        )
        self.assertIn(
            "if value.terse_val == <::std::primitive::i32 as ::std::default::Default>::default()",
            patch_rs,
        )
        self.assertIn("if !self.clear {", patch_rs)

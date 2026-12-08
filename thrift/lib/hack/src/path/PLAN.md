# Thrift Path for Hack: execution plan

Task: T293740874. Design: [README.md](README.md). Prerequisite: type system phase 1 ([../type_system/PLAN.md](../type_system/PLAN.md)). Delete this file when all phases have landed.

## Scope

Port everything the C++ reference supports. Phases follow the C++ code: phase 1 is everything in `Path.h` (the builder, path values, printing and parsing), phase 2 is traversal (`DynamicValue::traverse`). Phase 0 adds a `path` test case to Thrift conformance first, so every Hack commit is checked against C++ output as it lands.

| C++ feature | Hack | Phase |
|---|---|---|
| - | conformance `path` test case | 0 |
| `TypeRef`, `typeDisplayName` | `ThriftTypeRef` (type system, prerequisite) | 1 |
| SimpleJSON writer and reader for keys | `TSimpleJSONProtocol` + C++-compatibility switches | 1 |
| `PathBuilder`, every `enter*`, `currentType`, `toString`, `InvalidPathAccessError` | `ThriftPathBuilder`, `ThriftInvalidPathAccessException` | 1 |
| `Path`, components, `path()` | `ThriftPath`, `ThriftPathComponent` subclasses, `getPath()` | 1 |
| `PathBuilder::fromString`, `InvalidTypeError` | `ThriftPathBuilder::fromString`, `ThriftInvalidTypeException` | 1 |
| `DynamicConstRef::traverse` | `ThriftPath::traverse`, `genTraverse` | 2 |

Not ported: mutable traversal (`DynamicRef`) and `any` traversal (unsupported in C++ too). C++ `Path` has no equality, so Hack adds none for now.

## Phase 0: conformance test

The cross-language test is a new test case kind in Thrift conformance (`fbcode/thrift/conformance`), following how `patch` was added: a `ConformanceService` RPC that C++ implements and other languages stub. A generator builds the cases with the C++ `PathBuilder`, so expected strings come from C++ and nobody writes them by hand. The harness sends each case to a language's server and compares the response. The Thrift dynamic team has approved using `dynamic/` for this.

| # | Commit | Contents |
|---|---|---|
| 0a | IDL | `if/path.thrift`: `PathRequest` (root type, user types by URI; steps, with keys as language-neutral values; optional string to parse), `PathResponse` (printed string, parsed steps, or error kind), `PathTestCase`. `TestCaseUnion` member `4: path`. `PathResponse path(1: PathRequest request)` on `ConformanceService`, stubbed in the C#, Go, Java, Python, Rust and Hack servers. ThriftSync to www. |
| 0b | Generator | Fixture types with URIs and a generator covering every step kind, every key type, primitive, container and `any` roots, invalid steps, and the escaping and float edge cases. |
| 0c | Harness and C++ server | Harness support for the case kind; `path` in the C++ handler, using a `SchemaRegistry` type system over the fixture types; C++ test target. |
| 0d | Hack target | `path-test-hack` on the existing Hack `ConformanceService` tier, every case listed as nonconforming. |

Phase 1 implements `path` in the Hack handler: commit 4 removes the printing cases from the nonconforming list, commit 6 the parsing cases.

## Phase 1 commits

Each commit typechecks and passes tests on its own.

| # | Commit | Contents | Validation |
|---|---|---|---|
| 1 | SimpleJSON: raw bytes, unpadded base64 | Two opt-in switches: write every byte ≥ 0x20 except `"` and `\` as is (including 0x7F and malformed UTF-8); base64 without padding. The reader accepts both. | Golden table of C++ output; default output unchanged. |
| 2 | SimpleJSON: shortest floats | Opt-in switch: shortest round-trip `double` (`1e+16`, `-0`) and 32-bit `float`. Reader accepts the same forms. | Golden table, including edge values. |
| 3 | Builder: steps and checks | Nodes, every `enter*`, key checks, struct key snapshot, `getCurrentType`, exception. | Ported C++ builder tests; benchmark (below). |
| 4 | Builder: `toString` | Root and `any` names, step fragments, keys through SimpleJSON with C++ switches. | Ported formatting tests; Hack `path` handler; printing conformance cases pass. |
| 5 | `ThriftPath` and components | `getPath()`, the six component classes, root and target type, iteration. | Ported path tests (basics, all components, target type, inspection, export). |
| 6 | `fromString` | `fromString(ThriftTypeSystem, ThriftTypeRef, string)`, as in C++: parser over the string guided by the current type; keys read with `TSimpleJSONProtocol` from the current offset (bytes consumed = buffer length − `available()`); `any` names and container type names resolved through the type system. | Ported parse tests; all conformance cases pass. |
| 7 | Docs | Thrift docs page for Hack paths. | |

## Phase 2: traversal

| # | Commit | Contents |
|---|---|---|
| 8 | `traverse` | Value accessor interface and its implementation for generated values: every representation, adapters, object-key containers. Ported traversal tests from `DynamicValueTest.cpp`. |
| 9 | `genTraverse` | Async unwrap of field, type and struct wrappers. |

First consumer, after phase 1: a Thrift value differ that reports the path of every differing leaf, for test assertions and protocol parity checks.

## Risks and open questions

- **Roots without a URI** throw when printed, as in C++. Such types are common in www, so paths over them can be built and inspected but not printed. If a consumer needs them, the type system README describes the IDL name constant that would fix it; C++ would need the same change.
- **Adapted key types** can't be checked at entry; a wrong value fails when printed.
- **Struct key snapshot** makes the three key steps `[write_props]`. Pure walkers can still enter fields, list elements and `any` steps.
- **SimpleJSON reader on C++ output.** Unverified that the reader accepts raw non-UTF-8 bytes, unpadded base64 and every C++ float form; commits 1, 2 and 6 cover it.
- **Hack conformance server deployment.** Unverified how the Hack `ConformanceService` tier picks up handler changes. If it serves deployed code, Hack cases move off the nonconforming list only after a push.
- **Conformance review.** Phase 0 changes the shared conformance IDL and every server's handler (stubs); the Thrift conformance owners review it.
- **Cached child-type lookup vs direct spec read** on the builder hot path: measure in commit 3 and use the faster one internally.

## Alternatives considered

**Builder scope**
- Mutable push/pop stack with guards (the C++ shape): Hack has no destructors, an exception skips the pop without a `finally` at every call site, and a `Vector` stack measured 1.5–1.7× slower.
- `IDisposable` scope guards: restricted and rarely used in www, and the stack underneath is still mutable.
- Closure-scoped push/pop: closures always heap-allocate; measured about 4× slower.
- `ImplicitContext` for the current scope: restricted to Policy Zones.
- Positional stack that overwrites `[depth]`: 1.5× slower, and the depth has to be threaded through the walk.
- Copied `vec` of steps per node: no prefix sharing, and slower as depth grows (59 vs 48 ns at depth 10).
- Eager string per step: every key would be encoded even if never printed, and the structure is lost.
- Node plus a separate step object: two allocations per step; 1.7× slower.
- Steps as builder subclasses: a finished path's steps would carry `enter*` methods.

**Types and names**: see the type system plan.

**Keys and printing**
- Custom SimpleJSON encoder for keys: a second serializer to maintain; C++ uses its standard SimpleJSON writer.
- Changing `TSimpleJSONProtocol` defaults to C++ output: would change bytes for existing users; opt-in switches instead.
- Keys as Thrift (unadapted) values: entering would need `toThrift` (`[write_props]`), and traversal would do O(size) lookups in adapted containers. Hack values match `ThriftMap` and the generic writer.
- Keeping struct keys by reference: a later change to the caller's object would silently change the path string.
- Snapshotting struct keys as compact key bytes: printing would have to decode them; the SimpleJSON text is what gets printed.

**Phasing**
- Builder only in phase 1, with `ThriftPath` and `fromString` later: the builder's only output would be a string and a type, and printing couldn't be round-trip tested. C++ `PathBuilder` owns `path()` and `fromString`, so they belong with it.
- Cross-language test last: Hack and C++ could drift while phase 1 lands; with the test first, every commit is checked.
- Shared fixture `.thrift` with golden constants, read by separate C++ and Hack tests: cheaper, but goldens are copied by hand, it isn't a conformance test, and other languages can't reuse it.
- Separate `PathConformanceService`: no stubs in other languages, but Hack would need a new XController and SR tier; `patch` set the precedent of one service with stubs.
- Path equality: C++ has none; add it when a consumer needs it.
- Synchronous traversal through wrappers via the runtime's internal accessor: it bypasses wrapper logic, so wrappers get an async `genTraverse` instead.

## Benchmarks

Scope tracking, measured with `phps --force-standalone-jit`, best of 5 interleaved rounds, ns per step (personal script `ThriftPathScopeBenchmarkScript`, not committed). The baseline does no tracking.

| Strategy | depth 6 | depth 10 | depth 6, printed at 1% of leaves |
|---|---|---|---|
| no tracking (baseline) | 28 | 33 | n/a |
| **immutable node (chosen)** | **43** | **48** | 67 |
| copied `vec` per step | 50 | 59 | 65 |
| positional `Vector` stack | 65 | 71 | 82 |
| `Vector` stack + `finally` (C++ shape) | 73 | 79 | 93 |
| closure-scoped push/pop | 163 | 170 | 182 |

Commit 3 adds: 5-step build ×1M and `toString`, against the same baseline.

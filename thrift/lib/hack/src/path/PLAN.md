# Thrift Path for Hack: execution plan

Task: T293740874. Design: [README.md](README.md). Prerequisites: type system phase 1 ([../type_system/PLAN.md](../type_system/PLAN.md)) and dynamic values ([../dynamic/PLAN.md](../dynamic/PLAN.md)). Delete this file when all phases have landed.

## Order

A commit lands after the conformance cases that test it. Work that is checked only in Hack goes first.

```
 type system phase 1 ──► dynamic values, Hack-checked ───────────┐
 (done)                  values, compact/binary codec, bridge     │
                                                                  ├──► dynamic values, C++-checked ──► Path phase 1
 Path phase 0a–0d (conformance: path cases, SimpleJSON keys) ─────┘    SimpleJSON output, codec        builder, toString,
                                                                                                       ThriftPath, fromString

 0e (type entries) ──► type system phase 2 (codegen rollout) ──► generated types: forStruct<T>(), paths over www types
 0f (traversal cases) ──► Path phase 2: traverse
```

Path phase 1 needs no codegen change: it is tested over built types, as C++ `PathTest` is, and conformance sends its fixture types as a `SerializableTypeSystem`.

## Scope

Port everything the C++ reference supports. Phase 1 is everything in `Path.h` (the builder, path values, printing and parsing); phase 2 is traversal (`DynamicConstRef::traverse`), replacing the value at a path (`replace`, for what C++ assigns through `DynamicRef::traverse`), and a value differ.

| C++ feature | Hack | Phase |
|---|---|---|
| - | conformance `path` test case | 0 |
| `TypeRef`, `typeDisplayName` | `ThriftTypeRef` (type system, prerequisite) | 1 |
| `DynamicValue`, `toDynamicValue`, SimpleJSON writer and reader | dynamic values (prerequisite) | 1 |
| `PathBuilder`, every `enter*`, `currentType`, `toString`, `InvalidPathAccessError` | `ThriftPathBuilder`, `ThriftInvalidPathAccessException` | 1 |
| `Path`, components, `path()` | `ThriftPath`, `ThriftPathComponent` subclasses, `path()` | 1 |
| `PathBuilder::fromString`, `InvalidTypeError` | `ThriftPathBuilder::fromString`, `ThriftInvalidTypeException` | 1 |
| `DynamicConstRef::traverse` | `ThriftPath::traverse` | 2 |
| `DynamicRef::traverse` | `ThriftPath::replace` | 2 |

Not ported: `any` traversal (unsupported in C++ too). Mutable traversal (`DynamicRef`) is `replace`, which returns a copy. C++ `Path` has no equality, so Hack adds none for now.

## Phase 0: conformance test

The cross-language test is a new test case kind in Thrift conformance (`fbcode/thrift/conformance`), following how `patch` was added: a `ConformanceService` RPC that C++ implements and other languages stub. A generator builds the cases with the C++ `PathBuilder`, so expected strings come from C++ and nobody writes them by hand. The harness sends each case to a language's server and compares the response. The Thrift dynamic team has approved using `dynamic/` for this.

| # | Commit | Contents |
|---|---|---|
| 0a | IDL | `if/path.thrift`: `PathRequest` (the fixture types as a `SerializableTypeSystem`, root type by URI, steps with keys as language-neutral values, optional string to parse), `PathResponse` (printed string, parsed steps, or error kind), `PathTestCase`. `TestCaseUnion` member `4: path`. `PathResponse path(1: PathRequest request)` on `ConformanceService`, stubbed in the C#, Go, Java, Python, Rust and Hack servers. ThriftSync to www. |
| 0b | Generator | Fixture types with URIs and a generator covering every step kind, every key type, primitive, container and `any` roots, invalid steps, and the escaping and float edge cases. Keys hold at most one set element or map entry (C++ writes them in hash order). |
| 0c | Harness and C++ server | Harness support for the case kind; `path` in the C++ handler, building its type system from the request; C++ test target. |
| 0d | Hack target | `path-test-hack` on the existing Hack `ConformanceService` tier, where every case conforms. |
| 0d-py | Python server | `path` in the Python conformance server with `thrift.python.schema.path`; `path-test-python`. Differences from C++ are listed as nonconforming. |
| 0e | Type entries | `if/type_system_fixture.thrift` holds most facts an entry records (there is no opaque alias). The `schema` case kind (`ConformanceService.schema`, `gen-schema`) asks a server for the type system of fixture types it links in, without source info, whose locator names the file each language was built from, and compares it with the one C++ `SerializableTypeSystemBuilder` builds. Hack answers from `ThriftLinkedTypeSystem`. |
| 0f | Traversal cases | `PathRequest.value` carries a value (a compact `SerializableRecord`) to follow the built steps through; `PathResponse.selected` holds the selected value, unset when nothing is selected. A `PathTraverse` test; C++ and Python servers. Before Path phase 2. |
| 0g | Records and `any` | `PathError::INVALID_RECORD` for key and value records no value can hold (empty, NaN, `-0.0`, text that isn't UTF-8, a repeated set element or map key), as C++ rejects them when it reads them. `PathRequest.storeAs` stores the selected value in an `any` with a standard protocol; the response carries the `AnyStruct` and the value loaded back. Stored values hold at most one set element or map entry. `PathRequest.valueAny` carries the root as a compact `AnyStruct`, so a root can hold an `any` field and cases can select it; a selected `any` leaves `selected` unset. A step into the `any` answers `INVALID_PATH_ACCESS`, as C++ `traverse` rejects it. Wrong-type set elements and map keys answer `INVALID_PATH_ACCESS`. |

Carrying the types in the request lets the Hack handler use `ThriftSerializedTypeSystem` before generated types exist. `path-test-hack` calls the deployed Hack `ConformanceService` tier.

## Phase 1 commits

Each commit typechecks and passes tests on its own.

| # | Commit | Contents | Validation |
|---|---|---|---|
| 1 | Builder and `ThriftPath` | Nodes, every `enter*`, the six component classes (each node's step), keys converted to dynamic values (container keys through the bridge, opaque alias keys from their targets' values), `currentType`, exception; `path()`, root type, target type computed from the steps, components. | Ported C++ builder and path tests. |
| 2 | `toString` | Root and `any` names, step fragments, keys written with `writeTo` into `TSimpleJSONProtocol::cppCompatible`. | Ported formatting tests. |
| 3 | `fromString` | `fromString(ThriftTypeSystem, ThriftTypeRef, string)`, as in C++: parser over the string guided by the current type; the string read once from one `TMemoryBuffer`, keys with `ThriftDynamicValue::readFrom` through one `TSimpleJSONProtocol` on it; `any` names and container type names resolved through the type system. | Ported parse tests. |
| 4 | Docs | Thrift docs page for Hack paths. | |

## Phase 2: traversal

| # | Commit | Contents |
|---|---|---|
| 5 | `traverse` | `ThriftPath::traverse` over `IThriftDynamicValue`; callers convert generated objects with `ThriftDynamicBridge::toDynamicValue`. Ported traversal tests from `DynamicValueTest.cpp`. |
| 5b | Value differ | `ThriftValueDiffer::diff`: the path of every differing leaf of two values of one type, for test assertions and protocol parity checks. |
| 6 | `replace` | `ThriftPath::replace`: a copy of a root with the value at the path replaced, for what C++ assigns through `DynamicRef::traverse`. |
| 7 | Hack `path` handler | `ThriftPathConformanceRunner` answers build, parse and traversal requests. Checked by replaying the generated suite through it with a scratch script, and by `ThriftPathConformanceRunnerTest`. |
| 8 | Linked roots | `forStruct<T>()`, a builder rooted at a generated type from `ThriftLinkedTypeSystem`; `ThriftValueDiffer::diffStructs` over generated objects. |

First consumer, after phase 1: a Thrift value differ that reports the path of every differing leaf, for test assertions and protocol parity checks. Done: `ThriftValueDiffer::diff` over dynamic values, and `diffStructs` over generated objects through the linked type system.

## Risks and open questions

- **Types without a URI** have no `ThriftTypeRef`, as in C++, so paths can't pass through them. Such types are common in www; they need a package.
- **Generated types need type definitions**, which only a few Thrift fixtures carry until definitions move to a sandbox cache (TODO T293740874). Paths work over `ThriftLinkedTypeSystem` for those.
- **Set and map keys with several entries** have no cross-language string (C++ hash order). Conformance covers keys with at most one entry.
- **List indexes above 2^63 - 1** parse in C++ (`size_t`) but not in Hack, whose ints are signed 64-bit. Hack reports them as invalid.
- **Key literal errors.** Hack reports every key literal that doesn't parse as `Invalid serialized value literal`; C++ words a value of the wrong kind as `Invalid value literal for expected type`. The detail in parentheses is the Hack exception message, where C++ puts `folly::exceptionStr`, which starts with the exception class.
- **Negative list indexes** throw `ThriftInvalidPathAccessException`; C++ takes a `size_t`, so it has no such case.
- **`any` steps in `traverse`** throw `ThriftInvalidPathAccessException`; C++ throws `std::runtime_error`, which isn't an `InvalidPathAccessError`. Both conformance runners answer `INVALID_PATH_ACCESS` for it.
- **A field step on a value of another struct or union** throws; C++ reads the field by handle.
- **Hack conformance server deployment.** The tier serves deployed code, so Hack cases move off the nonconforming list only after a push; before that, the generated suite runs through the Hack runner locally.
- **Conformance review.** Phase 0 changes the shared conformance IDL and every server's handler (stubs); the Thrift conformance owners review it.

## Alternatives considered

**Builder scope**
- Mutable push/pop stack with guards (the C++ shape): Hack has no destructors, an exception skips the pop without a `finally` at every call site, and a `Vector` stack measured 1.5–1.7× slower.
- `IDisposable` scope guards: restricted and rarely used in www, and the stack underneath is still mutable.
- Closure-scoped push/pop: closures always heap-allocate; measured about 4× slower.
- `ImplicitContext` for the current scope: restricted to Policy Zones.
- Positional stack that overwrites `[depth]`: 1.5× slower, and the depth has to be threaded through the walk.
- Copied `vec` of steps per node: no prefix sharing, and slower as depth grows (59 vs 48 ns at depth 10).
- Eager string per step: every key would be encoded even if never printed, and the structure is lost.
- Step data stored in the node, components built in `path()`: one allocation per step while entering, but every use of a path goes through `path()`, which would then allocate the components anyway.
- Steps as builder subclasses: a finished path's steps would carry `enter*` methods.

**Types and names**: see the type system plan and the strategy's Appendix B.

**Keys and printing**
- Keys as Hack values printed by the generic Hack writer (earlier draft): the writer omits null unqualified struct and enum fields that C++ writes as defaults, types without a generated class have no Hack value, and components couldn't hold dynamic values as in C++.
- A protocol from Hack values straight to text: fixes printing without values, but values are needed anyway for types without classes, leaving two mechanisms.
- Custom SimpleJSON encoder for keys: a second serializer to maintain; C++ uses its standard SimpleJSON writer.
- Changing `TSimpleJSONProtocol` defaults to C++ output: would change bytes for existing users; opt-in switches instead.

**Phasing**
- Builder only in phase 1, with `ThriftPath` and `fromString` later: the builder's only output would be a string and a type, and printing couldn't be round-trip tested. C++ `PathBuilder` owns `path()` and `fromString`, so they belong with it.
- Waiting for generated types before Path: Path depends only on the type API; built and serialized types cover tests and conformance.
- Cross-language test last: Hack and C++ could drift while phase 1 lands; with the test first, every commit is checked.
- Shared fixture `.thrift` with golden constants, read by separate C++ and Hack tests: cheaper, but goldens are copied by hand, it isn't a conformance test, and other languages can't reuse it.
- Separate `PathConformanceService`: no stubs in other languages, but Hack would need a new XController and SR tier; `patch` set the precedent of one service with stubs.
- Path equality: none, as in C++; compare string forms.

## Benchmarks

Scope tracking, measured with `phps --force-standalone-jit`, best of 5 interleaved rounds, ns per step (personal script `ThriftPathScopeBenchmarkScript`, not committed). The baseline does no tracking.

| Strategy | depth 6 | depth 10 | depth 6, printed at 1% of leaves |
|---|---|---|---|
| no tracking (baseline) | 28 | 33 | n/a |
| **immutable node (chosen; measured with step data in the node)** | **43** | **48** | 67 |
| copied `vec` per step | 50 | 59 | 65 |
| positional `Vector` stack | 65 | 71 | 82 |
| `Vector` stack + `finally` (C++ shape) | 73 | 79 | 93 |
| closure-scoped push/pop | 163 | 170 | 182 |

The shipped builder, also with `phps --force-standalone-jit`, best of 4 processes of 5 rounds of 1M runs, on `Outer.inner.users["alice"].scores[0]` (three fields, a string map value, a list element):

| | ns |
|---|---|
| the same type lookups and key conversion, no path | 263 |
| `ThriftPathBuilder`, all five steps | 785 |
| `ThriftPathBuilder` and `toString` of that path | 2011 |

Keeping the path adds about 105 ns a step over the lookups: a component and a node allocation, and the step's checks.

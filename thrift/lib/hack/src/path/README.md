# Thrift Path for Hack

A **Thrift Path** names a value nested inside a Thrift value: a root type followed by steps, each a field access, list element, set element, map key, map value, or `any` unwrap. A path selects zero or one values.

This is a port of the C++ `Path` and `PathBuilder` ([C++ docs](https://www.internalfb.com/intern/staticdocs/thrift/docs/fb/languages/cpp/generic-data-manipulation/#path-pathh), `thrift/lib/cpp2/dynamic/Path.h`). Behavior and strings match C++ exactly. The execution plan and status are in [PLAN.md](PLAN.md); the wider direction is in the [dynamic Thrift for Hack strategy](https://docs.google.com/document/d/1deWU6OHRbkusQYb8orYldxBdx_GEGk2z0e8BQr1yMfk/edit).

## Usage

```hack
$profile = ThriftPathBuilder::forStruct<MyStruct>()
  ->enterField('users')
  ->enterMapValue('alice');
$profile->enterField('scores')->enterListElement(0)->toString();
// MyStruct.users["alice"].scores[0]
```

Each `enter*` call checks the step against the schema and returns a new builder; the original is unchanged. A recursive walker passes a child builder to each call and keeps the builder wherever it wants to report a location.

## String format

The format is a cross-language contract: stored strings are parsed by every language. Change it only together with C++.

```
<root type><step>*

  .fieldName      field of a struct or union (IDL name)
  [index]         list element
  {value}         set element, or map key
  [value]         map value, selected by key
  [typeName]      the value inside an `any`
```

- **Root type:** Thrift name for primitives (`i32`, `string`, `any`, …), `list<T>`, `set<T>`, `map<K, V>`, and the last segment of the URI for user-defined types. Parsers ignore it.
- **Keys** (`{value}`, `[value]`) are SimpleJSON as C++ writes it. Strings escape only `"`, `\` and bytes below 0x20. Binary is unpadded base64. Doubles and floats use the shortest round-trip form (`1e+16`, `-0`, `"NaN"`), floats through 32 bits. Structs list fields in declaration order without unset optional fields and terse fields at their default; an empty union is `{}`. Map keys are always quoted.
- **`any` steps** use the full name: the URI for user types, `any`, or container syntax with full element names.

```
MyStruct.users["alice"].metadata[meta.com/thrift/test/UserProfile].name
map<string, list<set<i64>>>["key"][3]{-1}
```

## Classes

| Class | Role | Phase |
|---|---|---|
| `ThriftTypeSystem`, `ThriftTypeRef` | From the type system (prerequisite); the C++ `TypeSystem` and `TypeRef`. | 1 |
| `ThriftPathBuilder` | Immutable node: parent, step kind, step data, type after the step. Prints itself. | 1 |
| `ThriftInvalidPathAccessException` | Invalid step or key; C++ wording. | 1 |
| `ThriftPath`, `ThriftPathComponent` and one final class per step | Path value with inspectable steps, from `ThriftPathBuilder::getPath()`. | 1 |
| `ThriftPathBuilder::fromString(ThriftTypeSystem, ThriftTypeRef, string)` | Parser; signature as in C++. | 1 |
| `ThriftPath::traverse`, `::genTraverse` | Follow a path through a value. | 2 |

## How it works

### Types

Every step needs the type at that point, to check the next step and key and to print names. Types come from the Hack type system ([../type_system/README.md](../type_system/README.md)), the C++ `TypeRef` counterpart.

- **Printed names.** A root is printed as the last segment of its URI; printing a path whose root has no URI throws, as in C++. `any` steps use the full `getTypeName()`. Hack class names are never printed.
- **Field names** are IDL names everywhere (`@hack.Name` doesn't apply to struct fields).
- **Adapters and wrappers** never change a path string; the types still carry them for traversal.

### Builder

- **A node is a path.** Nodes never change, so keeping one is a snapshot (C++ needs `path()` to copy its mutable builder). There are no scope guards: Hack has no destructors, and the scope is the value itself, so exceptions can't leave a builder broken.
- **Field steps store the field id.** Names and types are read from the type.
- **Keys are Hack values**, as stored in the generated container (what `ThriftMap::get` takes). They are checked when entered: exact kind (no int for `double`), ints range-checked to the declared width, enums any i32, structs instances of the declared class, containers recursively. Adapted key types aren't checked at entry and fail when printed if wrong.
- **Struct keys are snapshotted** to their SimpleJSON text when entered, since structs are mutable. Other keys are immutable or copy-on-write and are kept as is.
- **Printing** writes keys with `ThriftSerializationHelper::writeStructHelper` into `TSimpleJSONProtocol` with its C++-compatibility switches on, the same approach as C++. There is no separate encoder. `toString()` is memoized per node and extends the parent's string.
- **Coeffects.** Entering fields, list elements, `any` and type contexts is pure. Key steps and printing are `[write_props]` because the writer is.

### Path values and parser

- `getPath()` builds `ThriftPath` components from the node chain, memoized per node. Components are values; inspect them with `is` checks.
- `fromString` takes the type system, as in C++, to resolve the type names in `any` steps. It walks the string guided by the current type and reads keys with `TSimpleJSONProtocol`'s reader, building the same nodes as the builder. Each key is read from the current offset; the bytes consumed are the buffer length minus `available()`.

### Traversal (phase 2)

- Traversal reads values through a small accessor interface (field, element, key lookup) rather than generated classes directly. Phase 2 implements it for generated values; a dynamic value can implement it later.
- `traverse` returns `null` when a step finds nothing and throws when a step doesn't fit the value. It converts adapted values with `toThrift` when more steps follow. Wrappers unwrap only asynchronously, so `traverse` stops at a wrapper and `genTraverse` awaits it. Traversing into an `any` throws, as in C++.

## Changing this code

- **Match C++ first.** Strings, error messages and step semantics follow `Path.h`/`Path.cpp`. A new step kind or format change lands in C++ first, then here, with the conformance cases updated.
- **Keep additions additive.** Later phases add methods and classes; don't change shipped signatures or coeffects.
- **Keep the entering hot path to one allocation per step.** Recursive walkers enter a step per level and rarely print. Measured alternatives (mutable `Vector` stack, positional stack, closures) were 1.5–4× slower per step.
- **Tests.** Builder, path and parse tests are ported from `thrift/lib/cpp2/dynamic/test/PathTest.cpp`. The cross-language test is the Thrift conformance `path` test case: add cases to its generator, which takes the expected output from C++. The SimpleJSON golden table holds C++ output; update it only from C++.

## Mapping from C++

| C++ | Hack |
|---|---|
| `TypeRef` | `ThriftTypeRef` |
| `FastFieldHandle` | field id |
| `DynamicValue` key | Hack value as stored in the container, plus its type |
| `ScopeGuard`, type stack | immutable builder node |
| `PathBuilder::path()` | `getPath()`; the node itself is already an immutable snapshot |
| `std::variant` components | `ThriftPathComponent` subclasses |
| `SimpleJSONProtocolWriter` + `serializeValue` | `TSimpleJSONProtocol` (C++ switches) + `writeStructHelper` |
| `InvalidPathAccessError` | `ThriftInvalidPathAccessException` |
| `DynamicRef` (mutable) traversal | not provided |

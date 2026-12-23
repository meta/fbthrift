# Thrift Path for Hack

A **Thrift Path** names a value nested inside a Thrift value: a root type followed by steps, each a field access, list element, set element, map key, map value, or `any` unwrap. A path selects zero or one values.

This is a port of the C++ `Path` and `PathBuilder` ([C++ docs](https://www.internalfb.com/intern/staticdocs/thrift/docs/fb/languages/cpp/generic-data-manipulation/#path-pathh), `thrift/lib/cpp2/dynamic/Path.h`). Behavior and strings match C++, except for the differences listed under Risks in PLAN.md. The execution plan and status are in [PLAN.md](PLAN.md); the wider direction is in the [dynamic Thrift for Hack strategy](https://docs.google.com/document/d/1deWU6OHRbkusQYb8orYldxBdx_GEGk2z0e8BQr1yMfk/edit).

## Usage

```hack
$profile = ThriftPathBuilder::forStruct<MyStruct>()
  ->enterField('users')
  ->enterMapValue('alice');
$profile->enterField('scores')->enterListElement(0)->toString();
// MyStruct.users["alice"].scores[0]
```

Each `enter*` call checks the step against the schema and returns a new builder; the original is unchanged. A recursive walker passes a child builder to each call and keeps the builder wherever it wants to report a location.

`forStruct<T>()` roots a path at a generated type from `ThriftLinkedTypeSystem`; its package must carry type definitions, which only a few Thrift fixtures do for now (type system phase 2). `forType()` takes a `ThriftTypeRef` from any type system.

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
- **Keys** (`{value}`, `[value]`) are SimpleJSON as C++ writes it. Strings escape only `"`, `\` and bytes below 0x20. Binary is unpadded base64. Doubles and floats use the shortest round-trip form (`1e+16`, `-0`, `"NaN"`), floats through 32 bits. Structs list fields in definition order without unset optional fields and terse fields at their default (generated types report terse fields as unqualified; see the type system's linked-in types); an empty union is `{}`. Map keys are always quoted. Sets and maps list entries in the value's order; C++ uses hash order, so a key holding more than one set element or map entry has no cross-language string.
- **`any` steps** use the full name: the URI for user types, `any`, or container syntax with full element names.

```
MyStruct.users["alice"].metadata[meta.com/thrift/test/UserProfile].name
map<string, list<set<i64>>>["key"][3]{-1}
```

## Classes

| Class | Role | Phase |
|---|---|---|
| `ThriftTypeSystem`, `ThriftTypeRef` | From the type system (prerequisite); the C++ `TypeSystem` and `TypeRef`. | 1 |
| `IThriftDynamicValue::writeTo`, `ThriftDynamicValue::readFrom`, `ThriftDynamicBridge` | From dynamic values (prerequisite); keys and their printing. | 1 |
| `ThriftPathBuilder` | Immutable node: parent, the step's component, type after the step. | 1 |
| `ThriftInvalidPathAccessException` | Invalid step or key; C++ wording. | 1 |
| `ThriftPath`, `ThriftPathComponent` and one final class per step | Path value with inspectable steps, from `ThriftPathBuilder::path()`. | 1 |
| `ThriftPathBuilder::fromString(ThriftTypeSystem, ThriftTypeRef, string)` | Parser; signature as in C++. | 1 |
| `ThriftPath::traverse` | Follow a path through a value. | 2 |
| `ThriftPath::replace` | A copy of a value with the value at the path replaced. | 2 |
| `ThriftValueDiffer`, `ThriftValueDifference` | Every place two values of one type differ, with its path and both sides; for test assertions and protocol parity checks. | First consumer |
| `ThriftSchemaValidator`, `ThriftSchemaValidationResult`, `ThriftSchemaValidationResultWithPaths`, `ThriftUnknownFieldInfo`, `ThriftMismatchedFieldInfo` | Whether compact or binary bytes may hold a value of a type, checking wire types without reading the value; with paths, the unknown and mismatched fields found. C++ `validateBlob` and `validateBlobWithPaths`. | Gap port |

## How it works

### Types

Every step needs the type at that point, to check the next step and key and to print names. Types come from the Hack type system ([../type_system/README.md](../type_system/README.md)), whichever source they came from.

- **Printed names.** A root is printed as the last segment of its URI. `any` steps use the full `typeName()`. Hack class names are never printed. Types without a URI have no `ThriftTypeRef`, so no path is rooted at or passes through one, as in C++.
- **Field names** are IDL names everywhere.
- **Adapters and wrappers** never change a path string; they belong to the Hack representation, not the type.

### Builder

- **A node is a path.** Nodes never change, so keeping one is a snapshot (C++ needs `path()` to copy its mutable builder). There are no scope guards: Hack has no destructors, and the scope is the value itself, so exceptions can't leave a builder broken.
- **Field steps hold the structured type and the field definition.**
- **Keys are dynamic values of the key type,** as in C++. Entering a key converts it: Hack scalars of the matching kind (`int` for integers and enums, `float` for float and double, `string` for string and binary), an `AnyStruct` for `any`, generated structs and unions through `ThriftDynamicBridge`, a `vec`, `keyset` or `dict` through `ThriftDynamicBridge::toDynamicValueOf` for a container key, the value its target takes for an opaque alias key, and an `IThriftDynamicValue` only if its type is identity-equal to the key type. A failed conversion throws `ThriftInvalidPathAccessException` with the C++ message.
- **Conversion is the snapshot.** A Hack value is converted when entered, so a later change to the caller's object doesn't change the path. An `IThriftDynamicValue` is kept as given: dynamic values are immutable.
- **Printing** writes each key with `writeTo` into `TSimpleJSONProtocol` with its C++ switches, as C++ does with `serializeValue` and its SimpleJSON writer. `ThriftPath::toString` and `ThriftPathBuilder::toString` append every step to one buffer; the builder walks its nodes without building a `ThriftPath`.
- **Coeffects.** Entering list elements, `any` and type contexts is pure. Entering a field is `[write_props]`, since its type can be a shared primitive type; key steps and printing are `[write_props]` because the bridge and codec are.

### Path values and parser

- `path()` builds `ThriftPath` components from the node chain on each call. Components are values; inspect them with `is` checks. Each kind prints its step, selects its value and rebuilds it for `replace` through `internal` methods, as each dynamic value class implements its own operations, so `ThriftPath` has no per-kind dispatch. Key components hold the `IThriftDynamicValue`, as C++ components hold a `DynamicValue`.
- `fromString` takes the type system, as in C++, to resolve the type names in `any` steps. It walks the string guided by the current type, reading it once from one `TMemoryBuffer`: delimiters, names and indexes with `peek` and `read`, and each key with `ThriftDynamicValue::readFrom` through one `TSimpleJSONProtocol` on the same buffer, created on the first key. It builds the same nodes as the builder, so it works for types from any source.

### Traversal

- `traverse` walks an `IThriftDynamicValue`, as C++ `DynamicConstRef::traverse` does. Callers convert a generated object with `ThriftDynamicBridge::toDynamicValue` first.
- `traverse` returns `null` when a step finds nothing and throws when a step doesn't fit the value. Traversing into an `any` throws `ThriftInvalidPathAccessException`, where C++ throws `std::runtime_error`.
- `replace` returns a copy with the value at the path replaced, rebuilding each value along the path and sharing the rest; it covers what C++ assigns through `DynamicRef::traverse`. Beyond C++, its last step may set an unset optional field, activate a union field or add a map key, and it can replace set elements and map keys, which C++ gives no mutable access to.
- `replace` throws `ThriftInvalidPathAccessException` when the root or replacement has the wrong type, when a step before the last selects nothing, when a list index, set element or map key in the last step is missing, when a new set element or map key equals another one, and for `any` steps.

## Changing this code

- **Match C++ first.** Strings, error messages and step semantics follow `Path.h`/`Path.cpp`. A new step kind or format change lands in C++ first, then here, with the conformance cases updated.
- **Keep additions additive.** Later phases add methods and classes; don't change shipped signatures or coeffects.
- **Keep entering cheap.** A step allocates its component and one node. Recursive walkers enter a step per level and rarely print. Measured alternatives (mutable `Vector` stack, positional stack, closures) were 1.5–4× slower per step.
- **Tests.** Builder, path and parse tests are ported from `thrift/lib/cpp2/dynamic/test/PathTest.cpp`, over built types as there. The cross-language test is the Thrift conformance `path` test case: add cases to its generator, which takes the expected output from C++. The SimpleJSON golden table holds C++ output; update it only from C++.

## Mapping from C++

| C++ | Hack |
|---|---|
| `TypeRef` | `ThriftTypeRef` |
| `FastFieldHandle` | field definition |
| `DynamicValue` key | `IThriftDynamicValue` |
| `toDynamicValue` in `makeSelector` | `ThriftPathBuilder::selector`; `ThriftDynamicBridge::toDynamicValue` for structs and unions, `toDynamicValueOf` for containers |
| `ScopeGuard`, type stack | immutable builder node |
| `PathBuilder::path()` | `path()`; the node itself is already an immutable snapshot |
| `std::variant` components | `ThriftPathComponent` subclasses |
| `SimpleJSONProtocolWriter` + `serializeValue` | `TSimpleJSONProtocol` (C++ switches) + `IThriftDynamicValue::writeTo`, `ThriftDynamicValue::readFrom` |
| `InvalidPathAccessError` | `ThriftInvalidPathAccessException` |
| `DynamicRef` (mutable) traversal | `ThriftPath::replace`, returning a copy |
| `validateBlob`, `validateBlobWithPaths` (`protocol/SchemaValidator.h`) | `ThriftSchemaValidator::validate`, `validateWithPaths`; compact and binary only, as C++ supports |
| `ValidationState` (optional pointer) | a nullable `ThriftPathBuilder` argument; the found fields are the validator's own lists |
| `peekDynamicValue` checkpoint and restore | the element's bytes are skipped and sliced, read for the path, and validated from the slice |

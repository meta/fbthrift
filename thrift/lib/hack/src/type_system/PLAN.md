# Thrift type system for Hack: execution plan

Task: T293740874. Design: [README.md](README.md). Prerequisite for dynamic values ([../dynamic/PLAN.md](../dynamic/PLAN.md)) and Thrift Path ([../path/PLAN.md](../path/PLAN.md)). Delete this file when all phases have landed.

## Scope

| C++ feature | Hack | Phase |
|---|---|---|
| `TypeRef`: kind, predicates, element, key and value types | `ThriftTypeRef`, `ThriftTypeRefKind` | 1 |
| `TypeSystem`: primitives, containers, `getUserDefinedType`, `UserDefined` | `ThriftTypeSystem` | 1 |
| `SerializableTypeSystem` read through `TypeSystemBuilder` | `ThriftSerializedTypeSystem` | 1 |
| `StructuredNode` field lookup; `FieldDefinition` id, name, type, presence | on `ThriftTypeRef`; `ThriftFieldDefinition`, `ThriftPresenceQualifier` | 1 |
| `uri()`, `TypeId` name, `isEqualIdentityTo` | `uri()`, `typeName()`, `isEqualIdentityTo()` | 1 |
| `TypeSystemBuilder` | `ThriftTypeSystemBuilder` | 1 |
| `SchemaRegistry` | `ThriftLinkedTypeSystem` over generated definition constants | 2 |

Phase 1 needs no codegen change; Thrift Path is built and tested on it. Phase 2 makes generated types available and rolls out with codegen.

## Phase 1 commits

| # | Commit | Contents | Validation |
|---|---|---|---|
| 1 | Kinds and children | `ThriftTypeRefKind`, `ThriftTypeRef` over entries and `TypeId`s (kind, predicates, children), primitives and containers on `ThriftTypeSystem`, `ThriftInvalidTypeException`. | Unit tests: every kind, nested containers. |
| 2 | Serialized type systems | `ThriftSerializedTypeSystem` from a `SerializableTypeSystem` struct or compact bytes; lookup by URI; user types resolved on first use. | Test fixture of entries; unknown URI; recursive types. |
| 3 | Fields | `ThriftFieldDefinition`, `ThriftPresenceQualifier`, lookup by id and name. | Every presence; absent fields. |
| 4 | URIs, names, identity | `uri`, `typeName`, `isEqualIdentityTo`. | Type names match C++ for every kind; identity across two type systems. |
| 5 | Builder | `ThriftTypeSystemBuilder`, producing entries; opaque aliases. | Built and serialized types compare identity-equal. |

## Phase 2 commits

| # | Commit | Contents | Validation |
|---|---|---|---|
| 6 | Converter | `SGSerializableTypeSystemExporter` handles custom defaults, or codegen converts directly. | Entries for the conformance fixture types byte-identical to C++ `SerializableTypeSystemBuilder` output. |
| 7 | Definition constant | Codegen emits each type's compact entry on struct, union and exception classes and on `<Enum>_TEnumStaticMetadata`; gated per package for the rollout. | Generated fixtures; no change to `SPEC` or `ThriftTypeInfo`. |
| 8 | Linked backing | `ThriftLinkedTypeSystem`: definition lookup on `ThriftTypeRegistry` (URI → class → constant), `forStruct`, `forStructClass`, `forEnum`, `getStructClass`, `getEnumClass`. | Tests over generated fixtures, including adapted, wrapped and `@hack.Name`-renamed types. |

## Risks

- **Converter fidelity.** The exporter refuses types with custom defaults or non-standard structured annotations today. Commit 6 fixes it; the byte-identity check keeps Hack from publishing definitions that differ from C++.
- **Rollout.** Commit 7 regenerates every package in www and grows each generated file by one constant per type. It is gated per package; nothing in phase 1 or in Thrift Path waits for it.
- **Types without a URI** are common in www and get no `ThriftTypeRef`, as in C++. They need a package to be used with paths.
- **First-use cost** of decoding a type's entry: once per class per request, memoized.

## Alternatives considered

The choice of representation and of where linked-in facts come from (`SPEC`, metadata, new constants next to `SPEC`, `ThriftTypeInfo`, existing schema bundling, a sandbox cache) is in the strategy's Appendix B.

- **`BaseTypeEnum` from `type.thrift` as the kind:** it has `Void` and `Exception` and lacks `ANY` and `OPAQUE_ALIAS`, so C++ code that switches on `TypeRef::Kind` wouldn't port directly.
- **One class per kind, as in Python:** idiomatic there; the enum keeps C++ switches portable.
- **Definition classes now (`StructuredNode`, `EnumNode`):** C++ parity, but Thrift Path needs only fields. They can be added without changing this API.

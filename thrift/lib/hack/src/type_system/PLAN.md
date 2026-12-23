# Thrift type system for Hack: execution plan

Task: T293740874. Design: [README.md](README.md). Prerequisite for dynamic values ([../dynamic/PLAN.md](../dynamic/PLAN.md)) and Thrift Path ([../path/PLAN.md](../path/PLAN.md)). Delete this file when all phases have landed.

## Scope

| C++ feature | Hack | Phase |
|---|---|---|
| `TypeRef`: kind, predicates, element, key and value types | sealed `ThriftTypeRef` with a class per kind, `ThriftTypeRefKind` | 1 |
| `TypeSystem`: primitives, containers, `getUserDefinedType`, `UserDefined` | `ThriftTypeSystem` | 1 |
| `SerializableTypeSystem` read through `TypeSystemBuilder` | `ThriftSerializedTypeSystem` | 1 |
| `StructuredNode` field lookup; `FieldDefinition` id, name, type, presence | on `ThriftTypeRef`; `ThriftFieldDefinition` with the generated `PresenceQualifier` | 1 |
| `uri()`, `TypeId` name, `isEqualIdentityTo` | `uri()`, `typeName()`, `isEqualIdentityTo()` | 1 |
| `TypeSystemBuilder`, `DefinitionHelper`, `TypeIds`: build, layer, prune | `ThriftTypeSystemBuilder`, `ThriftTypeDefinitionHelper`, `ThriftTypeIds` | 1 |
| `TypeSystem` source-identifier lookups, `getKnownUris` | on `ThriftTypeSystem` | 1 |
| Definition facts: annotations, `isSealed`, enum values, field custom defaults | on the kind classes; `ThriftEnumValueDefinition` | 1 |
| `SchemaRegistry` | `ThriftLinkedTypeSystem` over generated definition constants | 2 |

Phase 1 needs no codegen change; Thrift Path is built and tested on it. Phase 2 makes generated types available and rolls out with codegen.

## Phase 1 commits

| # | Commit | Contents | Validation |
|---|---|---|---|
| 1 | Primitive and container types | Module `thrift.type_system`; `ThriftTypeRefKind`; sealed `ThriftTypeRef`; `ThriftPrimitiveTypeRef`, `ThriftListTypeRef`, `ThriftSetTypeRef`, `ThriftMapTypeRef`; primitives, shared through `ThriftPrimitiveTypes`, and containers on `ThriftTypeSystem`; `ThriftInvalidTypeException`. | Every primitive kind; primitives are shared; nested containers. |
| 2 | Serialized type systems | The user-defined classes (struct, union, enum, opaque alias and its target) with their URI; `ThriftSerializedTypeSystem` from a `SerializableTypeSystem` struct or compact bytes, one object per URI; `resolveTypeId`. | Test fixture of entries; a class per kind; unknown URI; empty definitions and `TypeId`s. |
| 3 | Fields | `ThriftFieldDefinition`; fields of structs and unions by id and name. | Every presence; recursive and union fields; absent fields. |
| 4 | Names and identity | `typeName`, `isEqualIdentityTo` on every kind. | Type names match C++ for every kind; identity across two type systems. |
| 5 | Builder | `ThriftTypeSystemBuilder` (`addType`, `addTypes`, `build`), producing entries; `ThriftTypeDefinitionHelper` with every C++ helper argument; `ThriftTypeIds`; test fixture on the builder. | Built and serialized types compare identity-equal; every `TypeId` kind; helpers keep every fact; duplicate URIs. |
| 6 | Checks | Every check C++ `TypeSystemBuilder` makes when it adds a definition and builds a type system, with its messages, for built and serialized types. | One test per check and message. |
| 7 | Layering and pruning | `buildLayeredOn`, `buildPrunedFrom`; source-identifier lookups and `getKnownUris` on `ThriftTypeSystem`. | Layered lookups, conflicts and references into the base; pruned type systems keep dependencies and annotation types, with and without source info. |
| 8 | Definition facts | Annotations on user-defined types and fields; `isSealed`; enum values (`ThriftEnumValueDefinition`); field custom defaults, which dynamic struct values need. | Every fact read back from built types; absent facts. |

## Phase 2 commits

| # | Commit | Contents | Validation |
|---|---|---|---|
| 9 | Converter | `ThriftHackTypeDefinition` in the Hack codegen: a type's entry from the SyntaxGraph the codegen already has, with custom defaults and non-standard annotations. `SGSerializableTypeSystemExporter` stays as it is: it refuses both, and other teams pin its bytes. | Entries for `thrift/conformance/if/type_system_fixture.thrift` byte-identical to C++ (the `schema` conformance cases, `gen-schema`). |
| 10 | Definition constant | Under the `type_definitions` compiler option, codegen emits each type's compact entry, in base64, as `FBTHRIFT_TYPE_DEFINITION` on struct, union and exception classes and on `<Enum>_TEnumStaticMetadata`, which implement `IThriftTypeDefinition`. Types that refer to a type without a URI, or to a struct generated as a trait, get none, so codegen never fails. A type with a field whose type comes from a package without the option still gets one; the linked type system can read its fields once that package opts in. The conformance fixture's package is the first compiled with it. TODO(T293740874): emit for every package, then remove the option. | Both codegen paths emit every fixture entry, each decoding to the converter's bytes, which survive a round trip, hard string and number values included; no entry without the option or for a type that refers to one without a URI; no change to `SPEC` or `ThriftTypeInfo`. |
| 11 | Linked backing | `ThriftLinkedTypeSystem`: definition lookup on `ThriftTypeRegistry` (URI → class → constant), `forStruct`, `forStructClass`, `forEnum`, `getStructClass`, `getEnumClass`; source-identifier lookups from the entries. | Tests over generated fixtures, including adapted, wrapped and `@hack.Name`-renamed types. |

## Risks

- **Converter fidelity.** The byte-identity check against C++ (the `schema` conformance cases, `gen-schema`) keeps Hack from publishing definitions that differ from C++. C++ writes a node's annotations, and the entries of a set or map in a custom default or annotation value, in hash order. So two or more non-standard annotations on one node, or two or more entries in one such set or map, can't match byte for byte. The converter sorts annotations by URI and keeps set and map entries in the order written.
- **Rollout.** Emitting for every package regenerates all of www's generated Thrift files and grows each by one constant per type, so it starts behind the `type_definitions` option; nothing in phase 1 or in Thrift Path waits for it.
- **Types without a URI** are common in www and get no `ThriftTypeRef`, as in C++. They need a package to be used with paths.
- **First-use cost** of decoding a type's entry: once per class per request, memoized.

## Alternatives considered

The choice of representation and of where linked-in facts come from (`SPEC`, metadata, new constants next to `SPEC`, `ThriftTypeInfo`, existing schema bundling, a sandbox cache) is in the strategy's Appendix B.

- **`BaseTypeEnum` from `type.thrift` as the kind:** it has `Void` and `Exception` and lacks `ANY` and `OPAQUE_ALIAS`, so C++ code that switches on `TypeRef::Kind` wouldn't port directly.
- **One class with all kinds' state, the shape of the C++ `TypeRef`:** fewer classes, but asking for a fact the kind doesn't have becomes a runtime error, and kind-specific facts pile up as nullable properties.
- **Separate ref and node classes** (C++ `TypeRef` and `StructNode`; Python `StructTypeRef.node`; the Hack SyntaxGraph's `SGStructTypeRef` and `SGStructNode`): an extra object per user-type reference and an extra hop on every field lookup, and their reasons don't apply. C++ needs value handles and owned nodes; Python builds nodes in two phases and keys dicts by edges; the SyntaxGraph has typedef refs.
- **Pure primitive accessors.** A new object per call costs about 100 ns on every lookup. Memoized static accessors (as Python caches its primitives) share them, but a memoized static method that returns an object needs an entry in the `MUTABLE_MEMOIZE_RETURN_WITHOUT_ACCESS_GLOBALS` lint allowlist. No planned consumer, and no C++ or Python use, needs a pure caller, so primitives are enum-class constants read with `write_props`.
- **Case types for groups of kinds** (for example "a set or map type"): added when a consumer needs one; the sealed abstract classes cover the groups used so far.

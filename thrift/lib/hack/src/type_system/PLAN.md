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
| `TypeSystemHasher`, `DigestMode` | `ThriftTypeSystemHasher`, `ThriftTypeSystemDigestMode` | 3 |
| `AccumulatingTypeSystem` | `ThriftAccumulatingTypeSystem` | 3 |
| Source identifiers of registered types | source info in `FBTHRIFT_TYPE_DEFINITION` | 3 |
| `SerializableRecord::fromThrift` checks | `ThriftSerializableRecordValidator`, `ThriftInvalidRecordException` | 3 |

Phase 1 needs no codegen change; Thrift Path is built and tested on it. Phase 2 makes generated types available and rolls out with codegen. Phase 3 adds more of what C++ offers over type systems; what is still missing is listed under README 'Toward C++ parity'.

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
| 9 | Converter | `ThriftHackTypeDefinition` in the Hack codegen: a type's entry from the SyntaxGraph the codegen already has, with custom defaults and non-standard annotations. `SGSerializableTypeSystemExporter` stays as it is: it refuses both, and other teams pin its bytes. | Entries for `thrift/conformance/if/type_system_fixture.thrift` byte-identical to C++ (the `schema` conformance cases, `gen-schema`; `schema-test-hack`): checked by a local replay of the generated suite until the Hack tier is deployed and `hack/SchemaTest/*` leaves the nonconforming list. |
| 10 | Definition constant | For the packages `ThriftMeerkatStep::TYPE_DEFINITION_PACKAGES` lists, the conformance and linked type system fixtures, codegen emits each type's compact entry, in base64, as `FBTHRIFT_TYPE_DEFINITION` on struct, union and exception classes and on `<Enum>_TEnumStaticMetadata`, which implement `IThriftTypeDefinition`. Types that refer to a type without a URI, or to a struct generated as a trait, get none, so codegen never fails. No package option sets it. A type with a field whose type comes from another package still gets one; the linked type system can read its fields once that package carries definitions too. TODO(T293740874): move definitions to a sandbox cache, then remove the list. | Both codegen paths emit every fixture entry, each decoding to the converter's bytes, which survive a round trip, hard string and number values included; no entry when off or for a type that refers to one without a URI; no change to `SPEC` or `ThriftTypeInfo`. |
| 11 | Linked backing | `ThriftLinkedTypeSystem`, one per request from `get()` so each entry is decoded once: definition lookup on `ThriftTypeRegistry` (URI → class → `FBTHRIFT_TYPE_DEFINITION`), `forStruct`, `forStructClass`, `forEnum`. Decoding an entry needs `write_props`, which definition lookups already allow. Lookups by source or location return nothing until the source index below lands. | Tests over the conformance fixture and a www fixture, both carrying type definitions: structs, unions, exceptions and enums; adapted, wrapped and recursive fields; a `@hack.Name`-renamed union; a struct with a field whose type comes from a package without type definitions is found, but its fields can't be read. |

## Phase 3 commits

| # | Commit | Contents | Validation |
|---|---|---|---|
| 12 | Digests | `ThriftTypeSystemHasher`: C++ `TypeSystemHasher`'s SHA-256 digests of type systems, types, definitions and type ids, full or structural. The `schema` response carries both digests. | Order independence and structural mode in Hack; the C++ golden digests; every `schema` case matches the C++ digests in a local replay of the generated suite (the Hack tier isn't deployed, so `hack/SchemaTest/*` stays nonconforming). |
| 13 | Accumulating type system | `ThriftAccumulatingTypeSystem`: batches folded into flat lookups, repeats compared by digest, failed batches leave it unchanged. | Ported C++ `AccumulatingTypeSystemTest` cases. |
| 14 | Source info on linked types | `FBTHRIFT_TYPE_DEFINITION` carries the IDL file (`file://` and the path thrift2ast was given, as C++ builds it) and name. Both of meerkat's compile paths give thrift2ast the www-relative path, so generated bytes don't depend on the checkout. `getSourceIdentifierForUserDefinedType` reads it and becomes `[write_props]`. | Linked fixture types, a renamed type and a type from an IDL synced from fbcode report their www-relative file and IDL name. |
| 15 | Record checks | `ThriftSerializableRecordValidator`, shared by definition checks and `ThriftDynamicValue::fromRecord`; `ThriftInvalidRecordException`. | Invalid records (empty, NaN, `-0.0`, text that isn't UTF-8, repeated set elements or map keys) rejected as custom defaults, annotation values and values; conformance `INVALID_RECORD` cases. |
| 16 | Source lookups on linked types (next) | `getUserDefinedTypeBySourceIdentifier` and `getUserDefinedTypesAtLocation` on `ThriftLinkedTypeSystem`, from one index by location over every class implementing `IThriftTypeDefinition` (its URI, location and name), as C++ `SchemaBackedResolver` indexes its schemas. The same walk over `ThriftTypeInfoCache`'s classes can run per request or once at sandbox-build time; the build-time index keeps lookups from loading every generated class. Two types at one location and name throw C++'s duplicate message. | Lookup by file and name; every type at a location; an unknown file; a duplicate rejected. |

## Risks

- **Converter fidelity.** The byte-identity check against C++ (the `schema` conformance cases, `gen-schema`) keeps Hack from publishing definitions that differ from C++. C++ writes a node's annotations, and the entries of a set or map in a custom default or annotation value, in hash order. So two or more non-standard annotations on one node, or two or more entries in one such set or map, can't match byte for byte. The converter sorts annotations by URI and keeps set and map entries in the order written.
- **Rollout.** Emitting for every package would regenerate all of www's generated Thrift files and grow each by one constant per type, so definitions stay on a fixed list of fixture packages and move to a sandbox cache instead (TODO T293740874); nothing in phase 1 or in Thrift Path waits for it.
- **Types without a URI** are common in www and get no `ThriftTypeRef`, as in C++. They need a package to be used with paths.
- **First-use cost.** Each type's entry is decoded once per request, on its first lookup. Measured with `phps --force-standalone-jit`, best of 5 rounds:

  | | first lookup | later lookups |
  |---|---|---|
  | 5-field struct (255-byte entry) | 22 µs | 58 ns |
  | conformance `Everything`: custom defaults, annotations (1.1 KB) | 112 µs | 58 ns |
  | the same types on a serialized type system | | 34 ns |

  Nearly all of the first lookup is the native compact reader building the entry's objects (without it: 60 µs and 236 µs); finding the class takes 5.5 µs. A request touching many rich types pays about 0.1 ms for each. If that shows up in profiles, codegen can emit the entry in a form that needs no decoding.

## Alternatives considered

The choice of representation and of where linked-in facts come from (`SPEC`, metadata, new constants next to `SPEC`, `ThriftTypeInfo`, existing schema bundling, a sandbox cache) is in the strategy's Appendix B.

- **`BaseTypeEnum` from `type.thrift` as the kind:** it has `Void` and `Exception` and lacks `ANY` and `OPAQUE_ALIAS`, so C++ code that switches on `TypeRef::Kind` wouldn't port directly.
- **One class with all kinds' state, the shape of the C++ `TypeRef`:** fewer classes, but asking for a fact the kind doesn't have becomes a runtime error, and kind-specific facts pile up as nullable properties.
- **Separate ref and node classes** (C++ `TypeRef` and `StructNode`; Python `StructTypeRef.node`; the Hack SyntaxGraph's `SGStructTypeRef` and `SGStructNode`): an extra object per user-type reference and an extra hop on every field lookup, and their reasons don't apply. C++ needs value handles and owned nodes; Python builds nodes in two phases and keys dicts by edges; the SyntaxGraph has typedef refs.
- **Pure primitive accessors.** A new object per call costs about 100 ns on every lookup. Memoized static accessors (as Python caches its primitives) share them, but a memoized static method that returns an object needs an entry in the `MUTABLE_MEMOIZE_RETURN_WITHOUT_ACCESS_GLOBALS` lint allowlist. No planned consumer, and no C++ or Python use, needs a pure caller, so primitives are enum-class constants read with `write_props`.
- **Case types for groups of kinds** (for example "a set or map type"): added when a consumer needs one; the sealed abstract classes cover the groups used so far.

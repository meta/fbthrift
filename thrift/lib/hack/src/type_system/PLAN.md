# Thrift type system for Hack: execution plan

Task: T293740874. Design: [README.md](README.md). Prerequisite for Thrift Path ([../path/PLAN.md](../path/PLAN.md)). Delete this file when both commits have landed.

## Scope

Only what Thrift Path needs, over the types generated into www.

| C++ feature | Hack |
|---|---|
| `TypeRef`: kind, predicates, element, key and value types | `ThriftTypeRef`, `ThriftTypeRefKind` |
| `TypeSystem`: primitives, containers, `getUserDefinedType`, `UserDefined` | `ThriftTypeSystem`, `ThriftLinkedTypeSystem` |
| `StructuredNode` field lookup by id and name; `FieldDefinition` id, name, type | on `ThriftTypeRef`; `ThriftFieldDefinition` |
| `uri()`, `TypeId` name, `isEqualIdentityTo` | `getUri()`, `getTypeName()`, `isEqualIdentityTo()` |

Everything else in `TypeSystem.h` is listed under [Toward C++ parity](README.md#toward-c-parity) and isn't planned.

## Commits

| # | Commit | Contents | Validation |
|---|---|---|---|
| 1 | Core | `ThriftTypeRefKind`, `ThriftTypeRef` (kind, predicates, children, bridges), `ThriftTypeSystem` and `ThriftLinkedTypeSystem` (primitives, containers, `forStruct`, `forEnum`), interning, `ThriftInvalidTypeException`. | Unit tests over the protocol test fixtures: every kind, nested containers, adapted and wrapped fields. |
| 2 | Fields, names, identity | `ThriftFieldDefinition`, field lookup, `getUri`, `getTypeName`, `isEqualIdentityTo`, `getUserDefinedType`, `userDefined`. | Unit tests, including URI-less and `@hack.Name`-renamed types; type names match C++ for every kind. |

## Risks

- **URI-less types** are common in www. They work everywhere except where a name is needed: `getUri()` throws, so a path rooted at one can't be printed, as in C++. If that blocks a consumer, add the IDL name constant described in the README.
- **Registry lookup cost** for `getUri()` on hot paths: memoize per interned type.

## Alternatives considered

- **Raw specs instead of a type object:** no identity, nested spec types are untyped below 4 levels, and kind and names would be recomputed by every caller.
- **Definition classes now (`StructuredNode`, `EnumNode`, full `FieldDefinition`):** C++ parity, but Thrift Path needs only field id, name and type. They can be added later without changing this API.
- **Generated-code-only API (no abstract `ThriftTypeSystem`, class names in signatures):** simpler today, but a serialized-type-system source would need a second API.
- **`BaseTypeEnum` from `type.thrift` as the kind, plus `isAny()`:** no new enum, but it has `Void` and `Exception` and lacks `ANY`, so C++ code that switches on `TypeRef::Kind` wouldn't port directly.
- **Memoizing types by URI:** URI-less types have no key, and it needs a registry lookup per call. Class names are unique.
- **Type system as a serializer foundation:** compact and binary run in the HHVM extension; Hack-side encoder cost is property access, not spec reads.

**IDL names, if ever needed.** A generated constant was chosen over:
- a sandbox cache over a new attribute: adds build-time reflection and cache infrastructure to read a literal;
- a memoized static method: a call around a literal;
- the IDL name in `ThriftTypeInfo`: grows the type-info and URI hash-prefix caches that existing readers use;
- struct metadata (`getStructMetadata()`): rebuilt on every call;
- `getName()`: returns the Hack name, which `@hack.Name` and `@hack.NamePrefix` change, and enums don't have it.

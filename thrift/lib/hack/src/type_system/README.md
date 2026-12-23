# Thrift type system for Hack

A runtime description of Thrift types: kind, elements, keys, values, fields, URI and identity. It is the Hack counterpart of the C++ `TypeRef` and `TypeSystem` (`thrift/lib/cpp2/dynamic/TypeSystem.h`). The execution plan is in [PLAN.md](PLAN.md); the overall direction is in the [dynamic Thrift for Hack strategy](https://docs.google.com/document/d/1deWU6OHRbkusQYb8orYldxBdx_GEGk2z0e8BQr1yMfk/edit).

Types from every source are held in one form: `SerializableTypeSystem` entries (`thrift/lib/thrift/type_system.thrift`), the struct C++ uses to ship type systems as data. The API uses the C++ names and doesn't expose where a type came from.

## Usage

```hack
$ts = ThriftLinkedTypeSystem::get();
$t = $ts->forStruct<MyStruct>();                // ThriftStructTypeRef
$users = $t->atName('users');           // ThriftFieldDefinition
$users->presence();                          // PresenceQualifier::UNQUALIFIED
$map = $users->type() as ThriftMapTypeRef;
$map->valueType()->typeName();            // 'meta.com/thrift/test/UserProfile'
ThriftTypeSystem::listOf(ThriftTypeSystem::i32())->typeName();  // 'list<i32>'

$other = ThriftSerializedTypeSystem::fromStruct($serializable_type_system);
$other->userDefined('meta.com/thrift/test/UserProfile');
```

## Classes

| Hack | C++ | Role |
|---|---|---|
| `ThriftTypeSystem` | `TypeSystem` | Abstract: primitives, containers, lookup by URI. |
| `ThriftSerializedTypeSystem` | `SerializableTypeSystem` read through `TypeSystemBuilder` | Types from a `SerializableTypeSystem`: another schema version, an artifact, a conformance request. |
| `ThriftAccumulatingTypeSystem` | `AccumulatingTypeSystem` | A type system that grows batch by batch with flat lookups; a repeated URI is dropped when its digest matches, and otherwise throws or is dropped, as `$resolution` says. |
| `ThriftTypeSystemHasher` | `TypeSystemHasher` | SHA-256 digests of type systems, types, definitions and type ids, equal to C++'s; full or structural (`ThriftTypeSystemDigestMode`). |
| `ThriftTypeSystemBuilder` | `TypeSystemBuilder` | Types defined in code, for tests. Produces entries. |
| `ThriftTypeDefinitionHelper` | `TypeSystemBuilder::DefinitionHelper` | Builds definitions for `addType`: fields, structs, unions, enums, opaque aliases, source info. |
| `ThriftTypeIds` | `TypeIds` | Builds the generated `TypeId`s that name field and alias types in definitions. |
| `ThriftLinkedTypeSystem` | `SchemaRegistry` | Types of the generated classes in this build. Adds entry points from a class. |
| `ThriftTypeRef` | `TypeRef` | Sealed base of one class per kind: kind, wire type, name, identity. |
| `ThriftPrimitiveTypeRef` | `TypeRef` of a primitive kind | `bool` to `binary`, and `any`. |
| `ThriftListTypeRef`, `ThriftSetTypeRef`, `ThriftMapTypeRef` | `TypeRef::List`, `Set`, `Map` | Element, key and value types. |
| `ThriftUserDefinedTypeRef` | `DefinitionRef` | Sealed base of the user-defined kinds: URI, annotations. |
| `ThriftStructuredTypeRef` (`ThriftStructTypeRef`, `ThriftUnionTypeRef`) | `StructuredNode` (`StructNode`, `UnionNode`) | Fields, sealed. |
| `ThriftEnumTypeRef` | `EnumNode` | Values. |
| `ThriftEnumValueDefinition` | `EnumNode::Value` | An enum value: name, datum, annotations. |
| `ThriftOpaqueAliasTypeRef` | `OpaqueAliasNode` | Target type. |
| `ThriftTypeRefKind` | `TypeRef::Kind` | `BOOL BYTE I16 I32 I64 FLOAT DOUBLE STRING BINARY ANY LIST SET MAP STRUCT UNION ENUM OPAQUE_ALIAS`. |
| `ThriftFieldDefinition` | `FieldDefinition` | A field: id, name, type, presence (the generated `PresenceQualifier` from `type_system.thrift`, as in C++), custom default, annotations. |
| `ThriftSourceIdentifier` | `SourceIdentifier` | The IDL file and name a type is defined at. |
| `ThriftSerializableRecordValidator` | `SerializableRecord::fromThrift` checks | Rejects records no value can hold: empty, NaN, `-0.0`, text that isn't UTF-8, a repeated set element or map key. |
| `ThriftInvalidRecordException` | `std::invalid_argument` from `SerializableRecord` | Such a record. |
| `ThriftInvalidTypeException` | `InvalidTypeError` | Invalid definition, unknown URI, absent field. |

## API

```
ThriftTypeSystem
  static bool(), byte(), i16(), i32(), i64(), float(), double(), string(), binary(), any()
  static listOf(ThriftTypeRef), setOf(ThriftTypeRef), mapOf(ThriftTypeRef, ThriftTypeRef)
  getUserDefinedType(string $uri): ?ThriftUserDefinedTypeRef
  userDefined(string $uri): ThriftUserDefinedTypeRef   throws if unknown
  resolveTypeId(TypeId): ThriftTypeRef                 the type a generated `TypeId` names
  resolveAnyType(TypeStruct), static toAnyType(type)   the type an `any` names, and back (C++ TypeSystemTraits)
  static isValidAnyType(TypeStruct): bool             C++ `Type::isValid`
  getKnownUris(): ?keyset<string>                      null if not enumerable
  getUserDefinedTypeBySourceIdentifier(ThriftSourceIdentifier), getSourceIdentifierForUserDefinedType(type)
  getUserDefinedTypesAtLocation(string $location): dict<name, ThriftUserDefinedTypeRef>

ThriftSerializedTypeSystem extends ThriftEntryTypeSystem
  static fromStruct(SerializableTypeSystem), fromBytes(string $compact)
  toSerializable(): SerializableTypeSystem              own types only, sorted by URI

ThriftTypeSystemBuilder
  addType(uri, SerializableTypeDefinition, ?SerializableThriftSourceInfo)   throws on a duplicate URI
  addTypes(SerializableTypeSystem)
  toSerializable(): SerializableTypeSystem, build(): ThriftSerializedTypeSystem
  buildLayeredOn(ThriftTypeSystem $base)               adds to the base; URI and source conflicts throw
  static buildPrunedFrom(ThriftTypeSystem, vec<string> $roots, named include_source_info = true)

ThriftAccumulatingTypeSystem(named digest_mode = FULL, named resolution = ERROR, named ?ThriftTypeSystem base = null) extends ThriftEntryTypeSystem
  addTypes(SerializableTypeSystem), addType(uri, entry), addTypesFrom(ThriftTypeSystem), addTypeFrom(ThriftTypeSystem, type)
  size(), isEmpty()
  a conflict throws ThriftTypeSystemMergeConflictException, whose uri() names the URI

ThriftTypeSystemHasher(ThriftTypeSystemDigestMode $mode = FULL)
  digestTypeSystem(ThriftTypeSystem), digestSerializableTypeSystem(SerializableTypeSystem)
  digestTypeByUri(ThriftTypeSystem, string), digestDefinition(SerializableTypeDefinition), digestTypeId(TypeId)

ThriftTypeDefinitionHelper
  static field(named id, name, presence, type_id, custom_default, annotations)
  static struct(fields, named is_sealed, annotations), union(...), enum(vec<enumValue(name, value)>), opaqueAlias(TypeId)
  static sourceInfo(location, name)

ThriftTypeIds
  static bool() … any(), uri(string), list(TypeId), set(TypeId), map(TypeId, TypeId)

ThriftLinkedTypeSystem extends ThriftTypeSystem      types of generated classes that carry type definitions
  static get()                                        one per request
  forStruct<reify T as IThriftStruct>(): ThriftStructuredTypeRef, forStructClass(classname<IThriftStruct>)
  forEnum(classname<mixed> $enum): ThriftEnumTypeRef
  source of a type: from its entry; lookups by source or location return nothing

ThriftTypeRef (sealed)
  kind(), isStructured(), isStruct(), isUnion(), isEnum(), isAny(), isOpaqueAlias(), isList(), isSet(), isMap()
  wireType(): TType                                  the type protocols write; an opaque alias's is its target's
  asList(), asSet(), asMap(), asStructured(), asStruct(), asUnion(), asEnum(), asOpaqueAlias()
                                                     narrow or throw ThriftInvalidTypeException; an alias answers only asOpaqueAlias()
  typeName(): string                                 `TypeId` name: URI, `list<x>`, `map<k, v>`
  isEqualIdentityTo(ThriftTypeRef): bool
  id(): TypeId                                       the generated `TypeId`, as definitions refer to the type

ThriftListTypeRef, ThriftSetTypeRef    elementType()
ThriftMapTypeRef                       keyType(), valueType()

ThriftUserDefinedTypeRef (sealed)      uri(), annotations()
ThriftStructuredTypeRef (sealed)       fields() in definition order; atId(int), atName(string)
                                       throw if absent; tryAtId(int), tryAtName(string) null if absent;
                                       isSealed()
ThriftEnumTypeRef                      values() in definition order, namesByValue(): dict<int, string>
ThriftOpaqueAliasTypeRef               targetType()

ThriftFieldDefinition
  id(), name(), type(), presence(), customDefault(), annotations()
ThriftEnumValueDefinition
  name(), datum(), annotations()
```

## How it works

```
 generated definition constant ──► ThriftLinkedTypeSystem ─────┐
   (via ThriftTypeRegistry)                                     │
 ThriftTypeSystemBuilder ──────────────────────────────────────┼──► SerializableTypeDefinitionEntry ──► ThriftTypeRef
 SerializableTypeSystem (data) ──► ThriftSerializedTypeSystem ─┘      one per URI
```

- **One class per kind,** sealed, as in Python's port; C++ pairs `TypeRef::Kind` with node classes the same way. Each fact lives only on the kinds that have it, so asking a list for its fields is a type error. Code that handles several kinds switches on `kind()`, which Hack checks for every case, and narrows with `asList()` and the like. Hot loops (the codec, protocols) dispatch that way too, never through a method on each class.
- **A module,** `thrift.type_system`. Constructors are `internal`: only type systems create types.
- **One form.** Every backing produces a `SerializableTypeDefinitionEntry` per URI, and `ThriftTypeRef` reads only entries. A field's type is a `TypeId`: a primitive, a container of `TypeId`s, or the URI of a user type, resolved through the same type system on first use.
- **Linked-in types.** Codegen converts each generated type to its entry and emits it, compact-encoded in base64, as `FBTHRIFT_TYPE_DEFINITION` on the class (on `<Enum>_TEnumStaticMetadata` for enums), for now only for the packages `ThriftMeerkatStep` lists, the conformance and linked type system fixtures; no package option sets it. A type gets none if it has no URI, is generated as a trait (`@hack.StructAsTrait`), or refers, directly or through other types, to one that gets none. A type with a field whose type comes from a package without definitions still gets one, but its fields can be read only once that package carries them. `ThriftLinkedTypeSystem` finds the class through `ThriftTypeRegistry` and decodes the constant on first lookup. There is one per request, from `get()`, so each entry is decoded once and every caller shares its types; decoding needs `write_props`, which definition lookups on every type system already allow. `ThriftTypeInfo` and its caches are unchanged. Linked types report terse and required fields as `UNQUALIFIED`, as C++ `SyntaxGraph` does (a C++ TODO), so codecs write them even at their default; the converter keeps that, though the Hack SyntaxGraph has the raw qualifier. Each entry carries its source the way C++ builds it: `file://` and the IDL's path, and the IDL name. C++ registries don't bundle standard annotations either: entries leave out annotations under `facebook.com/thrift/annotation/`, and a struct marked `@thrift.Sealed` is not sealed.
- **`SPEC` isn't read.** It describes how a type is stored in Hack (adapters, field wrappers, container classes), is typed only a few levels deep and has no presence. It stays with the serializers. Adapters and wrappers aren't part of a type.
- **Interning.** A user-defined type is created once per type system, on first lookup by URI, so a recursive field's type is its parent. Primitives are shared by every type system, as in C++: each is one constant of the internal enum class `ThriftPrimitiveTypes`. Reading an enum-class constant needs `write_props` (the first read builds it), so the primitive accessors, and every lookup that can return a primitive, are `[write_props]`; kind checks stay pure. Containers are small and created per call; compare types with `isEqualIdentityTo`.
- **Identity** follows C++ `TypeId` equality: kind, URI and children.
- **Checks.** Definitions are checked as C++ checks them, with its messages: each definition when it's added (unique field ids, names and enum mappings; optional union fields; terse fields without custom defaults; opaque alias targets that aren't user types), and the whole type system when it's built (referenced URIs defined, annotations are structs, custom defaults and annotation values hold no repeated set element or map key, NaN, `-0.0`, text that isn't UTF-8 or empty record, unique source identifiers). Both the builder and serialized type systems run them.
- **`any`.** The standard `AnyStruct` (`facebook.com/thrift/type/Any`) is kind `ANY`, as in C++.
- **Names.** Field names are IDL names. Types are named by URI; Hack class names are never used as names.
- **Types without a URI have no `ThriftTypeRef`,** as in C++ and Python: entries are keyed by URI. `forStruct` throws the C++ message for them.
- **Opaque aliases** come only from the builder and serialized type systems; generated types never have them.
- **Dependencies.** Decoding entries uses the existing serializers on the generated `SerializableTypeSystem` classes. The type system never depends on the dynamic codec.
- **Digests** are computed from definitions, never from types, and match C++ `TypeSystemHasher` byte for byte, including where its encoding collides. Field-set and list records, enum values and type system entries are written without a count, so `{1: {2: x}}` and `{1: {}, 2: x}` share a digest, as do `[[a], b]` and `[[a, b]]`; in `STRUCTURAL` mode, where annotations add no bytes, an enum value can read as the next entry's URI and kind. Fixing it changes every digest, which C++, Rust, Python and Hack would have to adopt together under a new digest version, with stored digests (TXL, ZippyDB schema sync, DocDB) migrated; until then Hack matches C++ and `testEncodingCollidesAsCpp` pins the cases.

## Toward C++ parity

Planned, each additive to the API above:

- **Lookups by source on linked types:** `getUserDefinedTypeBySourceIdentifier` and `getUserDefinedTypesAtLocation` need an index from IDL file to generated classes, which `ThriftTypeRegistry` (keyed by URI) doesn't have. Entries already carry their source, so `getSourceIdentifierForUserDefinedType` works.
- **A SyntaxGraph source,** for a runtime SyntaxGraph beyond types.

## Changing this code

- **Match C++.** Names, kinds and semantics follow `TypeSystem.h`. New concepts land in C++ first.
- **One form.** A new source produces `SerializableTypeSystem` entries; nothing reads source-specific data.
- **No source-level structure.** Files, includes, typedefs, constants, services and source locations belong to SyntaxGraph (`www/flib/thrift/syntax_graph`), which reaches the type system only through the exporter to entries. Don't add them here.
- **Don't slow down existing surfaces.** Never add facts to `SPEC` or `ThriftTypeInfo`, which serializers and existing caches read.
- **Keep the public API source-agnostic.** Only `ThriftLinkedTypeSystem` mentions generated classes.
- **Tests** cover every kind, nested containers, unions, enums, opaque aliases, recursive types and identity across type systems, over built and serialized types; linked-in tests use generated fixtures.

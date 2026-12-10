# Thrift type system for Hack

A runtime description of Thrift types: kind, elements, keys, values, fields, URI and identity. It is the Hack counterpart of the C++ `TypeRef` and `TypeSystem` (`thrift/lib/cpp2/dynamic/TypeSystem.h`). The execution plan is in [PLAN.md](PLAN.md); the overall direction is in the [dynamic Thrift for Hack strategy](https://docs.google.com/document/d/1deWU6OHRbkusQYb8orYldxBdx_GEGk2z0e8BQr1yMfk/edit).

Types from every source are held in one form: `SerializableTypeSystem` entries (`thrift/lib/thrift/type_system.thrift`), the struct C++ uses to ship type systems as data. The API uses the C++ names and doesn't expose where a type came from.

## Usage

```hack
$ts = ThriftLinkedTypeSystem::get();
$t = $ts->forStruct<MyStruct>();
$t->kind();                                  // ThriftTypeRefKind::STRUCT
$users = $t->atName('users');           // ThriftFieldDefinition
$users->presence();                          // ThriftPresenceQualifier::UNQUALIFIED
$users->type()->valueType()->uri();    // 'meta.com/thrift/test/UserProfile'
$ts->listOf(ThriftTypeSystem::i32())->typeName();  // 'list<i32>'

$other = ThriftSerializedTypeSystem::fromStruct($serializable_type_system);
$other->userDefined('meta.com/thrift/test/UserProfile');
```

## Classes

| Hack | C++ | Role |
|---|---|---|
| `ThriftTypeSystem` | `TypeSystem` | Abstract: primitives, containers, lookup by URI. |
| `ThriftSerializedTypeSystem` | `SerializableTypeSystem` read through `TypeSystemBuilder` | Types from a `SerializableTypeSystem`: another schema version, an artifact, a conformance request. |
| `ThriftTypeSystemBuilder` | `TypeSystemBuilder` | Types defined in code, for tests. Produces entries. |
| `ThriftLinkedTypeSystem` | `SchemaRegistry` | Types of the generated classes in this build. Adds entry points from a class. |
| `ThriftTypeRef` | `TypeRef` | One type: kind, children, fields, names, identity. Interned. |
| `ThriftTypeRefKind` | `TypeRef::Kind` | `BOOL BYTE I16 I32 I64 FLOAT DOUBLE STRING BINARY ANY STRUCT UNION ENUM OPAQUE_ALIAS LIST SET MAP`. |
| `ThriftFieldDefinition` | `FieldDefinition` | A field: id, name, type, presence. |
| `ThriftPresenceQualifier` | `PresenceQualifier` | `UNQUALIFIED OPTIONAL TERSE`. |
| `ThriftInvalidTypeException` | `InvalidTypeError` | Unknown URI, missing URI, wrong kind accessed. |

## API

```
ThriftTypeSystem
  static bool(), byte(), i16(), i32(), i64(), float(), double(), string(), binary(), any()
  listOf(ThriftTypeRef), setOf(ThriftTypeRef), mapOf(ThriftTypeRef, ThriftTypeRef)
  getUserDefinedType(string $uri): ?ThriftTypeRef
  userDefined(string $uri): ThriftTypeRef              throws if unknown

ThriftSerializedTypeSystem extends ThriftTypeSystem
  static fromStruct(SerializableTypeSystem), fromBytes(string $compact)

ThriftTypeSystemBuilder
  struct, union, enum and opaque alias definitions by URI; build(): ThriftTypeSystem

ThriftLinkedTypeSystem extends ThriftTypeSystem
  static get()
  forStruct<reify T as IThriftStruct>(), forStructClass(class<IThriftStruct>), forEnum(string $enum)
  getStructClass(ThriftTypeRef), getEnumClass(ThriftTypeRef)     bridges to generated code

ThriftTypeRef
  kind(), isStructured(), isStruct(), isUnion(), isEnum(), isAny(), isOpaqueAlias(), isList(), isSet(), isMap()
  elementType(), keyType(), valueType()        throw on other kinds
  fields(): vec<ThriftFieldDefinition>               definition order
  atId(int), atName(string)                 throw if absent
  tryAtId(int), tryAtName(string)               null if absent
  uri(): string
  typeName(): string                                 `TypeId` name: URI, `list<x>`, `map<k, v>`
  isEqualIdentityTo(ThriftTypeRef): bool

ThriftFieldDefinition
  id(), name(), type(), presence()
```

## How it works

```
 generated definition constant ──► ThriftLinkedTypeSystem ─────┐
   (via ThriftTypeRegistry)                                     │
 ThriftTypeSystemBuilder ──────────────────────────────────────┼──► SerializableTypeDefinitionEntry ──► ThriftTypeRef
 SerializableTypeSystem (data) ──► ThriftSerializedTypeSystem ─┘      one per URI
```

- **One form.** Every backing produces a `SerializableTypeDefinitionEntry` per URI, and `ThriftTypeRef` reads only entries. A field's type is a `TypeId`: a primitive, a container of `TypeId`s, or the URI of a user type, resolved through the same type system on first use.
- **Linked-in types.** Codegen converts each generated type to its entry and emits it as a constant on the class (on `<Enum>_TEnumStaticMetadata` for enums). `ThriftLinkedTypeSystem` finds the class through `ThriftTypeRegistry` and decodes the constant once per class. `ThriftTypeInfo` and its caches are unchanged. Their terse and required fields are `UNQUALIFIED`, as C++ `SyntaxGraph` reports them (a C++ TODO), so codecs write them even at their default; the converter keeps that, though the Hack SyntaxGraph has the raw qualifier.
- **`SPEC` isn't read.** It describes how a type is stored in Hack (adapters, field wrappers, container classes), is typed only a few levels deep and has no presence. It stays with the serializers. Adapters and wrappers aren't part of a type.
- **Interning.** Types are memoized per type system by URI, child types per instance.
- **Identity** follows C++ `TypeId` equality: kind, URI and children. Interned objects compare by reference first.
- **`any`.** The standard `AnyStruct` (`facebook.com/thrift/type/Any`) is kind `ANY`, as in C++.
- **Names.** Field names are IDL names. Types are named by URI; Hack class names are never used as names.
- **Types without a URI have no `ThriftTypeRef`,** as in C++ and Python: entries are keyed by URI. `forStruct` throws the C++ message for them.
- **Opaque aliases** come only from the builder and serialized type systems; generated types never have them.
- **Dependencies.** Decoding entries uses the existing serializers on the generated `SerializableTypeSystem` classes. The type system never depends on the dynamic codec.

## Toward C++ parity

Not planned; each is added when a consumer needs it, without changing the API above.

- **Definition nodes:** `StructuredNode`, `EnumNode`, and accessors for enum values, custom defaults and annotations. The entries already carry them.
- **`id()` and `resolveTypeId`,** returning the generated `facebook\thrift\type_system\TypeId`.
- **A SyntaxGraph source,** if Hack needs a runtime SyntaxGraph beyond types.

## Changing this code

- **Match C++.** Names, kinds and semantics follow `TypeSystem.h`. New concepts land in C++ first.
- **One form.** A new source produces `SerializableTypeSystem` entries; nothing reads source-specific data.
- **Don't slow down existing surfaces.** Never add facts to `SPEC` or `ThriftTypeInfo`, which serializers and existing caches read.
- **Keep the public API source-agnostic.** Only `ThriftLinkedTypeSystem` mentions generated classes.
- **Tests** cover every kind, nested containers, unions, enums, opaque aliases, recursive types and identity across type systems, over built and serialized types; linked-in tests use generated fixtures.

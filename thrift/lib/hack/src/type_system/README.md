# Thrift type system for Hack

A runtime description of Thrift types: kind, elements, keys, values, fields, URI and identity. It is the Hack counterpart of the C++ `TypeRef` and `TypeSystem` (`thrift/lib/cpp2/dynamic/TypeSystem.h`), limited to what Thrift Path (`../path/`) needs, over the types generated into www. The execution plan is in [PLAN.md](PLAN.md).

The API uses the C++ names and doesn't expose where types come from, so other sources can be added later without changing callers (see [Toward C++ parity](#toward-c-parity)). The overall direction is in the [dynamic Thrift for Hack strategy](https://docs.google.com/document/d/1deWU6OHRbkusQYb8orYldxBdx_GEGk2z0e8BQr1yMfk/edit).

## Usage

```hack
$ts = ThriftLinkedTypeSystem::get();
$t = $ts->forStruct<MyStruct>();
$t->getKind();                                  // ThriftTypeRefKind::STRUCT
$users = $t->getFieldByName('users');           // ThriftFieldDefinition
$users->getType()->getValueType()->getUri();    // 'meta.com/thrift/test/UserProfile'
$ts->listOf(ThriftTypeSystem::i32())->getTypeName();  // 'list<i32>'
```

## Classes

| Hack | C++ | Role |
|---|---|---|
| `ThriftTypeSystem` | `TypeSystem` | Abstract: primitives, containers, lookup by URI. |
| `ThriftLinkedTypeSystem` | `SchemaRegistry` | The type system over generated classes. Adds entry points from a class. |
| `ThriftTypeRef` | `TypeRef` | One type: kind, children, fields, names, identity. Interned. |
| `ThriftTypeRefKind` | `TypeRef::Kind` | `BOOL BYTE I16 I32 I64 FLOAT DOUBLE STRING BINARY ANY STRUCT UNION ENUM OPAQUE_ALIAS LIST SET MAP`. |
| `ThriftFieldDefinition` | `FieldDefinition` | A field: id, name, type. |
| `ThriftInvalidTypeException` | `InvalidTypeError` | Unknown URI, missing URI, wrong kind accessed. |

`OPAQUE_ALIAS` is in the enum to match C++; generated types never have it, since IDL can't define opaque aliases.

## API

```
ThriftTypeSystem
  static bool(), byte(), i16(), i32(), i64(), float(), double(), string(), binary(), any()
  listOf(ThriftTypeRef), setOf(ThriftTypeRef), mapOf(ThriftTypeRef, ThriftTypeRef)
  getUserDefinedType(string $uri): ?ThriftTypeRef
  userDefined(string $uri): ThriftTypeRef              throws if unknown

ThriftLinkedTypeSystem extends ThriftTypeSystem
  static get()
  forStruct<reify T as IThriftStruct>(), forStructClass(classname<IThriftStruct>)
  forEnum(enumname<int>)

ThriftTypeRef
  getKind(), isBool() … isMap(), isStructured()
  getElementType(), getKeyType(), getValueType()        throw on other kinds
  getFields(): vec<ThriftFieldDefinition>               declaration order
  getField(int), getFieldByName(string)                 throw if absent; nullable `find*` variants
  getUri(): string                                      throws if the type has none, as C++ does
  getTypeName(): string                                 `TypeId` name: URI, `list<x>`, `map<k, v>`
  isEqualIdentityTo(ThriftTypeRef): bool
  getStructClass(), getEnumClass(), getSpec()           bridges to generated code; null for other sources

ThriftFieldDefinition
  getId(), getName(), getType()
```

## How it works

- **Data.** Kind, children, field ids, names and the Hack representation come from the generated `SPEC` and `FIELDMAP` constants. URIs come from the `ThriftTypeInfo` attribute through `ThriftTypeRegistry`, which stays unchanged: the type system reads it as its URI index. No new generated code is needed.
- **A thin handle over one spec node.** A type holds its spec node by reference (specs are class constants, so nothing is copied) and computes kind and names on first use.
- **IDL view, Hack representation kept.** Kind, names and identity are IDL-level. The spec node still carries the container format, adapters and wrappers at every level, for consumers that walk Hack values. An adapted field and a plain field of the same IDL type are distinct objects that are identity-equal.
- **Interning.** Struct and enum types are memoized by class name, child types per instance. No cache is keyed on a struct value: a struct computes its memoization key by compact-serializing itself.
- **Identity** follows C++ `TypeId` equality: kind, URI and children. Interned objects compare by reference first.
- **`any`.** The standard `AnyStruct` (`facebook.com/thrift/type/Any`) is kind `ANY`, as in C++.
- **Names.** Field names are IDL names (`@hack.Name` doesn't apply to struct fields). Types are named by URI only; Hack class names are never used as names, because `@hack.Name`, `@hack.NamePrefix` and namespaces rename classes. A type without a URI has no name, and `getUri()` throws, as in C++.
- **No serializer dependency.** Serializers may depend on the type system, never the reverse.
- **Purity.** Everything is `[]`. Registry lookups are sandbox-cached and pure.

## Toward C++ parity

Not planned; each is added when a consumer needs it, without changing the API above.

- **Definitions:** `StructuredNode`, `EnumNode`, and field presence, custom defaults and annotations. Presence needs optional field ids, which `SPEC` doesn't carry; they would go in a new generated constant.
- **IDL names (`debugName`)** for types without a URI: a generated `THRIFT_NAME` constant on each struct, union and exception class and on each `<Enum>_TEnumStaticMetadata` class, like `THRIFT_SVC_NAME` on `<Service>StaticMetadata`. It mirrors C++, where the name is a constant on the class (`__fbthrift_constexpr_class_name`) and on `TEnumTraits`. Typedefs need none: they are transparent.
- **`id()` and `resolveTypeId`,** returning the generated `facebook\thrift\type_system\TypeId`.
- **Other sources:** a serialized type system (`SerializableTypeSystem`, already generated in www) for intern types in prod and other schema versions, and optionally a SyntaxGraph source. Their types return null from the generated-code bridges.

## Changing this code

- **Match C++.** Names, kinds and semantics follow `TypeSystem.h`. New concepts land in C++ first.
- **Don't slow down existing surfaces.** New schema facts go into new generated constants, never into `SPEC` or `ThriftTypeInfo`, which serializers and existing caches read.
- **Keep the public API source-agnostic.** Only the bridges mention generated code.
- **Keep it pure and serializer-free.**
- **Tests** cover every kind, nested containers, unions, enums, URI-less types, adapted and wrapped fields, and identity across distinct instances.

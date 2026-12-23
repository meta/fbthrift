# Dynamic Thrift values for Hack

Thrift values typed by a `ThriftTypeRef` ([../type_system/README.md](../type_system/README.md)), a codec driven by the type, and bridges to generated objects. They are the Hack counterparts of the C++ `DynamicValue` (`thrift/lib/cpp2/dynamic/DynamicValue.h`), `serializeValue` and `deserializeValue` (`Serialization.h`), and `toDynamicValue` and `fromDynamicValue` (`ValueConversion.h`). The Python port (`thrift/lib/python/schema`: `_datum.py`, `dynamic_value.py`, `serialization.py`) is the precedent for a language without templates. The execution plan is in [PLAN.md](PLAN.md).

## Usage

```hack
$type = ThriftLinkedTypeSystem::get()->forStruct<MyKey>();
$value = ThriftDynamicBridge::toDynamicValue($type, $my_key);   // generated object → value
$value->writeTo($protocol);                                      // C++ semantics
$copy = ThriftDynamicValue::readFrom($type, $protocol);
```

## Classes

| Hack | C++ | Role |
|---|---|---|
| `IThriftDynamicValue` | `DynamicValue` | Immutable value: a `ThriftTypeRef` plus its data, checked when built. Sealed, with a class per kind of value (`ThriftDynamicPrimitive`, `ThriftDynamicList`, …). `writeTo` writes it (`serializeValue`); `toRecord` gives its `SerializableRecord` (`toSerializableRecord`). |
| `ThriftDynamicAny` | `Any` | An `any` value, from `asAny()`. `load` and `loadAs` read the value it holds (`Any::load`); `ThriftDynamicValue::makeAnyOf` stores one (`Any::store`), through compact, binary or SimpleJSON; `anyStruct` gives the `AnyStruct`. Equal when type, protocol and bytes are, as C++ `AnyData`. |
| `ThriftDynamicValue` | `DynamicValue` factories | Makes values: `make*`, `makeDefault`, `fromRecord`, and `readFrom` (`deserializeValue`). Compact, Binary, SimpleJSON and JSON5 are supported. `fromAnnotationRecords` and `toAnnotationRecords` type a definition's annotation records through a type system and back (`deserializeAnnotations`, `serializeAnnotations`). |
| `ThriftDynamicSerializer` | `ValueSerializer`, `toBasicJson`, `toJson5`, `fromJson5` | Values to and from bytes in compact, binary, SimpleJSON (as C++ writes it) or JSON5, the type given at runtime. |
| `ThriftDynamicBridge` | `toDynamicValue`, `fromDynamicValue` | Converts generated objects and Hack values through the existing serializers. |

## How it works

### Values

| Kind | Data |
|---|---|
| bool, byte, i16, i32, i64 | `bool` or `int`, range-checked to the declared width |
| float, double | `float`; `float` rounded to 32 bits |
| string, binary | `string` |
| enum | `int`, including values the enum doesn't define |
| list | `vec` of element data |
| set | elements in insertion order: a `keyset` for integer, enum, string and binary elements, otherwise a `vec` plus positions by hash |
| map | entries in insertion order: a `dict` for integer, enum, string and binary keys, otherwise key and value `vec`s plus positions by hash |
| struct | `dict` from field id to data; every non-optional field present, optional fields only when set |
| union | empty, or a field id and its data |
| any | its own copy of the standard `AnyStruct`: type, protocol and the value's bytes |
| opaque alias | its target's data; the value keeps the alias type |

- **A class per kind.** Values are sealed under `IThriftDynamicValue`: a class per primitive kind (`ThriftDynamicBool`, `ThriftDynamicI32`, …, grouped under `ThriftDynamicPrimitive`) and one per other kind. An operation that starts from a value is a method on its class. One that starts from a type, such as `makeDefault`, looks up the kind's class in `ThriftDynamicData` and calls its static method. Only the map key form looks at the kind: string and enum keys use the alternative form, as C++ `hasAlternativeMapKeyForm` does.
- **Presence follows C++:** every non-optional field always holds a value, so there is no null unqualified field.
- **Keys:** sets and maps compare elements and keys as C++ `DatumEqual` does. Integer, enum, string and binary keys are their own `keyset` or `dict` keys; other keys (`bool`, `float`, structs, containers) are found by hash and then equality, since Hack arrays key only on `int` and `string`. `-0.0` equals `0.0`, set and map order is ignored, and a value holding NaN equals nothing. A repeated set element is dropped and a repeated map key replaces the value in place, keeping the first key, as C++ `insert` does.
- **Equality.** `isEqualTo` compares type identity and data, matching set elements and map keys as above, so two values are equal exactly when C++ `DynamicValue` equality says so.
- **Immutable.** Building a value copies its input; nothing can change it afterwards.
- **Updates** return a new value, equivalent to the C++ struct and container mutators: `withField` (struct and union, `setField`), `withoutOptionalField` (struct, `clearOptionalField`), `withoutActiveField` (union, `clear`); `withElement`, `withAppended`, `withPrepended`, `withInsertedAt`, `withExtended` (list, `set`, `push_back`, `push_front`, `insertAtIndex`, `extend`) and `withoutElementAt`, which C++ lacks; `withInserted`, `withoutElement` (set, `insert`, `erase`); `withEntry`, `withoutKey` (map, `insert`, `erase`). Elements and keys are values, as for lookups; field, list element and map values may also be raw Hack data, as for the builders. Each update copies the container, O(n); a builder makes many changes at once. `makeDefault` gives the empty container (C++ `clear`); lists have no `slice` or `fill`. `ThriftPath::replace` updates a value deep inside a root.
- **Ordering.** `compareTo` is a total order on values of one type, equivalent to C++ `stableCompare`: floats put -NaN first and NaN last with `-0.0` equal to `0.0`, structs compare by field id with unset first, unions put empty first and then the larger field id, sets and maps compare their elements and entries sorted. Values equal under `isEqualTo` compare as 0, so protocols that write keys in a stable order write equal sets and maps as the same bytes.

### Codec

- Walks the `ThriftTypeRef` over `TProtocol`, with the rules of C++ `Serialization.h`: struct fields in definition order, or id order for protocols that ask (`writesFieldsInIdOrder`), optional fields only when set, terse fields omitted at their intrinsic default, sets and maps in the value's order, or sorted by `compareTo` for protocols that write keys in a stable order (`writesKeysInStableOrder`).
- Reading: a missing field takes its default; unknown fields are skipped.
- JSON5 writes and reads enums by name, with the names of the enum's definition (`TJson5Protocol::writeEnumWithNames`, `readEnumWithNames`), as generated classes do; other protocols write the `i32`.
- SimpleJSON output identical to C++ comes from `TSimpleJSONProtocol` with its C++ switches (raw string bytes, unpadded base64, shortest floats). Compact and binary work through their protocols.
- Pure Hack; the HHVM extension isn't involved.

### Bridges

Implemented so far: `toDynamicValue` and `fromDynamicValue` for structs and unions, and `toDynamicValueOf` and `fromDynamicValueOf` for other values (PLAN row 5b).

```
generated object ──► existing serializer (reads SPEC) ──► value protocol (guided by ThriftTypeRef) ──► ThriftDynamicValue
                     adapters, wrappers, collections       defaults for skipped fields, checks
```

- The existing Hack serializer already turns a generated object into Thrift-level calls (`writeFieldBegin`, `writeI32`, …). The bridge passes it a protocol that builds a value instead of bytes.
- The Hack writer skips null unqualified struct and enum fields. When a struct ends, the protocol writes the defaults of the non-optional fields it didn't see, so the value matches what C++ holds.
- A value that isn't a struct object (`toDynamicValueOf`) goes through the serializers' generic writer, with the spec of its type built from the type's `any` name. User-defined types need generated classes. Opaque aliases, inside containers too, convert as their targets. Sets and maps keyed by values that aren't Hack array keys are `ThriftSet`s and `ThriftMap`s, as generated classes hold them. An alias that refers to itself (`A = list<A>`) is rejected, since its spec would be infinite.
- `fromDynamicValue` and `fromDynamicValueOf` are the reverse: the generated reader reads the value through the same protocol, which walks it with field ids and wire types from the value's type. No bytes are produced.
- An `any` is its `AnyStruct` to generated code. The protocol takes the `AnyStruct` whole in both directions (`IThriftStructValueProtocol`), at the root and in fields. C++ converts an `AnyStruct` only at the root.
- No new code reads `SPEC`; the existing serializer is the only reader.

### Coeffects

Values are `[write_props]`: they hold types, and a type lookup can return a shared primitive type, which Hack reads with `write_props`. The codec and bridges are `[write_props]` too, as the protocols are. Storing and loading an `any` (`makeAnyOf`, `load`, `loadAs`) are `[zoned_shallow]`, since Hack's compact and binary protocols are.

## Not supported

Mutable values (`DynamicRef`; updates return new values instead) and `protocol::Object` records (`SerializableRecord` conversion is provided). Records of `any` stay unsupported, as in C++: `SerializableRecord` has no `any` datum. An `any`, or a value holding one, can't be a set element or map key, since C++ doesn't hash them either.

## Changing this code

- **Match C++.** Codec rules follow `Serialization.h`; conversion follows `ValueConversion.h`. Conformance checks codec bytes against C++.
- **Don't read `SPEC`.** Generated objects cross through the existing serializers.
- **Tests** run over built, serialized and linked types; bridge tests take a generated fixture's full type from `ThriftLinkedTypeSystem` where they need one.

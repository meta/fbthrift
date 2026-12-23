# Dynamic Thrift values for Hack: execution plan

Task: T293740874. Design: [README.md](README.md). Prerequisite: type system phase 1 ([../type_system/PLAN.md](../type_system/PLAN.md)). Prerequisite for Thrift Path ([../path/PLAN.md](../path/PLAN.md)). Delete this file when all commits have landed.

## Scope

Immutable values and what C++ offers over them: the codec for SimpleJSON, compact, binary and JSON5, the bridge from generated objects, ordering, updates, annotations and a byte serializer.

| C++ feature | Hack |
|---|---|
| `DynamicValue` (immutable use) | `ThriftDynamicValue` |
| `serializeValue`, `deserializeValue` | `IThriftDynamicValue::writeTo`, `ThriftDynamicValue::readFrom` |
| `SimpleJSONProtocolWriter` output | `TSimpleJSONProtocol` with C++ switches |
| `toDynamicValue`, `fromDynamicValue` | `ThriftDynamicBridge::toDynamicValue`, `toDynamicValueOf`, `fromDynamicValue`, `fromDynamicValueOf` |
| `stableCompare` | `IThriftDynamicValue::compareTo` |
| `ValueSerializer`, `toBasicJson`, `toJson5`, `fromJson5` | `ThriftDynamicSerializer` |
| `serializeAnnotations`, `deserializeAnnotations` | `ThriftDynamicValue::toAnnotationRecords`, `fromAnnotationRecords` (strict for union records, where C++ skips unknown field ids and accepts several fields) |
| `Struct`, `Union`, `List`, `Set`, `Map` mutators | `withField`, `withElement`, `withInserted`, `withEntry` and the rest, each returning a new value |
| `Any`: `makeAny`, `Any::store`, `Any::load`, `asAny` (needed by Path's `any` steps) | `makeAny`, `makeAnyOf`, `asAny`, `ThriftDynamicAny::load`, `loadAs`, `anyStruct` |

Planned: mutable values (C++ `DynamicRef`) and `protocol::Object` records. `SerializableRecord`s of `any` stay unsupported, as in C++.

## Commits

Commits 1–5 are checked in Hack and need nothing from conformance. Commits 6–8 write SimpleJSON as C++ does and land after Path phase 0 ([../path/PLAN.md](../path/PLAN.md)), whose cases supply the C++ output.

| # | Commit | Contents | Validation |
|---|---|---|---|
| 1 | Values: scalars, strings, enums, lists | `ThriftDynamicValue`, construction checks (kind, range, float rounding). | Every scalar kind; out-of-range and wrong-kind errors. |
| 2 | Values: structs and unions | Presence as C++; defaults for missing non-optional fields, custom defaults included (needs the field's custom default from the type system). | Every presence; custom defaults; empty union. |
| 3 | Values: sets and maps | Ordered entries; native keys in a `keyset` or `dict`, other keys by hash and equality, equal where C++ `DatumEqual` is; repeated elements and keys handled as C++ `insert`. | `int`, `string`, `bool`, `float` (`-0.0`, NaN), struct and container keys; custom defaults. |
| 4 | Codec: compact and binary | `IThriftDynamicValue::writeTo`, `ThriftDynamicValue::readFrom`; missing fields default, unknown fields skipped. | Bytes equal the generated classes' compact and binary serializers for the same values (conformance already checks those against C++); round trips. |
| 5 | Bridge: generated object → value | Value protocol driven by the existing serializer, for structs and unions. | Fixture classes with matching types: every kind, adapters, terse fields, null unqualified fields, strict unions. |
| 5b | Bridge: non-struct values, `fromDynamicValue` | Non-struct values (`toDynamicValueOf`/`fromDynamicValueOf`) with their spec from the type's `any` name (`ThriftTypeStructAdapter`); `fromDynamicValue` through reads of the same value protocol. | Every kind both ways; `any` fields. |
| 6 | SimpleJSON: C++ string and binary output | Opt-in switches: raw bytes ≥ 0x20 except `"` and `\`; unpadded base64. | C++ writer output for every escape class, 0x7F, UTF-8 and non-UTF-8 bytes and every base64 remainder; default output unchanged. |
| 7 | SimpleJSON: C++ float output | Opt-in switch: shortest round-trip doubles and floats, in scientific notation where fmt 12.2.0 switches (below 1e-4; from 1e16 for doubles, 1e7 for floats), as `fbcode/thrift` builds do. | C++ `path` case values and strings, notation boundaries, powers of two and floats given more than 32 bits, read back; non-finite values; default output unchanged. |
| 8 | Codec: SimpleJSON | The codec over `TSimpleJSONProtocol` with the switches. | C++ `path` selector strings written exactly, read back alone and from a longer string; unions, unknown fields, JSON kinds each field type accepts and rejects. |
| 9 | Landed after the plan | Records (`toRecord`, `fromRecord`), opaque aliases, `any`, ordering, updates, annotations, `ThriftDynamicSerializer` with JSON5, and record rejection. | Each commit's tests, ported from C++ where C++ has them. |

## Risks

- **Float output across C++ builds.** C++ writes floats with whichever fmt its binary links: `fbcode/thrift` selects 12.2.0, but binaries outside it still default to 9.1.0, which prints floats from 1e7 to 1e16 in fixed notation. Hack follows 12.2.0, as conformance does.
- **Serializer coverage.** The existing serializer runs through the value protocol for adapters, field wrappers and object-key containers (bridge tests).
- **C++ set and map order** is hash order unless the protocol asks for a stable order, so in general the bytes of a value with more than one set element or map entry can't be compared across languages.
- **Hashed-key cost** for `bool`, float, struct and container keys: a hash per key when built and per lookup, then an equality check against each key with the same hash. Structs and containers remember their hash.

## Alternatives considered

- **Reusing `setRawUTF8Strings`** (an existing opt-in): it still escapes 0x7F and bytes outside well-formed UTF-8, which C++ writes as is.
- **A bridge written over `SPEC`:** duplicates the serializers' adapter, wrapper and collection handling.
- **A tree of value objects** instead of plain data under one typed handle: an allocation per node; Python and C++ keep plain data.
- **Mutable values, as C++ `DynamicRef`:** a value shared with another caller could change under it. Updates return new values instead (`with*`, `ThriftPath::replace`), sharing unchanged data.

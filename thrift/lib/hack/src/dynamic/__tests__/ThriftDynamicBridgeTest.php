<?hh
/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

module thrift.dynamic;

<<Oncalls('thrift')>>
final class ThriftDynamicBridgeTest extends WWWTest {
  use ClassLevelTest;

  const string FIXTURE = 'facebook.com/thrift/conformance/fixture/';

  public static function providerUnionMembers(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'generated' => facebook\thrift\json5\ExampleUnion,
  )> {
    return ThriftDynamicJson5TestTypes::unionMembers();
  }

  <<DataProvider('providerUnionMembers')>>
  public function testEveryKind(
    IThriftDynamicValue $value,
    facebook\thrift\json5\ExampleUnion $generated,
  ): void {
    expect(self::expectSameValue($value, $generated))
      ->toEqual(PHP\bin2hex(TCompactSerializer::serialize($generated)));
  }

  public function testEmptyUnion(): void {
    $union = ThriftDynamicJson5TestTypes::typeSystem()
      ->userDefined(ThriftDynamicJson5TestTypes::UNION)
      ->asUnion();
    self::expectSameValue(
      ThriftDynamicValue::makeDefault($union),
      facebook\thrift\json5\ExampleUnion::withDefaultValues(),
    );
  }

  /**
   * The Hack serializer skips these fields; C++ holds their defaults.
   */
  public function testSkippedFieldsTakeDefaults(): void {
    $unqualified = ThriftDynamicJson5TestTypes::struct(
      ThriftDynamicJson5TestTypes::UNQUALIFIED,
    );
    self::expectSameValue(
      ThriftDynamicValue::makeDefault($unqualified),
      facebook\thrift\json5\Unqualified::withDefaultValues(),
    );

    $terse =
      ThriftDynamicJson5TestTypes::struct(ThriftDynamicJson5TestTypes::TERSE);
    self::expectSameValue(
      ThriftDynamicValue::makeDefault($terse),
      facebook\thrift\json5\Terse::withDefaultValues(),
    );
  }

  public function testNestedValues(): void {
    $value = ThriftDynamicBridge::toDynamicValue(
      ThriftDynamicJson5TestTypes::struct(
        ThriftDynamicJson5TestTypes::UNQUALIFIED,
      ),
      facebook\thrift\json5\Unqualified::fromShape(shape(
        'enumValue' => facebook\thrift\json5\Enum::TWO,
        'structValue' =>
          facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
      )),
    );
    expect($value->asStructured()->getField('enumValue')?->asEnum())->toEqual(
      2,
    );
    expect($value->asStructured()
      ->getField('structValue')
      ?->asStructured()
      ?->getField('nested')
      ?->asString())
      ->toEqual('n');
  }

  /**
   * Adapted fields convert back to Thrift values in the serializer, so an
   * adapted object and its unadapted twin give the same value.
   */
  public function testAdaptedFields(): void {
    $bar = 'meta.com/thrift/adapter_test/Bar';
    $foo = 'meta.com/thrift/adapter_test/Foo';
    $unqualified = facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED;
    $optional = facebook\thrift\type_system\PresenceQualifier::OPTIONAL;
    $fields = vec[
      tuple('intField', $unqualified, ThriftTypeIds::i32()),
      tuple('oIntField', $optional, ThriftTypeIds::i32()),
      tuple(
        'listField',
        $unqualified,
        ThriftTypeIds::list(ThriftTypeIds::string()),
      ),
      tuple(
        'oListField',
        $optional,
        ThriftTypeIds::list(ThriftTypeIds::string()),
      ),
      tuple('structField', $unqualified, ThriftTypeIds::uri($bar)),
      tuple('oStructField', $optional, ThriftTypeIds::uri($bar)),
      tuple(
        'reversedListField',
        $unqualified,
        ThriftTypeIds::list(ThriftTypeIds::i32()),
      ),
      tuple(
        'mapField',
        $unqualified,
        ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::uri($bar)),
      ),
    ];
    $type = (new ThriftTypeSystemBuilder())
      ->addType($bar, ThriftTypeDefinitionHelper::struct(vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='field',
          presence=$unqualified,
          type_id=ThriftTypeIds::i32(),
        ),
      ]))
      ->addType($foo, ThriftTypeDefinitionHelper::struct(Vec\map_with_key(
        $fields,
        ($i, $f) ==> ThriftTypeDefinitionHelper::field(
          id=$i + 1,
          name=$f[0],
          presence=$f[1],
          type_id=$f[2],
        ),
      )))
      ->build()
      ->userDefined($foo)
      ->asStruct();

    $unadapted = AdapterTest\FooWithoutAdapters::fromShape(shape(
      'intField' => 1,
      'oIntField' => 2,
      'listField' => vec['{"a":"1","b":2}'],
      'oListField' => vec['[]'],
      'structField' => AdapterTest\Bar::fromShape(shape('field' => 42)),
      'oStructField' => AdapterTest\Bar::fromShape(shape('field' => 43)),
      'reversedListField' => vec[3, 2, 1],
      'mapField' => dict[
        '' => AdapterTest\Bar::fromShape(shape('field' => 45)),
        'k' => AdapterTest\Bar::fromShape(shape('field' => 44)),
      ],
    ));
    $value = ThriftDynamicBridge::toDynamicValue($type, $unadapted);
    $map_field = (string $key) ==> $value->asStructured()
      ->getField('mapField')
      ?->asMap()
      ?->get(ThriftDynamicValue::makeString($key))
      ?->asStructured()
      ?->getField('field')
      ?->asI32();
    expect($map_field(''))->toEqual(45);
    expect($map_field('k'))->toEqual(44);
    expect(
      $value->asStructured()
        ->getField('oStructField')
        ?->asStructured()
        ?->getField('field')
        ?->asI32(),
    )->toEqual(43);
    self::expectSameValue(
      $value,
      AdapterTest\Foo::fromShape(shape(
        'intField' => '1',
        'oIntField' => '2',
        'listField' => vec[shape('a' => '1', 'b' => 2)],
        'oListField' => vec[HH\array_mark_legacy(shape())],
        'structField' => shape('str' => '42'),
        'oStructField' => shape('str' => '43'),
        'reversedListField' => vec[1, 2, 3],
        'mapField' =>
          dict['' => shape('str' => '45'), 'k' => shape('str' => '44')],
      )),
    );
  }

  public static function providerAnyFields(): dict<
    string,
    shape('any' => apache_thrift_type_AnyStruct, 'held' => IThriftDynamicValue),
  > {
    $list = ThriftDynamicValue::makeList(
      ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      vec[ThriftDynamicValue::makeI32(1), ThriftDynamicValue::makeI32(2)],
    );
    return dict[
      'stored from a dynamic value' => shape(
        'any' => ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7))
          ->anyStruct(),
        'held' => ThriftDynamicValue::makeI32(7),
      ),
      'holding a list' => shape(
        'any' => ThriftDynamicValue::makeAnyOf($list)->anyStruct(),
        'held' => $list,
      ),
      'stored by ThriftLazyAny' => shape(
        'any' => ThriftLazyAny::fromObject<string>('x')->toAny(),
        'held' => ThriftDynamicValue::makeString('x'),
      ),
    ];
  }

  /**
   * An `any` field becomes an `any` value holding the same `AnyStruct`, and
   * the value encodes as the generated object does.
   */
  <<DataProvider('providerAnyFields')>>
  public function testAnyField(
    apache_thrift_type_AnyStruct $any,
    IThriftDynamicValue $held,
  ): void {
    $object = apache_thrift_fixture_Everything::withDefaultValues();
    $object->anyField = $any;

    $value = ThriftDynamicBridge::toDynamicValue(self::everything(), $object);

    $field =
      expect($value->asStructured()->getField('anyField'))->toNotBeNull();
    expect(TCompactSerializer::serialize($field->asAny()->anyStruct()))
      ->toEqual(TCompactSerializer::serialize($any));
    expect($field->asAny()->load(self::fixtureTypes())->isEqualTo($held))
      ->toBeTrue();
    $buffer = new TMemoryBuffer();
    $value->writeTo(new TCompactProtocol($buffer));
    expect(PHP\bin2hex($buffer->getBuffer()))->toEqual(
      PHP\bin2hex(TCompactSerializer::serialize($object)),
    );
  }

  /**
   * An `any` field of an opaque alias type holds its `AnyStruct` with the
   * alias type.
   */
  public function testAnyFieldOfAnAliasType(): void {
    $alias = 'meta.com/thrift/test/AnyAlias';
    $type = (new ThriftTypeSystemBuilder())
      ->addType(
        $alias,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::any()),
      )
      ->addType(
        self::FIXTURE.'Everything',
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=21,
            name='anyField',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::uri($alias),
          ),
        ]),
      )
      ->build()
      ->userDefined(self::FIXTURE.'Everything')
      ->asStruct();
    $any = ThriftLazyAny::fromObject<string>('x')->toAny();
    $object = apache_thrift_fixture_Everything::withDefaultValues();
    $object->anyField = $any;

    $value = ThriftDynamicBridge::toDynamicValue($type, $object);
    $field =
      expect($value->asStructured()->getField('anyField'))->toNotBeNull();

    expect($field->type()->typeName())->toEqual($alias);
    expect(TCompactSerializer::serialize($field->asAny()->anyStruct()))
      ->toEqual(TCompactSerializer::serialize($any));
  }

  /**
   * An `AnyStruct` in a field the type doesn't define is skipped, and one
   * where the type expects something other than an `any` is written field
   * by field, so it's rejected.
   */
  public function testAnyFieldWhereTheTypeHasNoAny(): void {
    $object = apache_thrift_fixture_Everything::withDefaultValues();
    $object->i32Field = 9;
    $object->anyField = ThriftLazyAny::fromObject<string>('x')->toAny();
    $everything = (vec<(int, string)> $fields) ==> (
      new ThriftTypeSystemBuilder()
    )
      ->addType(
        self::FIXTURE.'Everything',
        ThriftTypeDefinitionHelper::struct(Vec\map(
          $fields,
          $field ==> ThriftTypeDefinitionHelper::field(
            id=$field[0],
            name=$field[1],
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::i32(),
          ),
        )),
      )
      ->build()
      ->userDefined(self::FIXTURE.'Everything')
      ->asStruct();

    expect(
      ThriftDynamicBridge::toDynamicValue(
        $everything(vec[tuple(4, 'i32Field')]),
        $object,
      )
        ->asStructured()
        ->getField('i32Field')
        ?->asI32(),
    )->toEqual(9);
    expect(
      () ==> ThriftDynamicBridge::toDynamicValue(
        $everything(vec[tuple(21, 'anyField')]),
        $object,
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Wrote struct where type 'i32' is expected",
    );
  }

  public function testMismatchedType(): void {
    expect(
      () ==> ThriftDynamicBridge::toDynamicValue(
        ThriftDynamicJson5TestTypes::struct(
          ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ),
        facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Wrote string where type 'i32' is expected",
    );
  }

  /**
   * As in C++, fields the type doesn't define are skipped, so a union whose
   * active field it doesn't define is empty. Writes resume after a skipped
   * list of structs.
   */
  public function testFieldsTheTypeDoesntDefineAreSkipped(): void {
    $field = (int $id, string $name, bool $optional) ==>
      ThriftTypeDefinitionHelper::field(
        id=$id,
        name=$name,
        presence=$optional
          ? facebook\thrift\type_system\PresenceQualifier::OPTIONAL
          : facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        type_id=ThriftTypeIds::i32(),
      );
    $types = (new ThriftTypeSystemBuilder())
      ->addType(
        ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ThriftTypeDefinitionHelper::struct(vec[$field(2, 'Two', false)]),
      )
      ->addType(
        ThriftDynamicJson5TestTypes::UNION,
        ThriftTypeDefinitionHelper::union(vec[$field(7, 'i32Value', true)]),
      )
      ->addType(
        'facebook.com/thrift/json5/Recursive',
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=3,
            name='ids',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::set(ThriftTypeIds::i32()),
          ),
        ]),
      )
      ->build();
    $struct = ThriftDynamicBridge::toDynamicValue(
      $types->userDefined(ThriftDynamicJson5TestTypes::OUT_OF_ORDER)
        ->asStruct(),
      facebook\thrift\json5\OutOfOrderFields::fromShape(
        shape('One' => 1, 'Two' => 2, 'Three' => 3),
      ),
    );
    expect($struct->asStructured()->getField('Two')?->asI32())->toEqual(2);
    $recursive = ThriftDynamicBridge::toDynamicValue(
      $types->userDefined('facebook.com/thrift/json5/Recursive')->asStruct(),
      facebook\thrift\json5\Recursive::fromShape(shape(
        'children' => vec[
          facebook\thrift\json5\Recursive::fromShape(shape('ids' => keyset[1])),
        ],
        'ids' => keyset[5],
      )),
    );
    $ids = $recursive->asStructured()->getField('ids')?->asSet();
    expect($ids?->count())->toEqual(1);
    expect($ids?->contains(ThriftDynamicValue::makeI32(5)))->toBeTrue();
    $union = $types->userDefined(ThriftDynamicJson5TestTypes::UNION)->asUnion();
    $other = facebook\thrift\json5\ExampleUnion::withDefaultValues();
    $other->set_stringValue('s');
    expect(
      ThriftDynamicBridge::toDynamicValue($union, $other)->asUnion()->isEmpty(),
    )
      ->toBeTrue();
  }

  public function testStructAndUnionDontConvert(): void {
    expect(
      () ==> ThriftDynamicBridge::toDynamicValue(
        ThriftDynamicJson5TestTypes::typeSystem()
          ->userDefined(ThriftDynamicJson5TestTypes::UNION)
          ->asUnion(),
        facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "A struct can't be converted to 'facebook.com/thrift/json5/ExampleUnion'",
    );
    expect(
      () ==> ThriftDynamicBridge::toDynamicValue(
        ThriftDynamicJson5TestTypes::struct(
          ThriftDynamicJson5TestTypes::NESTED,
        ),
        facebook\thrift\json5\ExampleUnion::withDefaultValues(),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "A union can't be converted to 'facebook.com/thrift/json5/Nested'",
    );
  }

  /**
   * Below the root, a struct written into a union-typed field becomes that
   * union, with its one field active.
   */
  public function testNestedStructFillsUnionField(): void {
    $prefix = 'meta.com/thrift/test/';
    $field = (
      int $id,
      string $name,
      facebook\thrift\type_system\TypeId $type,
    ) ==> ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
      type_id=$type,
    );
    $type = (new ThriftTypeSystemBuilder())
      ->addType(
        $prefix.'NestedUnion',
        ThriftTypeDefinitionHelper::union(
          vec[$field(1, 'nested', ThriftTypeIds::string())],
        ),
      )
      ->addType(
        $prefix.'UnionField',
        ThriftTypeDefinitionHelper::struct(vec[
          $field(2, 'structValue', ThriftTypeIds::uri($prefix.'NestedUnion')),
        ]),
      )
      ->build()
      ->userDefined($prefix.'UnionField')
      ->asStruct();
    $union = ThriftDynamicBridge::toDynamicValue(
      $type,
      facebook\thrift\json5\Unqualified::fromShape(shape(
        'structValue' =>
          facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
      )),
    )
      ->asStructured()
      ->getField('structValue')
      ?->asUnion();
    expect($union?->activeField()?->name())->toEqual('nested');
    expect($union?->getField('nested')?->asString())->toEqual('n');
  }

  /**
   * As in C++, an i32 and an enum don't convert to each other, nor a binary
   * into a string. A string may fill a binary.
   */
  public function testScalarKindsMustMatch(): void {
    $prefix = 'meta.com/thrift/test/';
    $struct = (
      int $id,
      string $name,
      facebook\thrift\type_system\TypeId $type,
    ) ==> ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=$id,
        name=$name,
        presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
        type_id=$type,
      ),
    ]);
    $types = (new ThriftTypeSystemBuilder())
      ->addType(
        $prefix.'Enum',
        ThriftTypeDefinitionHelper::enum(
          vec[ThriftTypeDefinitionHelper::enumValue('ONE', 1)],
        ),
      )
      ->addType(
        $prefix.'EnumField',
        $struct(1, 'One', ThriftTypeIds::uri($prefix.'Enum')),
      )
      ->addType(
        $prefix.'I32Field',
        $struct(1, 'enumValue', ThriftTypeIds::i32()),
      )
      ->addType(
        $prefix.'StringField',
        $struct(3, 'binaryValue', ThriftTypeIds::string()),
      )
      ->addType(
        $prefix.'BinaryField',
        $struct(1, 'nested', ThriftTypeIds::binary()),
      )
      ->build();
    $convert = (string $name, IThriftStruct $object) ==>
      ThriftDynamicBridge::toDynamicValue(
        $types->userDefined($prefix.$name)->asStruct(),
        $object,
      );
    $rejects = (string $name, IThriftStruct $object, string $message) ==> {
      expect(() ==> $convert($name, $object))
        ->toThrow(nameof ThriftInvalidValueException, $message);
    };

    $rejects(
      'EnumField',
      facebook\thrift\json5\OutOfOrderFields::fromShape(shape('One' => 1)),
      "Wrote i32 where type '".$prefix."Enum' is expected",
    );
    $rejects(
      'I32Field',
      facebook\thrift\json5\Unqualified::fromShape(
        shape('enumValue' => facebook\thrift\json5\Enum::ONE),
      ),
      "Wrote enum where type 'i32' is expected",
    );
    $rejects(
      'StringField',
      facebook\thrift\json5\Example::fromShape(shape('binaryValue' => 'b')),
      "Wrote binary where type 'string' is expected",
    );
    expect(
      $convert(
        'BinaryField',
        facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
      )
        ->asStructured()
        ->getField('nested')
        ?->asBinary(),
    )->toEqual('n');
  }

  /**
   * Alias fields take the alias type, with a primitive or a list target, and
   * write the generated object's bytes.
   */
  public function testOpaqueAliasFields(): void {
    $user_id = 'meta.com/thrift/test/OneAlias';
    $int_list = 'meta.com/thrift/test/IntList';
    $field = (
      int $id,
      string $name,
      facebook\thrift\type_system\TypeId $type,
    ) ==> ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
      type_id=$type,
    );
    $types = (new ThriftTypeSystemBuilder())
      ->addType(
        $user_id,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i32()),
      )
      ->addType(
        $int_list,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::list(ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(3, 'Three', ThriftTypeIds::i32()),
          $field(1, 'One', ThriftTypeIds::uri($user_id)),
          $field(2, 'Two', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        ThriftDynamicJson5TestTypes::UNION,
        ThriftTypeDefinitionHelper::union(vec[
          $field(12, 'listValue', ThriftTypeIds::uri($int_list)),
        ]),
      )
      ->build();
    $one = ThriftDynamicBridge::toDynamicValue(
      $types->userDefined(ThriftDynamicJson5TestTypes::OUT_OF_ORDER)
        ->asStruct(),
      facebook\thrift\json5\OutOfOrderFields::fromShape(
        shape('One' => 1, 'Two' => 2, 'Three' => 3),
      ),
    )->asStructured()->getField('One');
    expect($one?->type()?->typeName())->toEqual($user_id);
    expect($one?->asI32())->toEqual(1);

    $object = facebook\thrift\json5\ExampleUnion::withDefaultValues();
    $object->set_listValue(vec[1, 2]);
    $union = ThriftDynamicBridge::toDynamicValue(
      $types->userDefined(ThriftDynamicJson5TestTypes::UNION)->asUnion(),
      $object,
    );
    $list = $union->asStructured()->getField('listValue');
    expect($list?->type()?->typeName())->toEqual($int_list);
    expect($list?->asList()?->count())->toEqual(2);
    $buffer = new TMemoryBuffer();
    $union->writeTo(new TCompactProtocolAccelerated($buffer));
    expect(PHP\bin2hex($buffer->getBuffer()))
      ->toEqual(PHP\bin2hex(TCompactSerializer::serialize($object)));
  }

  /**
   * The fields and presence of the conformance fixture's `Everything` and the
   * types it uses (`type_system_fixture.thrift`), without custom defaults or
   * annotations.
   */
  private static function fixtureTypes(): ThriftSerializedTypeSystem {
    $optional = facebook\thrift\type_system\PresenceQualifier::OPTIONAL;
    $presences = dict[
      'circle' => $optional,
      'square' => $optional,
      'optionalField' => $optional,
      'terseField' => facebook\thrift\type_system\PresenceQualifier::TERSE,
    ];
    $fields = (vec<(string, facebook\thrift\type_system\TypeId)> $fields) ==>
      Vec\map_with_key(
        $fields,
        ($i, $f) ==> ThriftTypeDefinitionHelper::field(
          id=$i + 1,
          name=$f[0],
          presence=$presences[$f[0]] ??
          facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
          type_id=$f[1],
        ),
      );
    $color = ThriftTypeIds::uri(self::FIXTURE.'Color');
    $point = ThriftTypeIds::uri(self::FIXTURE.'Point');
    return (new ThriftTypeSystemBuilder())
      ->addType(
        self::FIXTURE.'Color',
        ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('RED', 0),
          ThriftTypeDefinitionHelper::enumValue('GREEN', 1),
          ThriftTypeDefinitionHelper::enumValue('BLUE', 2),
        ]),
      )
      ->addType(
        self::FIXTURE.'Point',
        ThriftTypeDefinitionHelper::struct($fields(vec[
          tuple('x', ThriftTypeIds::i32()),
          tuple('y', ThriftTypeIds::i32()),
        ])),
      )
      ->addType(
        self::FIXTURE.'Shape',
        ThriftTypeDefinitionHelper::union($fields(vec[
          tuple('circle', ThriftTypeIds::i32()),
          tuple('square', $point),
        ])),
      )
      ->addType(
        self::FIXTURE.'Everything',
        ThriftTypeDefinitionHelper::struct($fields(vec[
          tuple('boolField', ThriftTypeIds::bool()),
          tuple('byteField', ThriftTypeIds::byte()),
          tuple('i16Field', ThriftTypeIds::i16()),
          tuple('i32Field', ThriftTypeIds::i32()),
          tuple('i64Field', ThriftTypeIds::i64()),
          tuple('floatField', ThriftTypeIds::float()),
          tuple('doubleField', ThriftTypeIds::double()),
          tuple('stringField', ThriftTypeIds::string()),
          tuple('binaryField', ThriftTypeIds::binary()),
          tuple('enumField', $color),
          tuple('listField', ThriftTypeIds::list(ThriftTypeIds::i32())),
          tuple('setField', ThriftTypeIds::set(ThriftTypeIds::string())),
          tuple(
            'mapField',
            ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::i64()),
          ),
          tuple('structField', $point),
          tuple('unionField', ThriftTypeIds::uri(self::FIXTURE.'Shape')),
          tuple('optionalField', ThriftTypeIds::string()),
          tuple('terseField', ThriftTypeIds::string()),
          tuple('requiredField', ThriftTypeIds::i32()),
          tuple('aliasField', ThriftTypeIds::i64()),
          tuple(
            'children',
            ThriftTypeIds::list(ThriftTypeIds::uri(self::FIXTURE.'Everything')),
          ),
          tuple('anyField', ThriftTypeIds::any()),
          tuple(
            'nested',
            ThriftTypeIds::map($color, ThriftTypeIds::list($point)),
          ),
        ])),
      )
      ->build();
  }

  private static function everything(): ThriftStructTypeRef {
    return
      self::fixtureTypes()->userDefined(self::FIXTURE.'Everything')->asStruct();
  }

  /**
   * The bridged value equals `$expected`: both write the same compact bytes.
   * Returns those bytes in hex.
   */
  private static function expectSameValue(
    IThriftDynamicValue $expected,
    IThriftStruct $object,
  ): string {
    $value = ThriftDynamicBridge::toDynamicValue(
      $expected->type()->asStructured(),
      $object,
    );
    expect($value->type()->isEqualIdentityTo($expected->type()))->toBeTrue();
    $bytes = (IThriftDynamicValue $v) ==> {
      $buffer = new TMemoryBuffer();
      $v->writeTo(new TCompactProtocolAccelerated($buffer));
      return PHP\bin2hex($buffer->getBuffer());
    };
    $actual = $bytes($value);
    expect($actual)->toEqual($bytes($expected));
    return $actual;
  }
}

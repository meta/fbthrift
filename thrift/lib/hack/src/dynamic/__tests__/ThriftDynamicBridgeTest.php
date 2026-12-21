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
    $buffer = new TMemoryBuffer();
    $value->writeTo(new TCompactProtocolAccelerated($buffer));
    expect(
      ThriftDynamicBridge::fromDynamicValue($value, AdapterTest\Foo::class),
    )
      ->toBePHPEqual(TCompactSerializer::deserialize(
        $buffer->getBuffer(),
        AdapterTest\Foo::withDefaultValues(),
      ));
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
   * alias type, and converts back.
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
          self::field(21, 'anyField', ThriftTypeIds::uri($alias)),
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
    expect(
      TCompactSerializer::serialize(
        ThriftDynamicBridge::fromDynamicValue(
          $value,
          apache_thrift_fixture_Everything::class,
        )->anyField as nonnull,
      ),
    )->toEqual(TCompactSerializer::serialize($any));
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
          $field ==> self::field($field[0], $field[1], ThriftTypeIds::i32()),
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

  public static function providerData(): dict<string, shape(
    'type' => ThriftTypeRef,
    'data' => mixed,
    'value' => IThriftDynamicValue,
  )> {
    $types = self::fixtureTypes();
    $color = $types->userDefined(self::FIXTURE.'Color')->asEnum();
    $point = $types->userDefined(self::FIXTURE.'Point')->asStruct();
    $user_id = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::USER_ID)
      ->asOpaqueAlias();
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $i32_list = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    return dict[
      'i64' => shape(
        'type' => ThriftTypeSystem::i64(),
        'data' => -5,
        'value' => ThriftDynamicValue::makeI64(-5),
      ),
      'enum' => shape(
        'type' => $color,
        'data' => apache_thrift_fixture_Color::GREEN,
        'value' => ThriftDynamicValue::makeEnum($color, 1),
      ),
      'opaque alias' => shape(
        'type' => $user_id,
        'data' => 7,
        'value' => ThriftDynamicValue::makeOpaqueAlias($user_id, $i32(7)),
      ),
      'map of opaque aliases' => shape(
        'type' => ThriftTypeSystem::mapOf($user_id, $user_id),
        'data' => dict[1 => 2],
        'value' => ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf($user_id, $user_id),
          vec[tuple(
            ThriftDynamicValue::makeOpaqueAlias($user_id, $i32(1)),
            ThriftDynamicValue::makeOpaqueAlias($user_id, $i32(2)),
          )],
        ),
      ),
      'set of opaque aliases' => shape(
        'type' => ThriftTypeSystem::setOf($user_id),
        'data' => keyset[4],
        'value' => ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf($user_id),
          vec[ThriftDynamicValue::makeOpaqueAlias($user_id, $i32(4))],
        ),
      ),
      'list of opaque aliases' => shape(
        'type' => ThriftTypeSystem::listOf($user_id),
        'data' => vec[3],
        'value' => ThriftDynamicValue::makeList(
          ThriftTypeSystem::listOf($user_id),
          vec[ThriftDynamicValue::makeOpaqueAlias($user_id, $i32(3))],
        ),
      ),
      'list' => shape(
        'type' => ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        'data' => vec[3, 1],
        'value' => ThriftDynamicValue::makeList(
          ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
          vec[$i32(3), $i32(1)],
        ),
      ),
      'set' => shape(
        'type' => ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
        'data' => keyset['a'],
        'value' => ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
          vec[ThriftDynamicValue::makeString('a')],
        ),
      ),
      'set of doubles' => shape(
        'type' => ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
        'data' => ThriftSet::forFloat()->add(1.5),
        'value' => ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
          vec[ThriftDynamicValue::makeDouble(1.5)],
        ),
      ),
      'list of sets of doubles' => shape(
        'type' => ThriftTypeSystem::listOf(
          ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
        ),
        'data' => vec[ThriftSet::forFloat()->add(1.5)],
        'value' => ThriftDynamicValue::makeList(
          ThriftTypeSystem::listOf(
            ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
          ),
          vec[ThriftDynamicValue::makeSet(
            ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
            vec[ThriftDynamicValue::makeDouble(1.5)],
          )],
        ),
      ),
      'map keyed by lists' => shape(
        'type' => ThriftTypeSystem::mapOf($i32_list, ThriftTypeSystem::i32()),
        'data' => (
          new ThriftMap<vec<int>, int>(
            TType::LST,
            shape(
              'type' => TType::LST,
              'etype' => TType::I32,
              'elem' => shape('type' => TType::I32),
              'format' => 'harray',
            ),
          )
        )->set(vec[1], 2),
        'value' => ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf($i32_list, ThriftTypeSystem::i32()),
          vec[tuple(ThriftDynamicValue::makeList($i32_list, vec[$i32(1)]), $i32(2))],
        ),
      ),
      'map keyed by structs' => shape(
        'type' => ThriftTypeSystem::mapOf($point, ThriftTypeSystem::i32()),
        'data' => ThriftMap::forStruct<apache_thrift_fixture_Point, int>()->set(
          apache_thrift_fixture_Point::fromShape(shape('x' => 1, 'y' => 2)),
          3,
        ),
        'value' => ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf($point, ThriftTypeSystem::i32()),
          vec[tuple(
            ThriftDynamicValue::makeStruct(
              $point,
              dict['x' => $i32(1), 'y' => $i32(2)],
            ),
            $i32(3),
          )],
        ),
      ),
      'map of structs' => shape(
        'type' => ThriftTypeSystem::mapOf(ThriftTypeSystem::string(), $point),
        'data' => dict[
          'p' =>
            apache_thrift_fixture_Point::fromShape(shape('x' => 1, 'y' => 2)),
        ],
        'value' => ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf(ThriftTypeSystem::string(), $point),
          vec[tuple(
            ThriftDynamicValue::makeString('p'),
            ThriftDynamicValue::makeStruct(
              $point,
              dict['x' => $i32(1), 'y' => $i32(2)],
            ),
          )],
        ),
      ),
    ];
  }

  /**
   * Values that aren't struct objects convert both ways through the
   * generated serializers' writer and reader for their type.
   */
  <<DataProvider('providerData')>>
  public function testDataBothWays(
    ThriftTypeRef $type,
    mixed $data,
    IThriftDynamicValue $value,
  ): void {
    expect(
      ThriftDynamicBridge::toDynamicValueOf($type, $data)->isEqualTo($value),
    )
      ->toBeTrue();
    expect(ThriftDynamicBridge::fromDynamicValueOf($value))->toBePHPEqual(
      $data,
    );
  }

  /**
   * Generated enums can't hold undeclared values, so one at the root reads as
   * null, and a list element or a map entry holding one is dropped.
   */
  public function testUndeclaredEnumValuesAreDropped(): void {
    $color = self::fixtureTypes()->userDefined(self::FIXTURE.'Color')->asEnum();
    $green = ThriftDynamicValue::makeEnum($color, 1);
    $undeclared = ThriftDynamicValue::makeEnum($color, 99);
    expect(ThriftDynamicBridge::fromDynamicValueOf($undeclared))->toBeNull();
    expect(ThriftDynamicBridge::fromDynamicValueOf(ThriftDynamicValue::makeList(
      ThriftTypeSystem::listOf($color),
      vec[$green, $undeclared],
    )))->toEqual(vec[apache_thrift_fixture_Color::GREEN]);
    expect(ThriftDynamicBridge::fromDynamicValueOf(ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::string(), $color),
      vec[
        tuple(ThriftDynamicValue::makeString('a'), $undeclared),
        tuple(ThriftDynamicValue::makeString('b'), $green),
      ],
    )))->toEqual(dict['b' => apache_thrift_fixture_Color::GREEN]);
  }

  /**
   * The generated serializers' writer casts the data to the type.
   */
  public function testDataIsCastToTheType(): void {
    expect(
      ThriftDynamicBridge::toDynamicValueOf(ThriftTypeSystem::i32(), '7')
        ->isEqualTo(ThriftDynamicValue::makeI32(7)),
    )->toBeTrue();
  }

  /**
   * The type system accepts an alias that refers to itself, directly
   * (`A = list<A>`) or through another (`A = list<B>`, `B = list<A>`), whose
   * spec would be infinite.
   */
  public function testSelfReferencingAliasIsRejected(): void {
    $prefix = 'meta.com/thrift/test/';
    $alias = (string $target) ==> ThriftTypeDefinitionHelper::opaqueAlias(
      ThriftTypeIds::list(ThriftTypeIds::uri($prefix.$target)),
    );
    $types = (new ThriftTypeSystemBuilder())
      ->addType($prefix.'SelfList', $alias('SelfList'))
      ->addType($prefix.'A', $alias('B'))
      ->addType($prefix.'B', $alias('A'))
      ->build();
    foreach (vec['SelfList', 'A'] as $name) {
      $type = $types->userDefined($prefix.$name);
      $message = "Opaque alias '".$prefix.$name."' refers to itself";
      expect(() ==> ThriftDynamicBridge::toDynamicValueOf($type, vec[]))
        ->toThrow(nameof ThriftInvalidTypeException, $message);
      expect(
        () ==> ThriftDynamicBridge::fromDynamicValueOf(
          ThriftDynamicValue::makeDefault($type),
        ),
      )->toThrow(nameof ThriftInvalidTypeException, $message);
    }
  }

  /**
   * Only a root `AnyStruct` needs an `any` value: in a field, a struct value
   * fills an `AnyStruct` field by field, as C++ reads a nested `AnyStruct` as
   * a struct.
   */
  public function testStructValueFillsAnyStructField(): void {
    $any_like = 'meta.com/thrift/test/AnyStructLike';
    $type = (new ThriftTypeSystemBuilder())
      ->addType(
        $any_like,
        ThriftTypeDefinitionHelper::struct(
          vec[self::field(3, 'data', ThriftTypeIds::binary())],
        ),
      )
      ->addType(
        self::FIXTURE.'Everything',
        ThriftTypeDefinitionHelper::struct(
          vec[self::field(21, 'anyField', ThriftTypeIds::uri($any_like))],
        ),
      )
      ->build()
      ->userDefined(self::FIXTURE.'Everything')
      ->asStruct();
    $value = ThriftDynamicValue::makeStruct($type, dict[
      'anyField' => ThriftDynamicValue::makeStruct(
        $type->atId(21)->type()->asStruct(),
        dict['data' => ThriftDynamicValue::makeBinary('x')],
      ),
    ]);
    expect(
      ThriftDynamicBridge::fromDynamicValue(
        $value,
        apache_thrift_fixture_Everything::class,
      )->anyField?->data,
    )->toEqual('x');
  }

  /**
   * A struct value becomes the generated object again, `any` field included.
   */
  public function testFromDynamicValue(): void {
    $object = apache_thrift_fixture_Everything::withDefaultValues();
    $object->i32Field = 9;
    $object->listField = vec[4, 5];
    $object->setField = keyset['s'];
    $object->mapField = dict['m' => 6];
    $object->unionField = apache_thrift_fixture_Shape::fromShape(
      shape(
        'square' => apache_thrift_fixture_Point::fromShape(shape('x' => 1)),
      ),
    );
    $object->anyField = ThriftDynamicValue::makeAnyOf(
      ThriftDynamicValue::makeI32(7),
    )->anyStruct();
    $value = ThriftDynamicBridge::toDynamicValue(self::everything(), $object);

    expect(
      TCompactSerializer::serialize(ThriftDynamicBridge::fromDynamicValue(
        $value,
        apache_thrift_fixture_Everything::class,
      )),
    )->toEqual(TCompactSerializer::serialize($object));
  }

  /**
   * As in C++, fields are matched by id: the value's URI and field names need
   * not match the class's, and fields the class doesn't define, `any` fields
   * included, are skipped.
   */
  public function testFromDynamicValueMatchesFieldsById(): void {
    $uri = 'meta.com/thrift/test/OtherPoint';
    $type = (new ThriftTypeSystemBuilder())
      ->addType(
        $uri,
        ThriftTypeDefinitionHelper::struct(vec[
          self::field(1, 'a', ThriftTypeIds::i32(), is_optional=false),
          self::field(2, 'b', ThriftTypeIds::i32(), is_optional=false),
          self::field(3, 'c', ThriftTypeIds::any(), is_optional=false),
          self::field(
            4,
            'd',
            ThriftTypeIds::list(ThriftTypeIds::i32()),
            is_optional=false,
          ),
        ]),
      )
      ->build()
      ->userDefined($uri)
      ->asStruct();

    $point = ThriftDynamicBridge::fromDynamicValue(
      ThriftDynamicValue::makeStruct($type, dict[
        'a' => ThriftDynamicValue::makeI32(3),
        'b' => ThriftDynamicValue::makeI32(4),
        'c' => ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(5)),
        'd' => ThriftDynamicValue::makeList(
          ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
          vec[ThriftDynamicValue::makeI32(6)],
        ),
      ]),
      apache_thrift_fixture_Point::class,
    );

    expect($point->x)->toEqual(3);
    expect($point->y)->toEqual(4);
  }

  /**
   * As in C++, an `any` value converts to and from its `AnyStruct` at the
   * root.
   */
  public function testAnyAtTheRoot(): void {
    $value = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7));
    $any = $value->anyStruct();

    expect(
      ThriftDynamicBridge::toDynamicValueOf(ThriftTypeSystem::any(), $any)
        ->isEqualTo($value),
    )->toBeTrue();
    expect(ThriftDynamicBridge::fromDynamicValue(
      $value,
      apache_thrift_type_AnyStruct::class,
    ))->toBePHPEqual($any);
    expect(ThriftDynamicBridge::fromDynamicValueOf($value))->toBePHPEqual($any);
  }

  /**
   * An empty union converts back as an empty generated union.
   */
  public function testEmptyUnionConvertsBack(): void {
    $union = ThriftDynamicBridge::fromDynamicValue(
      ThriftDynamicValue::makeDefault(
        self::fixtureTypes()->userDefined(self::FIXTURE.'Shape')->asUnion(),
      ),
      apache_thrift_fixture_Shape::class,
    );

    expect($union->getType())->toEqual(
      apache_thrift_fixture_ShapeEnum::_EMPTY_,
    );
  }

  /**
   * As in C++, a struct and a union don't convert to each other, at the root
   * or in a field; a scalar doesn't fill a generated struct; and only an
   * `any` value fills a root `AnyStruct`.
   */
  public function testFromDynamicValueKindsMustMatch(): void {
    $everything = ThriftDynamicBridge::toDynamicValue(
      self::everything(),
      apache_thrift_fixture_Everything::withDefaultValues(),
    );
    self::expectReadRejected(
      $everything,
      apache_thrift_fixture_Shape::class,
      "Read union where the value's type is '".self::FIXTURE."Everything'",
    );
    self::expectReadRejected(
      ThriftDynamicValue::makeI32(1),
      apache_thrift_fixture_Point::class,
      "Read struct where the value's type is 'i32'",
    );
    self::expectReadRejected(
      $everything,
      apache_thrift_type_AnyStruct::class,
      "Read any where the value's type is '".self::FIXTURE."Everything'",
    );

    $uri = 'meta.com/thrift/test/PointAtUnionId';
    $type = (new ThriftTypeSystemBuilder())
      ->addType(
        $uri,
        ThriftTypeDefinitionHelper::struct(vec[
          self::field(
            15,
            'unionField',
            ThriftTypeIds::uri(self::FIXTURE.'Point'),
          ),
        ]),
      )
      ->addType(
        self::FIXTURE.'Point',
        ThriftTypeDefinitionHelper::struct(vec[]),
      )
      ->build()
      ->userDefined($uri)
      ->asStruct();
    self::expectReadRejected(
      ThriftDynamicValue::makeStruct($type, dict[
        'unionField' =>
          ThriftDynamicValue::makeStruct($type->atId(15)->type()->asStruct()),
      ]),
      apache_thrift_fixture_Everything::class,
      "Read union where the value's type is '".self::FIXTURE."Point'",
    );
  }

  /**
   * As in C++, fields the type doesn't define are skipped, so a union whose
   * active field it doesn't define is empty. Writes resume after a skipped
   * list of structs.
   */
  public function testFieldsTheTypeDoesntDefineAreSkipped(): void {
    $types = (new ThriftTypeSystemBuilder())
      ->addType(
        ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ThriftTypeDefinitionHelper::struct(vec[
          self::field(2, 'Two', ThriftTypeIds::i32(), is_optional=false),
        ]),
      )
      ->addType(
        ThriftDynamicJson5TestTypes::UNION,
        ThriftTypeDefinitionHelper::union(
          vec[self::field(7, 'i32Value', ThriftTypeIds::i32())],
        ),
      )
      ->addType(
        'facebook.com/thrift/json5/Recursive',
        ThriftTypeDefinitionHelper::struct(vec[
          self::field(3, 'ids', ThriftTypeIds::set(ThriftTypeIds::i32())),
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
      "Wrote struct where type 'facebook.com/thrift/json5/ExampleUnion' is expected",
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
      "Wrote union where type 'facebook.com/thrift/json5/Nested' is expected",
    );
  }

  /**
   * As in C++, a struct written into a union-typed field is rejected.
   */
  public function testNestedStructDoesntFillUnionField(): void {
    $prefix = 'meta.com/thrift/test/';
    $type = (new ThriftTypeSystemBuilder())
      ->addType(
        $prefix.'NestedUnion',
        ThriftTypeDefinitionHelper::union(
          vec[self::field(1, 'nested', ThriftTypeIds::string())],
        ),
      )
      ->addType(
        $prefix.'UnionField',
        ThriftTypeDefinitionHelper::struct(vec[
          self::field(
            2,
            'structValue',
            ThriftTypeIds::uri($prefix.'NestedUnion'),
          ),
        ]),
      )
      ->build()
      ->userDefined($prefix.'UnionField')
      ->asStruct();
    expect(
      () ==> ThriftDynamicBridge::toDynamicValue(
        $type,
        facebook\thrift\json5\Unqualified::fromShape(shape(
          'structValue' =>
            facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
        )),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Wrote struct where type '".$prefix."NestedUnion' is expected",
    );
  }

  /**
   * A write or read of the wrong kind is rejected. As in C++, an i32 and an
   * enum don't convert to each other. Writes let a string fill a binary;
   * reads let a binary fill a string.
   */
  public function testScalarKindsMustMatch(): void {
    $prefix = 'meta.com/thrift/test/';
    $struct = (
      int $id,
      string $name,
      facebook\thrift\type_system\TypeId $type,
    ) ==> ThriftTypeDefinitionHelper::struct(vec[
      self::field($id, $name, $type),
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
        $prefix.'NestedI32Field',
        $struct(1, 'nested', ThriftTypeIds::i32()),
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
      'NestedI32Field',
      facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
      "Wrote string where type 'i32' is expected",
    );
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

    $value = (string $name, string $field, IThriftDynamicValue $field_value) ==>
      ThriftDynamicValue::makeStruct(
        $types->userDefined($prefix.$name)->asStruct(),
        dict[$field => $field_value],
      );
    self::expectReadRejected(
      $value('I32Field', 'enumValue', ThriftDynamicValue::makeI32(1)),
      facebook\thrift\json5\Unqualified::class,
      "Read enum where the value's type is 'i32'",
    );
    self::expectReadRejected(
      $value(
        'EnumField',
        'One',
        ThriftDynamicValue::makeEnum(
          $types->userDefined($prefix.'Enum')->asEnum(),
          1,
        ),
      ),
      apache_thrift_fixture_Point::class,
      "Read i32 where the value's type is '".$prefix."Enum'",
    );
    self::expectReadRejected(
      $value('StringField', 'binaryValue', ThriftDynamicValue::makeString('b')),
      facebook\thrift\json5\Example::class,
      "Read binary where the value's type is 'string'",
    );
    expect(
      ThriftDynamicBridge::fromDynamicValue(
        $value('BinaryField', 'nested', ThriftDynamicValue::makeBinary('n')),
        facebook\thrift\json5\Nested::class,
      )->nested,
    )->toEqual('n');
  }

  /**
   * Writes the serializers can't make are rejected, as are reads that don't
   * match the value; a rejected read leaves the value to the next read.
   */
  public function testProtocolMisuseIsRejected(): void {
    $union = ThriftDynamicJson5TestTypes::typeSystem()
      ->userDefined(ThriftDynamicJson5TestTypes::UNION)
      ->asUnion();
    $protocol = new ThriftDynamicValueProtocol($union);
    expect(() ==> $protocol->result())->toThrow(
      nameof ThriftInvalidValueException,
      'No complete value was written',
    );
    $protocol->writeUnionBegin('');
    expect(() ==> $protocol->writeI32(1))->toThrow(
      nameof ThriftInvalidValueException,
      "Value written outside a field of '".$union->uri()."'",
    );
    $protocol->writeFieldBegin('', TType::I32, 7);
    $protocol->writeI32(1);
    $protocol->writeFieldEnd();
    $protocol->writeFieldBegin('', TType::I64, 1);
    $protocol->writeI64(2);
    $protocol->writeFieldEnd();
    expect(() ==> $protocol->writeStructEnd())->toThrow(
      nameof ThriftInvalidValueException,
      "More than one field written for union '".$union->uri()."'",
    );

    $written = new ThriftDynamicValueProtocol($union);
    facebook\thrift\json5\ExampleUnion::withDefaultValues()->write($written);
    expect(() ==> $written->writeUnionBegin(''))->toThrow(
      nameof ThriftInvalidValueException,
      'The value is already written',
    );

    $read = ThriftDynamicValueProtocol::reading(ThriftDynamicValue::makeI32(1));
    $string = '';
    expect(() ==> $read->readString(inout $string))->toThrow(
      nameof ThriftInvalidValueException,
      "Read string where the value's type is 'i32'",
    );
    $i32 = 0;
    $read->readI32(inout $i32);
    expect($i32)->toEqual(1);
    expect(() ==> $read->readI32(inout $i32))->toThrow(
      nameof TProtocolException,
      'Read past the end of the value',
    );

    $list = ThriftDynamicValueProtocol::reading(ThriftDynamicValue::makeList(
      ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      vec[ThriftDynamicValue::makeI32(1)],
    ));
    $element_type = null;
    $size = null;
    $list->readListBegin(inout $element_type, inout $size);
    expect(() ==> $list->readEnum('', inout $i32))->toThrow(
      nameof ThriftInvalidValueException,
      "Read enum where the value's type is 'i32'",
    );
  }

  /**
   * Alias fields take the alias type, with a primitive or a container target,
   * and union fields of a container alias write the generated object's bytes.
   * A mismatch names the alias.
   */
  public function testOpaqueAliasFields(): void {
    $user_id = 'meta.com/thrift/test/OneAlias';
    $int_list = 'meta.com/thrift/test/IntList';
    $int_set = 'meta.com/thrift/test/IntSet';
    $string_map = 'meta.com/thrift/test/StringMap';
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
        $int_set,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::set(ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        $string_map,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ThriftTypeDefinitionHelper::struct(vec[
          self::field(3, 'Three', ThriftTypeIds::i32()),
          self::field(1, 'One', ThriftTypeIds::uri($user_id)),
          self::field(2, 'Two', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        ThriftDynamicJson5TestTypes::UNION,
        ThriftTypeDefinitionHelper::union(vec[
          self::field(2, 'stringValue', ThriftTypeIds::uri($user_id)),
          self::field(12, 'listValue', ThriftTypeIds::uri($int_list)),
          self::field(13, 'setValue', ThriftTypeIds::uri($int_set)),
          self::field(14, 'mapValue', ThriftTypeIds::uri($string_map)),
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

    $union_type =
      $types->userDefined(ThriftDynamicJson5TestTypes::UNION)->asUnion();
    foreach (
      dict[
        'listValue' => tuple($int_list, shape('listValue' => vec[1, 2])),
        'setValue' => tuple($int_set, shape('setValue' => keyset[3, 1])),
        'mapValue' =>
          tuple($string_map, shape('mapValue' => dict['b' => 2, 'a' => 1])),
      ] as $name => list($alias, $fields)
    ) {
      $object = facebook\thrift\json5\ExampleUnion::fromShape($fields);
      $union = ThriftDynamicBridge::toDynamicValue($union_type, $object);
      expect($union->asStructured()->getField($name)?->type()?->typeName())
        ->toEqual($alias);
      $buffer = new TMemoryBuffer();
      $union->writeTo(new TCompactProtocolAccelerated($buffer));
      expect(PHP\bin2hex($buffer->getBuffer()))
        ->toEqual(PHP\bin2hex(TCompactSerializer::serialize($object)));
    }

    expect(
      () ==> ThriftDynamicBridge::toDynamicValue(
        $union_type,
        facebook\thrift\json5\ExampleUnion::fromShape(
          shape('stringValue' => 'a'),
        ),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Wrote string where type '".$user_id."' is expected",
    );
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

  private static function expectReadRejected(
    IThriftDynamicValue $value,
    classname<IThriftStruct> $class,
    string $message,
  ): void {
    expect(() ==> ThriftDynamicBridge::fromDynamicValue($value, $class))
      ->toThrow(nameof ThriftInvalidValueException, $message);
  }

  private static function field(
    int $id,
    string $name,
    facebook\thrift\type_system\TypeId $type_id,
    named bool $is_optional = true,
  )[]: facebook\thrift\type_system\SerializableFieldDefinition {
    return ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=$is_optional
        ? facebook\thrift\type_system\PresenceQualifier::OPTIONAL
        : facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
      type_id=$type_id,
    );
  }
}

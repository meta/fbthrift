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
final class ThriftDynamicValueTest extends WWWTest {
  use ClassLevelTest;

  public function testScalars(): void {
    expect(ThriftDynamicValue::makeBool(true)->asBool())->toBeTrue();
    expect(ThriftDynamicValue::makeByte(-128)->asByte())->toEqual(-128);
    expect(ThriftDynamicValue::makeI16(Math\INT16_MAX)->asI16())->toEqual(
      Math\INT16_MAX,
    );
    expect(ThriftDynamicValue::makeI32(-2147483648)->asI32())
      ->toEqual(-2147483648);
    expect(ThriftDynamicValue::makeI64(PHP_INT_MAX)->asI64())
      ->toEqual(PHP_INT_MAX);
    expect(ThriftDynamicValue::makeDouble(0.1)->asDouble())->toEqual(0.1);
    expect(ThriftDynamicValue::makeString('é')->asString())->toEqual('é');
    expect(ThriftDynamicValue::makeBinary("\xff")->asBinary())
      ->toEqual("\xff");
  }

  public function testFloatHoldsThirtyTwoBits(): void {
    expect(ThriftDynamicValue::makeFloat(0.1)->asFloat())
      ->toEqual(0.10000000149011612);
  }

  public static function providerOutOfRange(
  ): dict<string, shape('make' => (function(): IThriftDynamicValue))> {
    return dict[
      'byte' => shape('make' => () ==> ThriftDynamicValue::makeByte(128)),
      'i16' => shape('make' => () ==> ThriftDynamicValue::makeI16(-32769)),
      'i32' => shape('make' => () ==> ThriftDynamicValue::makeI32(1 << 31)),
      'enum' => shape(
        'make' => () ==> ThriftDynamicValue::makeEnum(
          ThriftTypeSystemTestFixture::typeSystem()
            ->userDefined(ThriftTypeSystemTestFixture::COLOR)
            as ThriftEnumTypeRef,
          1 << 31,
        ),
      ),
    ];
  }

  <<DataProvider('providerOutOfRange')>>
  public function testOutOfRange(
    (function(): IThriftDynamicValue) $make,
  ): void {
    expect($make)->toThrow(nameof ThriftInvalidValueException);
  }

  public static function providerPrimitiveKinds(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'class' => classname<IThriftDynamicValue>,
    'read' => (function(IThriftDynamicValue): mixed),
    'sibling' => (function(IThriftDynamicValue): mixed),
  )> {
    $color = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::COLOR) as ThriftEnumTypeRef;
    return dict[
      'bool' => shape(
        'value' => ThriftDynamicValue::makeBool(true),
        'class' => ThriftDynamicBool::class,
        'read' => $v ==> $v->asBool(),
        'sibling' => $v ==> $v->asByte(),
      ),
      'byte' => shape(
        'value' => ThriftDynamicValue::makeByte(1),
        'class' => ThriftDynamicByte::class,
        'read' => $v ==> $v->asByte(),
        'sibling' => $v ==> $v->asI16(),
      ),
      'i16' => shape(
        'value' => ThriftDynamicValue::makeI16(2),
        'class' => ThriftDynamicI16::class,
        'read' => $v ==> $v->asI16(),
        'sibling' => $v ==> $v->asI32(),
      ),
      'i32' => shape(
        'value' => ThriftDynamicValue::makeI32(3),
        'class' => ThriftDynamicI32::class,
        'read' => $v ==> $v->asI32(),
        'sibling' => $v ==> $v->asEnum(),
      ),
      'i64' => shape(
        'value' => ThriftDynamicValue::makeI64(4),
        'class' => ThriftDynamicI64::class,
        'read' => $v ==> $v->asI64(),
        'sibling' => $v ==> $v->asI32(),
      ),
      'enum' => shape(
        'value' => ThriftDynamicValue::makeEnum($color, 1),
        'class' => ThriftDynamicEnum::class,
        'read' => $v ==> $v->asEnum(),
        'sibling' => $v ==> $v->asI32(),
      ),
      'float' => shape(
        'value' => ThriftDynamicValue::makeFloat(0.5),
        'class' => ThriftDynamicFloat::class,
        'read' => $v ==> $v->asFloat(),
        'sibling' => $v ==> $v->asDouble(),
      ),
      'double' => shape(
        'value' => ThriftDynamicValue::makeDouble(0.1),
        'class' => ThriftDynamicDouble::class,
        'read' => $v ==> $v->asDouble(),
        'sibling' => $v ==> $v->asFloat(),
      ),
      'string' => shape(
        'value' => ThriftDynamicValue::makeString('a'),
        'class' => ThriftDynamicString::class,
        'read' => $v ==> $v->asString(),
        'sibling' => $v ==> $v->asBinary(),
      ),
      'binary' => shape(
        'value' => ThriftDynamicValue::makeBinary('b'),
        'class' => ThriftDynamicBinary::class,
        'read' => $v ==> $v->asBinary(),
        'sibling' => $v ==> $v->asString(),
      ),
    ];
  }

  /**
   * Each kind's class makes its defaults and reads it back from a container,
   * and accessors reject the classes that hold the same Hack type.
   */
  <<DataProvider('providerPrimitiveKinds')>>
  public function testPrimitiveKinds(
    IThriftDynamicValue $value,
    classname<IThriftDynamicValue> $class,
    (function(IThriftDynamicValue): mixed) $read,
    (function(IThriftDynamicValue): mixed) $sibling,
  ): void {
    $type = $value->type();
    expect(ThriftDynamicValue::makeDefault($type))->toBeInstanceOf($class);
    $element = C\onlyx(
      ThriftDynamicValue::makeList(ThriftTypeSystem::listOf($type), vec[$value])
        ->asList()
        ->elements(),
    );
    expect($element)->toBeInstanceOf($class);
    expect($read($element))->toEqual($read($value));
    expect(() ==> $sibling($value))->toThrow(
      nameof ThriftInvalidValueException,
    );
  }

  public function testWrongKind(): void {
    expect(() ==> ThriftDynamicValue::makeI32(1)->asI64())
      ->toThrow(nameof ThriftInvalidValueException, 'Value is not an i64');
  }

  public function testEnumKeepsUnknownValues(): void {
    $color = self::color();
    $value = ThriftDynamicValue::makeEnum($color, 7);
    expect($value->asEnum())->toEqual(7);
    expect($value->type()->isEqualIdentityTo($color))->toBeTrue();
  }

  public function testNestedLists(): void {
    $inner = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $outer = ThriftTypeSystem::listOf($inner);
    $value = ThriftDynamicValue::makeList($outer, vec[
      ThriftDynamicValue::makeList($inner, vec[
        ThriftDynamicValue::makeI32(1),
        ThriftDynamicValue::makeI32(2),
      ]),
    ]);
    $elements = C\onlyx($value->asList()->elements())->asList()->elements();
    expect(Vec\map($elements, $e ==> $e->asI32()))->toEqual(vec[1, 2]);
  }

  public function testListRejectsWrongElementType(): void {
    expect(
      () ==> ThriftDynamicValue::makeList(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        vec[ThriftDynamicValue::makeI64(1)],
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Value of type 'i64' doesn't match type 'i32'",
    );
  }

  public function testDefaults(): void {
    expect(ThriftDynamicValue::makeDefault(ThriftTypeSystem::bool())->asBool())
      ->toBeFalse();
    expect(ThriftDynamicValue::makeDefault(self::color())->asEnum())
      ->toEqual(0);
    expect(
      ThriftDynamicValue::makeDefault(ThriftTypeSystem::float())->asFloat(),
    )->toEqual(0.0);
    expect(
      ThriftDynamicValue::makeDefault(ThriftTypeSystem::string())->asString(),
    )->toEqual('');
    expect(
      ThriftDynamicValue::makeDefault(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      )->asList()->elements(),
    )->toEqual(vec[]);
    expect(
      ThriftDynamicValue::makeDefault(
        ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
      )->asSet()->elements(),
    )->toEqual(vec[]);
    expect(() ==> ThriftDynamicValue::makeDefault(ThriftTypeSystem::any()))
      ->toThrow(
        nameof ThriftInvalidValueException,
        "Values of type 'any' aren't supported yet",
      );
  }

  public function testStructDefaults(): void {
    $point = ThriftDynamicValue::makeDefault(self::point());
    expect($point->asStructured()->getField('x')?->asI32())->toEqual(0);
    expect($point->asStructured()->getField('tags')?->asList()?->elements())
      ->toEqual(vec[]);
    expect($point->asStructured()->getFieldById(5)?->asEnum())->toEqual(0);
    expect($point->asStructured()->hasField('x'))->toBeTrue();
    expect($point->asStructured()->hasField('label'))->toBeFalse();
    expect($point->asStructured()->getField('label'))->toBeNull();
    expect($point->asStructured()->getField('next'))->toBeNull();
  }

  public function testMakeStruct(): void {
    $point = self::point();
    $value = ThriftDynamicValue::makeStruct($point, dict[
      'label' => ThriftDynamicValue::makeString('origin'),
      'next' => ThriftDynamicValue::makeStruct($point, dict[
        'x' => ThriftDynamicValue::makeI32(3),
      ]),
    ]);
    expect($value->hasFieldById(2))->toBeTrue();
    expect($value->getField('label')?->asString())->toEqual('origin');
    expect($value->getField('next')?->asStructured()?->getField('x')?->asI32())
      ->toEqual(3);
    expect($value->getField('x')?->asI32())->toEqual(0);
  }

  public function testStructFieldErrors(): void {
    $point = self::point();
    expect(
      () ==> ThriftDynamicValue::makeStruct($point, dict[
        'y' => ThriftDynamicValue::makeI32(1),
      ]),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Field 'y' not found in struct",
    );
    expect(
      () ==> ThriftDynamicValue::makeStruct($point, dict[
        'x' => ThriftDynamicValue::makeI64(1),
      ]),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Value of type 'i64' doesn't match type 'i32'",
    );
    expect(
      () ==> ThriftDynamicValue::makeDefault($point)->asStructured()
        ->getFieldById(9),
    )
      ->toThrow(
        nameof ThriftInvalidValueException,
        'Field with id 9 not found in struct',
      );
    expect(
      () ==> ThriftDynamicValue::makeDefault($point)->asStructured()
        ->getField('z'),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Field 'z' not found in struct",
    );
    expect(() ==> ThriftDynamicValue::makeI32(1)->asStructured()->getField('x'))
      ->toThrow(
        nameof ThriftInvalidValueException,
        'Value is not a struct or union',
      );
  }

  /**
   * struct Config {
   *   1: i32 n = 7;
   *   2: list<string> names = ["a"];
   *   3: Point origin = {"x": 3};
   *   4: Shape shape = {"radius": 1.5};
   *   5: optional i32 maybe = 5;
   * }
   *
   * Config also has `6: set<i32> ids` and `7: map<string, i32> counts`.
   */
  public function testCustomDefaults(): void {
    $config = self::config(dict[
      'n' => shape('int32Datum' => 7),
      'names' => shape(
        'listDatum' => vec[
          facebook\thrift\type_system\SerializableRecord::fromShape(
            shape('textDatum' => 'a'),
          ),
        ],
      ),
      'origin' => shape(
        'fieldSetDatum' => dict[
          1 => facebook\thrift\type_system\SerializableRecord::fromShape(
            shape('int32Datum' => 3),
          ),
        ],
      ),
      'shape' => shape(
        'fieldSetDatum' => dict[
          2 => facebook\thrift\type_system\SerializableRecord::fromShape(
            shape('float64Datum' => 1.5),
          ),
        ],
      ),
      'maybe' => shape('int32Datum' => 5),
    ]);
    $value = ThriftDynamicValue::makeDefault($config);
    expect($value->asStructured()->getField('n')?->asI32())->toEqual(7);
    expect(
      Vec\map(
        $value->asStructured()->getField('names')?->asList()?->elements() ??
          vec[],
        $name ==> $name->asString(),
      ),
    )->toEqual(vec['a']);
    $origin = $value->asStructured()->getField('origin');
    expect($origin?->asStructured()?->getField('x')?->asI32())->toEqual(3);
    expect($origin?->asStructured()?->getField('tags')?->asList()?->elements())
      ->toEqual(vec[]);
    expect($value->asStructured()
      ->getField('shape')
      ?->asStructured()
      ?->getField('radius')
      ?->asDouble())
      ->toEqual(1.5);
    expect($value->asStructured()->getField('maybe'))->toBeNull();
  }

  public static function providerBadCustomDefaults(): dict<string, shape(
    'default' =>
      facebook\thrift\type_system\SerializableRecord::TConstructorShape,
    'field' => string,
    'message' => string,
  )> {
    $double = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('float64Datum' => 1.5),
    );
    return dict[
      'wrong kind' => shape(
        'default' => shape('textDatum' => '7'),
        'field' => 'n',
        'message' =>
          'tried to access SerializableRecord with inactive kind, actual kind was: textDatum',
      ),
      'two union fields' => shape(
        'default' => shape('fieldSetDatum' => dict[1 => $double, 2 => $double]),
        'field' => 'shape',
        'message' => 'Union cannot have more than one active field in record',
      ),
      'unknown union field' => shape(
        'default' => shape('fieldSetDatum' => dict[9 => $double]),
        'field' => 'shape',
        'message' => 'Unknown field id 9 in union record',
      ),
      'i32 out of range' => shape(
        'default' => shape('int32Datum' => 1 << 40),
        'field' => 'n',
        'message' => 'Value 1099511627776 is out of range for i32',
      ),
    ];
  }

  <<DataProvider('providerBadCustomDefaults')>>
  public function testBadCustomDefaults(
    facebook\thrift\type_system\SerializableRecord::TConstructorShape $default,
    string $field,
    string $message,
  ): void {
    $config = self::config(dict[$field => $default]);
    expect(() ==> ThriftDynamicValue::makeDefault($config))
      ->toThrow(nameof ThriftInvalidValueException, $message);
  }

  public function testSuppliedFieldSkipsItsCustomDefault(): void {
    $config = self::config(dict['n' => shape('textDatum' => '7')]);
    $value = ThriftDynamicValue::makeStruct($config, dict[
      'n' => ThriftDynamicValue::makeI32(3),
    ]);
    expect($value->getField('n')?->asI32())->toEqual(3);
  }

  public function testStructCustomDefaultSkipsUnknownIds(): void {
    $config = self::config(dict[
      'origin' => shape(
        'fieldSetDatum' => dict[
          1 => facebook\thrift\type_system\SerializableRecord::fromShape(
            shape('int32Datum' => 3),
          ),
          9 => facebook\thrift\type_system\SerializableRecord::fromShape(
            shape('int32Datum' => 5),
          ),
        ],
      ),
    ]);
    expect(
      ThriftDynamicValue::makeDefault($config)->asStructured()
        ->getField('origin')
        ?->asStructured()
        ?->getField('x')
        ?->asI32(),
    )->toEqual(3);
  }

  public function testEmptyUnionCustomDefault(): void {
    $config = self::config(dict['shape' => shape('fieldSetDatum' => dict[])]);
    $value = ThriftDynamicValue::makeDefault($config);
    expect($value->asStructured()->getField('shape')?->asUnion()?->isEmpty())
      ->toBeTrue();
  }

  public function testUnion(): void {
    $shape = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE) as ThriftUnionTypeRef;
    $empty = ThriftDynamicValue::makeDefault($shape);
    expect($empty->asUnion()->isEmpty())->toBeTrue();
    expect($empty->asUnion()->activeField())->toBeNull();

    $value = ThriftDynamicValue::makeUnion(
      $shape,
      'radius',
      ThriftDynamicValue::makeDouble(2.0),
    );
    expect($value->isEmpty())->toBeFalse();
    expect($value->activeField()?->name())->toEqual('radius');
    expect($value->getFieldById(2)?->asDouble())->toEqual(2.0);
    expect($value->hasField('radius'))->toBeTrue();
    expect($value->hasField('point'))->toBeFalse();
    expect(() ==> $value->getField('point'))->toThrow(
      nameof ThriftInvalidValueException,
      "Field 'point' is not the active field in union",
    );
    expect(() ==> $value->getField('z'))->toThrow(
      nameof ThriftInvalidValueException,
      "Field 'z' not found in union",
    );
    expect(() ==> $value->getFieldById(99))->toThrow(
      nameof ThriftInvalidValueException,
      'Field with id 99 not found in union',
    );
    expect(
      () ==> ThriftDynamicValue::makeUnion(
        $shape,
        'z',
        ThriftDynamicValue::makeDouble(2.0),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Field 'z' not found in union",
    );
  }

  public function testSetKeepsFirstOfRepeatedElements(): void {
    $type = ThriftTypeSystem::setOf(ThriftTypeSystem::i32());
    $set = ThriftDynamicValue::makeSet(
      $type,
      Vec\map(vec[3, 1, 3, 2], $i ==> ThriftDynamicValue::makeI32($i)),
    );
    expect(Vec\map($set->asSet()->elements(), $e ==> $e->asI32()))->toEqual(
      vec[3, 1, 2],
    );
    expect($set->count())->toEqual(3);
    expect($set->contains(ThriftDynamicValue::makeI32(1)))->toBeTrue();
    expect($set->contains(ThriftDynamicValue::makeI32(5)))->toBeFalse();
    expect(() ==> $set->contains(ThriftDynamicValue::makeI64(1)))->toThrow(
      nameof ThriftInvalidValueException,
      "Value of type 'i64' doesn't match type 'i32'",
    );
  }

  public function testFloatElementsCompareAsCpp(): void {
    $set = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
      Vec\map(
        vec[(float)'-0', 0.0, Math\NAN, Math\NAN],
        $d ==> ThriftDynamicValue::makeDouble($d),
      ),
    );
    expect($set->count())->toEqual(3);
    expect($set->contains(ThriftDynamicValue::makeDouble(0.0)))->toBeTrue();
    expect($set->contains(ThriftDynamicValue::makeDouble(Math\NAN)))
      ->toBeFalse();
  }

  public function testStructAndContainerElements(): void {
    $point = self::point();
    $points = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf($point),
      vec[
        ThriftDynamicValue::makeDefault($point),
        ThriftDynamicValue::makeStruct($point, dict[
          'label' => ThriftDynamicValue::makeString(''),
        ]),
        ThriftDynamicValue::makeDefault($point),
      ],
    );
    expect($points->count())->toEqual(2);

    $inner = ThriftTypeSystem::setOf(ThriftTypeSystem::i32());
    $make_inner = (vec<int> $ints) ==> ThriftDynamicValue::makeSet(
      $inner,
      Vec\map($ints, $i ==> ThriftDynamicValue::makeI32($i)),
    );
    $sets = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf($inner),
      vec[$make_inner(vec[1, 2]), $make_inner(vec[2, 1])],
    );
    expect($sets->count())->toEqual(1);
    expect($sets->contains($make_inner(vec[2, 1])))->toBeTrue();
  }

  public function testMapAndUnionElements(): void {
    $map_type =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $map = (vec<(int, int)> $entries) ==> ThriftDynamicValue::makeMap(
      $map_type,
      Vec\map(
        $entries,
        $e ==> tuple(
          ThriftDynamicValue::makeI32($e[0]),
          ThriftDynamicValue::makeI32($e[1]),
        ),
      ),
    );
    $maps = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf($map_type),
      vec[
        $map(vec[tuple(1, 10), tuple(2, 20)]),
        $map(vec[tuple(2, 20), tuple(1, 10)]),
        $map(vec[tuple(1, 10), tuple(2, 21)]),
      ],
    );
    expect($maps->count())->toEqual(2);

    $shape = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE) as ThriftUnionTypeRef;
    $radius = (float $r) ==> ThriftDynamicValue::makeUnion(
      $shape,
      'radius',
      ThriftDynamicValue::makeDouble($r),
    );
    $shapes = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf($shape),
      vec[
        ThriftDynamicValue::makeDefault($shape),
        $radius(1.0),
        ThriftDynamicValue::makeDefault($shape),
        $radius(1.0),
        $radius(2.0),
      ],
    );
    expect($shapes->count())->toEqual(3);
    expect($shapes->contains(ThriftDynamicValue::makeDefault($shape)))
      ->toBeTrue();
  }

  public function testFindReturnsTheStoredElement(): void {
    $negative_zero = (float)'-0';
    $set = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
      vec[ThriftDynamicValue::makeDouble($negative_zero)],
    );
    expect(
      PHP\pack(
        'E',
        $set->find(ThriftDynamicValue::makeDouble(0.0))?->asDouble() ?? 1.0,
      ),
    )->toEqual(PHP\pack('E', $negative_zero));
    expect($set->find(ThriftDynamicValue::makeDouble(1.0)))->toBeNull();
    $map = ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::double(),
        ThriftTypeSystem::i32(),
      ),
      vec[tuple(
        ThriftDynamicValue::makeDouble($negative_zero),
        ThriftDynamicValue::makeI32(1),
      )],
    );
    expect(
      PHP\pack(
        'E',
        $map->findKey(ThriftDynamicValue::makeDouble(0.0))?->asDouble() ?? 1.0,
      ),
    )->toEqual(PHP\pack('E', $negative_zero));
    expect($map->findKey(ThriftDynamicValue::makeDouble(1.0)))->toBeNull();
  }

  public function testBoolElements(): void {
    $set = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::bool()),
      Vec\map(vec[true, false, true], $b ==> ThriftDynamicValue::makeBool($b)),
    );
    expect($set->count())->toEqual(2);
    expect($set->contains(ThriftDynamicValue::makeBool(false)))->toBeTrue();
    expect(Vec\map($set->elements(), $e ==> $e->asBool()))->toEqual(
      vec[true, false],
    );
  }

  public static function providerEqualValues(): dict<string, shape(
    'left' => IThriftDynamicValue,
    'right' => IThriftDynamicValue,
  )> {
    $map_type =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $set_type = ThriftTypeSystem::setOf(ThriftTypeSystem::double());
    return dict[
      '-0.0 and 0.0' => shape(
        'left' => ThriftDynamicValue::makeDouble(-0.0),
        'right' => ThriftDynamicValue::makeDouble(0.0),
      ),
      'sets in another order' => shape(
        'left' => ThriftDynamicValue::makeSet($set_type, vec[1.0, 2.0]),
        'right' => ThriftDynamicValue::makeSet($set_type, vec[2.0, 1.0]),
      ),
      'maps in another order' => shape(
        'left' => ThriftDynamicValue::makeMap(
          $map_type,
          vec[tuple(1, 10), tuple(2, 20)],
        ),
        'right' => ThriftDynamicValue::makeMap(
          $map_type,
          vec[tuple(2, 20), tuple(1, 10)],
        ),
      ),
    ];
  }

  <<DataProvider('providerEqualValues')>>
  public function testEqualValuesHashAlike(
    IThriftDynamicValue $left,
    IThriftDynamicValue $right,
  ): void {
    expect($left->isEqualTo($right))->toBeTrue();
    expect($left->hash())->toEqual($right->hash());
  }

  public function testMapReplacesRepeatedKeysInPlace(): void {
    $type = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::string(),
      ThriftTypeSystem::i32(),
    );
    $map = ThriftDynamicValue::makeMap($type, Vec\map(
      vec[tuple('a', 1), tuple('b', 2), tuple('a', 3)],
      $e ==> tuple(
        ThriftDynamicValue::makeString($e[0]),
        ThriftDynamicValue::makeI32($e[1]),
      ),
    ));
    expect(
      Vec\map(
        $map->asMap()->entries(),
        $e ==> tuple($e[0]->asString(), $e[1]->asI32()),
      ),
    )->toEqual(vec[tuple('a', 3), tuple('b', 2)]);
    expect($map->get(ThriftDynamicValue::makeString('a'))?->asI32())
      ->toEqual(3);
    expect($map->get(ThriftDynamicValue::makeString('z')))->toBeNull();
    expect($map->contains(ThriftDynamicValue::makeString('b')))->toBeTrue();
  }

  public function testMapKeepsFirstOfEqualKeys(): void {
    $map = ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::double(),
        ThriftTypeSystem::i32(),
      ),
      vec[
        tuple(
          ThriftDynamicValue::makeDouble((float)'-0'),
          ThriftDynamicValue::makeI32(1),
        ),
        tuple(
          ThriftDynamicValue::makeDouble(0.0),
          ThriftDynamicValue::makeI32(2),
        ),
      ],
    );
    $entries = $map->entries();
    expect(C\count($entries))->toEqual(1);
    expect(PHP\pack('E', $entries[0][0]->asDouble()))
      ->toEqual(PHP\pack('E', (float)'-0'));
    expect($entries[0][1]->asI32())->toEqual(2);
  }

  public function testListKeys(): void {
    $key_type = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $key = (vec<int> $ints) ==> ThriftDynamicValue::makeList(
      $key_type,
      Vec\map($ints, $i ==> ThriftDynamicValue::makeI32($i)),
    );
    $map = ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf($key_type, ThriftTypeSystem::bool()),
      vec[
        tuple($key(vec[1, 2]), ThriftDynamicValue::makeBool(true)),
        tuple($key(vec[2, 1]), ThriftDynamicValue::makeBool(false)),
      ],
    );
    expect($map->count())->toEqual(2);
    expect($map->get($key(vec[2, 1]))?->asBool())->toBeFalse();
  }

  public function testContainerErrors(): void {
    expect(() ==> ThriftDynamicValue::makeI32(1)->asList())->toThrow(
      nameof ThriftInvalidValueException,
      'Value is not a list',
    );
    expect(
      () ==> ThriftDynamicValue::makeDefault(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      )->asSet(),
    )->toThrow(nameof ThriftInvalidValueException, 'Value is not a set');
  }

  public function testSetAndMapCustomDefaults(): void {
    $one = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => 1),
    );
    $two = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => 2),
    );
    $config = self::config(dict[
      'ids' => shape('setDatum' => vec[$two, $one]),
      'counts' => shape(
        'mapDatum' => vec[
          facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
            shape(
              'key' =>
                facebook\thrift\type_system\SerializableRecord::fromShape(
                  shape('textDatum' => 'a'),
                ),
              'value' => $one,
            ),
          ),
        ],
      ),
    ]);
    $value = ThriftDynamicValue::makeDefault($config);
    expect(
      Vec\map(
        $value->asStructured()->getField('ids')?->asSet()?->elements() ?? vec[],
        $e ==> $e->asI32(),
      ),
    )->toEqual(vec[2, 1]);
    expect(
      $value->asStructured()
        ->getField('counts')
        ?->asMap()
        ?->get(ThriftDynamicValue::makeString('a'))
        ?->asI32(),
    )->toEqual(1);
    expect(
      ThriftDynamicValue::makeDefault(self::config(dict[]))
        ->asStructured()
        ->getField('counts')
        ?->asMap()
        ?->count(),
    )->toEqual(0);
  }

  private static function point(): ThriftStructTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT) as ThriftStructTypeRef;
  }

  private static function config(
    dict<
      string,
      facebook\thrift\type_system\SerializableRecord::TConstructorShape,
    > $defaults,
  ): ThriftStructTypeRef {
    $uri = 'meta.com/thrift/test/Config';
    $unqualified = facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED;
    $fields = vec[
      tuple(1, 'n', $unqualified, ThriftTypeIds::i32()),
      tuple(
        2,
        'names',
        $unqualified,
        ThriftTypeIds::list(ThriftTypeIds::string()),
      ),
      tuple(
        3,
        'origin',
        $unqualified,
        ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT),
      ),
      tuple(
        4,
        'shape',
        $unqualified,
        ThriftTypeIds::uri(ThriftTypeSystemTestFixture::SHAPE),
      ),
      tuple(6, 'ids', $unqualified, ThriftTypeIds::set(ThriftTypeIds::i32())),
      tuple(
        7,
        'counts',
        $unqualified,
        ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::i32()),
      ),
      tuple(
        5,
        'maybe',
        facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
        ThriftTypeIds::i32(),
      ),
    ];
    return (new ThriftTypeSystemBuilder())
      ->addType(
        $uri,
        ThriftTypeDefinitionHelper::struct(Vec\map(
          $fields,
          $f ==> {
            $default = $defaults[$f[1]] ?? null;
            return ThriftTypeDefinitionHelper::field(
              id=$f[0],
              name=$f[1],
              presence=$f[2],
              type_id=$f[3],
              custom_default=$default is null
                ? null
                : facebook\thrift\type_system\SerializableRecord::fromShape(
                    $default,
                  ),
            );
          },
        )),
      )
      ->buildLayeredOn(ThriftTypeSystemTestFixture::typeSystem())
      ->userDefined($uri) as ThriftStructTypeRef;
  }

  private static function color(): ThriftEnumTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::COLOR) as ThriftEnumTypeRef;
  }
}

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
            ->asEnum(),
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
      ->userDefined(ThriftTypeSystemTestFixture::COLOR)
      ->asEnum();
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
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE)
      ->asUnion();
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
    expect($set->contains(ThriftDynamicValue::makeFloat(0.0)))->toBeFalse();
    expect($set->find(ThriftDynamicValue::makeFloat(0.0)))->toBeNull();
  }

  public static function providerEquality(): dict<string, shape(
    'left' => IThriftDynamicValue,
    'right' => IThriftDynamicValue,
    'equal' => bool,
  )> {
    $i32_set = ThriftTypeSystem::setOf(ThriftTypeSystem::i32());
    $double_set = ThriftTypeSystem::setOf(ThriftTypeSystem::double());
    $i32_map =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $double_map = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::double(),
      ThriftTypeSystem::i32(),
    );
    $double_list = ThriftTypeSystem::listOf(ThriftTypeSystem::double());
    $union_type = ThriftDynamicJson5TestTypes::typeSystem()
      ->userDefined(ThriftDynamicJson5TestTypes::UNION)
      ->asUnion();
    $point = self::point();
    $case = (
      IThriftDynamicValue $left,
      IThriftDynamicValue $right,
      bool $equal,
    ) ==> shape('left' => $left, 'right' => $right, 'equal' => $equal);
    return dict[
      'same i32' => $case(
        ThriftDynamicValue::makeI32(7),
        ThriftDynamicValue::makeI32(7),
        true,
      ),
      'different i32' => $case(
        ThriftDynamicValue::makeI32(7),
        ThriftDynamicValue::makeI32(8),
        false,
      ),
      'same number, different type' => $case(
        ThriftDynamicValue::makeI32(7),
        ThriftDynamicValue::makeI64(7),
        false,
      ),
      'a string and a binary' => $case(
        ThriftDynamicValue::makeString('a'),
        ThriftDynamicValue::makeBinary('a'),
        false,
      ),
      '-0.0 and 0.0' => $case(
        ThriftDynamicValue::makeDouble((float)'-0'),
        ThriftDynamicValue::makeDouble(0.0),
        true,
      ),
      'NaN' => $case(
        ThriftDynamicValue::makeDouble(Math\NAN),
        ThriftDynamicValue::makeDouble(Math\NAN),
        false,
      ),
      'NaN inside a list' => $case(
        ThriftDynamicValue::makeList($double_list, vec[Math\NAN]),
        ThriftDynamicValue::makeList($double_list, vec[Math\NAN]),
        false,
      ),
      'lists in another order' => $case(
        ThriftDynamicValue::makeList($double_list, vec[1.0, 2.0]),
        ThriftDynamicValue::makeList($double_list, vec[2.0, 1.0]),
        false,
      ),
      'empty lists of different element types' => $case(
        ThriftDynamicValue::makeList($double_list, vec[]),
        ThriftDynamicValue::makeList(
          ThriftTypeSystem::listOf(ThriftTypeSystem::float()),
          vec[],
        ),
        false,
      ),
      'sets in another order' => $case(
        ThriftDynamicValue::makeSet($i32_set, vec[1, 2]),
        ThriftDynamicValue::makeSet($i32_set, vec[2, 1]),
        true,
      ),
      'a set and its subset' => $case(
        ThriftDynamicValue::makeSet($i32_set, vec[1]),
        ThriftDynamicValue::makeSet($i32_set, vec[1, 2]),
        false,
      ),
      'hashed sets in another order' => $case(
        ThriftDynamicValue::makeSet($double_set, vec[1.5, (float)'-0']),
        ThriftDynamicValue::makeSet($double_set, vec[0.0, 1.5]),
        true,
      ),
      'maps in another order' => $case(
        ThriftDynamicValue::makeMap($i32_map, vec[tuple(1, 10), tuple(2, 20)]),
        ThriftDynamicValue::makeMap($i32_map, vec[tuple(2, 20), tuple(1, 10)]),
        true,
      ),
      'maps with another value' => $case(
        ThriftDynamicValue::makeMap($i32_map, vec[tuple(1, 10)]),
        ThriftDynamicValue::makeMap($i32_map, vec[tuple(1, 99)]),
        false,
      ),
      'maps with another key' => $case(
        ThriftDynamicValue::makeMap($i32_map, vec[tuple(1, 10)]),
        ThriftDynamicValue::makeMap($i32_map, vec[tuple(2, 10)]),
        false,
      ),
      'hashed maps in another order' => $case(
        ThriftDynamicValue::makeMap(
          $double_map,
          vec[tuple(1.5, 10), tuple((float)'-0', 20)],
        ),
        ThriftDynamicValue::makeMap(
          $double_map,
          vec[tuple(0.0, 20), tuple(1.5, 10)],
        ),
        true,
      ),
      'hashed maps with another value' => $case(
        ThriftDynamicValue::makeMap($double_map, vec[tuple(1.5, 10)]),
        ThriftDynamicValue::makeMap($double_map, vec[tuple(1.5, 99)]),
        false,
      ),
      'hashed maps with another key' => $case(
        ThriftDynamicValue::makeMap($double_map, vec[tuple(1.5, 10)]),
        ThriftDynamicValue::makeMap($double_map, vec[tuple(2.5, 10)]),
        false,
      ),
      'equal structs' => $case(
        ThriftDynamicValue::makeDefault($point),
        ThriftDynamicValue::makeDefault($point),
        true,
      ),
      'structs with another field value' => $case(
        ThriftDynamicValue::makeStruct($point, dict['x' => 1]),
        ThriftDynamicValue::makeStruct($point, dict['x' => 2]),
        false,
      ),
      'a struct with and without an optional field' => $case(
        ThriftDynamicValue::makeStruct($point, dict['label' => 'a']),
        ThriftDynamicValue::makeDefault($point),
        false,
      ),
      'unions with another active field' => $case(
        ThriftDynamicValue::makeUnion($union_type, 'i16Value', 1),
        ThriftDynamicValue::makeUnion($union_type, 'i32Value', 1),
        false,
      ),
      'empty and non-empty unions' => $case(
        ThriftDynamicValue::makeDefault($union_type),
        ThriftDynamicValue::makeUnion($union_type, 'i32Value', 0),
        false,
      ),
    ];
  }

  <<DataProvider('providerEquality')>>
  public function testIsEqualTo(
    IThriftDynamicValue $left,
    IThriftDynamicValue $right,
    bool $equal,
  ): void {
    expect($left->isEqualTo($right))->toEqual($equal);
    expect($right->isEqualTo($left))->toEqual($equal);
    if ($equal) {
      expect($left->hash())->toEqual($right->hash());
    }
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
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE)
      ->asUnion();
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

  public function testRecordsRoundTrip(): void {
    $types = ThriftDynamicJson5TestTypes::typeSystem();
    $nested =
      ThriftDynamicJson5TestTypes::struct(ThriftDynamicJson5TestTypes::NESTED);
    $nested_value = (string $s) ==> ThriftDynamicValue::makeStruct(
      $nested,
      dict['nested' => ThriftDynamicValue::makeString($s)],
    );
    $values = vec[
      ThriftDynamicValue::makeList(
        ThriftTypeSystem::listOf($nested),
        vec[$nested_value('a')],
      ),
      ThriftDynamicValue::makeSet(
        ThriftTypeSystem::setOf($nested),
        vec[$nested_value('a'), $nested_value('b')],
      ),
      ThriftDynamicValue::makeMap(
        ThriftTypeSystem::mapOf($nested, ThriftTypeSystem::i32()),
        vec[tuple($nested_value('a'), ThriftDynamicValue::makeI32(1))],
      ),
    ];
    foreach (ThriftDynamicJson5TestTypes::unionMembers() as $member) {
      $values[] = $member['value'];
    }
    foreach ($values as $value) {
      $record = $value->toRecord();
      expect(
        ThriftDynamicValue::fromRecord($record, $value->type())
          ->isEqualTo($value),
      )->toBeTrue();
    }
    $empty = ThriftDynamicValue::makeDefault(
      $types->userDefined(ThriftDynamicJson5TestTypes::UNION),
    );
    expect($empty->toRecord()->getx_fieldSetDatum())->toEqual(dict[]);
    $zero = ThriftDynamicValue::makeUnion(
      $types->userDefined(ThriftDynamicJson5TestTypes::UNION)->asUnion(),
      'i32Value',
      ThriftDynamicValue::makeI32(0),
    );
    expect(Vec\keys($zero->toRecord()->getx_fieldSetDatum()))->toEqual(vec[7]);
  }

  public function testRecordsTakeTheirType(): void {
    expect(
      ThriftDynamicValue::fromRecord(
        facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('float32Datum' => 0.1),
        ),
        ThriftTypeSystem::float(),
      )->isEqualTo(ThriftDynamicValue::makeFloat(0.1)),
    )->toBeTrue();
    expect(
      () ==> ThriftDynamicValue::fromRecord(
        facebook\thrift\type_system\SerializableRecord::fromShape(shape(
          'fieldSetDatum' => dict[
            99 => facebook\thrift\type_system\SerializableRecord::fromShape(
              shape('int32Datum' => 1),
            ),
          ],
        )),
        ThriftDynamicJson5TestTypes::typeSystem()
          ->userDefined(ThriftDynamicJson5TestTypes::UNION),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Unknown field id 99 in union record',
    );
    $i32_record = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => 1),
    );
    expect(
      () ==> ThriftDynamicValue::fromRecord(
        facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('fieldSetDatum' => dict[6 => $i32_record, 7 => $i32_record]),
        ),
        ThriftDynamicJson5TestTypes::typeSystem()
          ->userDefined(ThriftDynamicJson5TestTypes::UNION),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Union cannot have more than one active field in record',
    );
  }

  public function testStructRecordsListFieldsById(): void {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $record = ThriftDynamicValue::makeStruct(
      ThriftDynamicJson5TestTypes::struct(
        ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
      ),
      dict['One' => $i32(1), 'Two' => $i32(2), 'Three' => $i32(3)],
    )->toRecord();
    expect(Vec\keys($record->getx_fieldSetDatum()))->toEqual(vec[1, 2, 3]);

    $point = ThriftDynamicValue::makeDefault(self::point())->toRecord();
    expect(Vec\keys($point->getx_fieldSetDatum()))->toEqual(vec[1, 3, 5]);
  }

  public function testRecordsCantHoldNaNOrNegativeZero(): void {
    expect(() ==> ThriftDynamicValue::makeDouble(Math\NAN)->toRecord())
      ->toThrow(
        nameof ThriftInvalidValueException,
        'NaN is not a valid Thrift datum',
      );
    expect(() ==> ThriftDynamicValue::makeFloat((float)'-0')->toRecord())
      ->toThrow(
        nameof ThriftInvalidValueException,
        '-0.0 is not a valid Thrift datum',
      );
  }

  public static function providerRecordsNoValueCanHold(): dict<string, shape(
    'record' => facebook\thrift\type_system\SerializableRecord,
    'type' => ThriftTypeRef,
    'message' => string,
  )> {
    $i32 = (int $i) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('int32Datum' => $i),
      );
    return dict[
      'empty' => shape(
        'record' =>
          facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
        'type' => ThriftTypeSystem::i32(),
        'message' => 'SerializedRecord cannot be empty',
      ),
      'repeated set element' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('setDatum' => vec[$i32(1), $i32(1)]),
        ),
        'type' => ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
        'message' => 'Duplicate element in setDatum',
      ),
      'repeated map key' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape(
            'mapDatum' => Vec\map(
              vec[tuple(1, 10), tuple(1, 20)],
              $e ==>
                facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
                  shape('key' => $i32($e[0]), 'value' => $i32($e[1])),
                ),
            ),
          ),
        ),
        'type' => ThriftTypeSystem::mapOf(
          ThriftTypeSystem::i32(),
          ThriftTypeSystem::i32(),
        ),
        'message' => 'Duplicate element in mapDatum',
      ),
      'NaN' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('float64Datum' => Math\NAN),
        ),
        'type' => ThriftTypeSystem::double(),
        'message' => 'NaN is not a valid Thrift datum',
      ),
      '-0.0' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('float64Datum' => (float)'-0'),
        ),
        'type' => ThriftTypeSystem::double(),
        'message' => '-0.0 is not a valid Thrift datum',
      ),
      'text that isn\'t UTF-8' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('textDatum' => "\xff"),
        ),
        'type' => ThriftTypeSystem::string(),
        'message' => "UTF-8 validation failed for '\xff'",
      ),
    ];
  }

  /**
   * As C++ rejects such records when it reads them.
   */
  <<DataProvider('providerRecordsNoValueCanHold')>>
  public function testRecordsNoValueCanHold(
    facebook\thrift\type_system\SerializableRecord $record,
    ThriftTypeRef $type,
    string $message,
  ): void {
    expect(() ==> ThriftDynamicValue::fromRecord($record, $type))
      ->toThrow(nameof ThriftInvalidRecordException, $message);
  }

  public static function providerOpaqueAliasTargets(
  ): dict<string, (facebook\thrift\type_system\TypeId, IThriftDynamicValue)> {
    $i32 = ThriftTypeSystem::i32();
    return dict[
      'i32' => tuple(ThriftTypeIds::i32(), ThriftDynamicValue::makeI32(7)),
      'double' =>
        tuple(ThriftTypeIds::double(), ThriftDynamicValue::makeDouble(0.5)),
      'list' => tuple(
        ThriftTypeIds::list(ThriftTypeIds::i32()),
        ThriftDynamicValue::makeList(ThriftTypeSystem::listOf($i32), vec[1, 2]),
      ),
      'set' => tuple(
        ThriftTypeIds::set(ThriftTypeIds::string()),
        ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
          vec['a'],
        ),
      ),
      'natively keyed map' => tuple(
        ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::i32()),
        ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf(ThriftTypeSystem::string(), $i32),
          vec[tuple('a', 1)],
        ),
      ),
      'hash-keyed map' => tuple(
        ThriftTypeIds::map(ThriftTypeIds::double(), ThriftTypeIds::i32()),
        ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf(ThriftTypeSystem::double(), $i32),
          vec[tuple(1.5, 1)],
        ),
      ),
    ];
  }

  /**
   * An alias value keeps its alias type through `makeDefault`, `fromRecord`
   * and `readFrom`, and its record and bytes are its target's.
   */
  <<DataProvider('providerOpaqueAliasTargets')>>
  public function testOpaqueAliasHoldsItsTargetsData(
    facebook\thrift\type_system\TypeId $target_type,
    IThriftDynamicValue $target,
  ): void {
    $uri = 'meta.com/thrift/test/Alias';
    $alias = (new ThriftTypeSystemBuilder())
      ->addType($uri, ThriftTypeDefinitionHelper::opaqueAlias($target_type))
      ->build()
      ->userDefined($uri)
      ->asOpaqueAlias();
    expect(ThriftDynamicValue::makeDefault($alias)->type()->typeName())
      ->toEqual($uri);
    $value = ThriftDynamicValue::makeOpaqueAlias($alias, $target);
    expect($value->type()->typeName())->toEqual($uri);
    expect($value->isEqualTo($target))->toBeFalse();
    expect($value->toRecord())->toBePHPEqual($target->toRecord());
    $from_record = ThriftDynamicValue::fromRecord($value->toRecord(), $alias);
    expect($from_record->type()->typeName())->toEqual($uri);
    expect($from_record->isEqualTo($value))->toBeTrue();
    $bytes = (IThriftDynamicValue $v) ==> {
      $buffer = new TMemoryBuffer();
      $v->writeTo(new TCompactProtocolAccelerated($buffer));
      return $buffer->getBuffer();
    };
    expect($bytes($value))->toEqual($bytes($target));
    $read = ThriftDynamicValue::readFrom(
      $alias,
      new TCompactProtocolAccelerated(new TMemoryBuffer($bytes($value))),
    );
    expect($read->type()->typeName())->toEqual($uri);
    expect($read->isEqualTo($value))->toBeTrue();
  }

  public function testOpaqueAliasValues(): void {
    $user_id = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::USER_ID)
      ->asOpaqueAlias();
    expect(ThriftDynamicValue::makeDefault($user_id)->asI32())->toEqual(0);
    $seven = ThriftDynamicValue::makeOpaqueAlias($user_id, 7);
    expect($seven->asI32())->toEqual(7);
    expect(
      ThriftDynamicValue::makeSet(ThriftTypeSystem::setOf($user_id), vec[7])
        ->contains($seven),
    )->toBeTrue();
    expect(
      () ==> ThriftDynamicValue::makeOpaqueAlias(
        $user_id,
        ThriftDynamicValue::makeI64(7),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Value of type 'i64' doesn't match type 'i32'",
    );

    $uri = 'meta.com/thrift/test/Ratio';
    $ratio = (new ThriftTypeSystemBuilder())
      ->addType(
        $uri,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::double()),
      )
      ->build()
      ->userDefined($uri)
      ->asOpaqueAlias();
    $ratios =
      ThriftDynamicValue::makeSet(ThriftTypeSystem::setOf($ratio), vec[0.5]);
    expect($ratios->contains(ThriftDynamicValue::makeOpaqueAlias($ratio, 0.5)))
      ->toBeTrue();
    expect($ratios->contains(ThriftDynamicValue::makeOpaqueAlias($ratio, 0.25)))
      ->toBeFalse();
  }

  public static function providerOrder(): dict<string, shape(
    'smaller' => IThriftDynamicValue,
    'larger' => IThriftDynamicValue,
  )> {
    $types = ThriftTypeSystemTestFixture::typeSystem();
    $point_type =
      $types->userDefined(ThriftTypeSystemTestFixture::POINT)->asStruct();
    $shape_type =
      $types->userDefined(ThriftTypeSystemTestFixture::SHAPE)->asUnion();
    $point = (int $x, ?string $label = null) ==> ThriftDynamicValue::makeStruct(
      $point_type,
      $label is null
        ? dict['x' => ThriftDynamicValue::makeI32($x)]
        : dict[
            'x' => ThriftDynamicValue::makeI32($x),
            'label' => ThriftDynamicValue::makeString($label),
          ],
    );
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $i32s = (vec<int> $ints) ==> Vec\map($ints, $i32);
    $list = (vec<int> $ints) ==> ThriftDynamicValue::makeList(
      ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      $i32s($ints),
    );
    $set = (vec<int> $ints) ==> ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
      $i32s($ints),
    );
    $map = (vec<(int, int)> $entries) ==> ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32()),
      Vec\map($entries, $e ==> tuple($i32($e[0]), $i32($e[1]))),
    );
    $double = (float $d) ==> ThriftDynamicValue::makeDouble($d);
    $string = (string $s) ==> ThriftDynamicValue::makeString($s);
    return dict[
      'false before true' => shape(
        'smaller' => ThriftDynamicValue::makeBool(false),
        'larger' => ThriftDynamicValue::makeBool(true),
      ),
      'negative before positive' => shape(
        'smaller' => ThriftDynamicValue::makeI64(-5),
        'larger' => ThriftDynamicValue::makeI64(3),
      ),
      '-NaN before -Infinity' => shape(
        'smaller' => $double(ThriftFloatText::negativeNaN()),
        'larger' => $double(-INF),
      ),
      'Infinity before NaN' => shape(
        'smaller' => $double(INF),
        'larger' => $double(Math\NAN),
      ),
      'strings bytewise, not as numbers' => shape(
        'smaller' => $string('10'),
        'larger' => $string('9'),
      ),
      'prefix first' => shape(
        'smaller' => $string('a'),
        'larger' => $string('ab'),
      ),
      'binary bytewise' => shape(
        'smaller' => ThriftDynamicValue::makeBinary("\x01"),
        'larger' => ThriftDynamicValue::makeBinary("\xff"),
      ),
      'lists element by element' => shape(
        'smaller' => $list(vec[1, 5]),
        'larger' => $list(vec[2]),
      ),
      'list prefix first' => shape(
        'smaller' => $list(vec[1]),
        'larger' => $list(vec[1, 2]),
      ),
      'sets by sorted elements' => shape(
        'smaller' => $set(vec[3, 1]),
        'larger' => $set(vec[2]),
      ),
      'set prefix first' => shape(
        'smaller' => $set(vec[1]),
        'larger' => $set(vec[2, 1]),
      ),
      'maps by keys first' => shape(
        'smaller' => $map(vec[tuple(1, 20)]),
        'larger' => $map(vec[tuple(2, 0)]),
      ),
      'maps by keys, then values' => shape(
        'smaller' => $map(vec[tuple(1, 10)]),
        'larger' => $map(vec[tuple(1, 20)]),
      ),
      'map prefix first' => shape(
        'smaller' => $map(vec[tuple(1, 10)]),
        'larger' => $map(vec[tuple(2, 0), tuple(1, 10)]),
      ),
      'unset field first' => shape(
        'smaller' => $point(1),
        'larger' => $point(1, 'a'),
      ),
      'fields in id order' => shape(
        'smaller' => $point(1, 'z'),
        'larger' => $point(2, 'a'),
      ),
      'empty union first' => shape(
        'smaller' => ThriftDynamicValue::makeDefault($shape_type),
        'larger' =>
          ThriftDynamicValue::makeUnion($shape_type, 'point', $point(9)),
      ),
      'larger union field id first' => shape(
        'smaller' =>
          ThriftDynamicValue::makeUnion($shape_type, 'radius', $double(1.0)),
        'larger' =>
          ThriftDynamicValue::makeUnion($shape_type, 'point', $point(1)),
      ),
      'union field by value' => shape(
        'smaller' =>
          ThriftDynamicValue::makeUnion($shape_type, 'radius', $double(1.0)),
        'larger' =>
          ThriftDynamicValue::makeUnion($shape_type, 'radius', $double(2.0)),
      ),
      'any by its type before its bytes' => shape(
        'smaller' => ThriftDynamicValue::makeAnyOf($string('a')),
        'larger' => ThriftDynamicValue::makeAnyOf($i32(1)),
      ),
      'any by its AnyStruct' => shape(
        'smaller' => ThriftDynamicValue::makeAnyOf($i32(1)),
        'larger' => ThriftDynamicValue::makeAnyOf($i32(2)),
      ),
    ];
  }

  <<DataProvider('providerOrder')>>
  public function testCompareTo(
    IThriftDynamicValue $smaller,
    IThriftDynamicValue $larger,
  ): void {
    expect($smaller->compareTo($larger))->toBeLessThan(0);
    expect($larger->compareTo($smaller))->toBeGreaterThan(0);
    expect($smaller->compareTo($smaller))->toEqual(0);
  }

  /**
   * Values `isEqualTo` finds equal compare as 0; values of different types
   * don't compare.
   */
  public function testEqualValuesCompareEqual(): void {
    expect(
      ThriftDynamicValue::makeDouble(-0.0)
        ->compareTo(ThriftDynamicValue::makeDouble(0.0)),
    )->toEqual(0);
    $set = ThriftTypeSystem::setOf(ThriftTypeSystem::i32());
    $i32s = (vec<int> $ints) ==>
      Vec\map($ints, $i ==> ThriftDynamicValue::makeI32($i));
    expect(
      ThriftDynamicValue::makeSet($set, $i32s(vec[1, 2]))
        ->compareTo(ThriftDynamicValue::makeSet($set, $i32s(vec[2, 1]))),
    )->toEqual(0);
    expect(
      () ==> ThriftDynamicValue::makeI32(1)
        ->compareTo(ThriftDynamicValue::makeI64(1)),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Cannot compare a value of type 'i32' with one of type 'i64'",
    );
  }

  public function testStructAndUnionUpdates(): void {
    $point = self::point();
    $origin = ThriftDynamicValue::makeDefault($point);
    $labeled = $origin
      ->asStructured()
      ->withField('label', ThriftDynamicValue::makeString('origin'))
      ->withFieldById(1, 3);
    expect($labeled->getField('label')?->asString())->toEqual('origin');
    expect($labeled->getField('x')?->asI32())->toEqual(3);
    expect($origin->asStructured()->hasField('label'))->toBeFalse();
    expect($origin->asStruct()->withoutOptionalField('label'))->toEqual(
      $origin,
    );
    expect(
      $labeled->asStruct()
        ->withoutOptionalField('label')
        ->isEqualTo(ThriftDynamicValue::makeStruct($point, dict[
          'x' => ThriftDynamicValue::makeI32(3),
        ])),
    )->toBeTrue();

    $radius = ThriftDynamicValue::makeDefault(self::shape())
      ->asStructured()
      ->withField('point', $origin)
      ->withFieldById(2, 2.0);
    expect($radius->asUnion()->activeField()?->name())->toEqual('radius');
    $empty = $radius->asUnion()->withoutActiveField();
    expect($empty->isEmpty())->toBeTrue();
    expect($empty->withoutActiveField())->toEqual($empty);
  }

  /**
   * Hashes are cached on first use. An update leaves the original's hash as
   * it was and gives a value that hashes as the equal value built at once;
   * a field set where none was keeps the fields in field order.
   */
  public function testUpdatesLeaveCachedHashesAlone(): void {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $point = self::point();
    $list = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $set = ThriftTypeSystem::setOf(ThriftTypeSystem::i32());
    $map =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $label = ThriftDynamicValue::makeString('a');
    $cases = vec[
      tuple(
        ThriftDynamicValue::makeStruct($point, dict['x' => $i32(1)]),
        (IThriftDynamicValue $v) ==> $v->asStruct()->withField('label', $label),
        ThriftDynamicValue::makeStruct(
          $point,
          dict['x' => $i32(1), 'label' => $label],
        ),
      ),
      tuple(
        ThriftDynamicValue::makeUnion(
          self::shape(),
          'radius',
          ThriftDynamicValue::makeDouble(1.0),
        ),
        (IThriftDynamicValue $v) ==> $v->asUnion()->withField('radius', 2.0),
        ThriftDynamicValue::makeUnion(
          self::shape(),
          'radius',
          ThriftDynamicValue::makeDouble(2.0),
        ),
      ),
      tuple(
        ThriftDynamicValue::makeList($list, vec[$i32(1)]),
        (IThriftDynamicValue $v) ==> $v->asList()->withAppended($i32(2)),
        ThriftDynamicValue::makeList($list, vec[$i32(1), $i32(2)]),
      ),
      tuple(
        ThriftDynamicValue::makeSet($set, vec[$i32(1)]),
        (IThriftDynamicValue $v) ==> $v->asSet()->withInserted($i32(2)),
        ThriftDynamicValue::makeSet($set, vec[$i32(2), $i32(1)]),
      ),
      tuple(
        ThriftDynamicValue::makeMap($map, vec[tuple($i32(1), $i32(1))]),
        (IThriftDynamicValue $v) ==> $v->asMap()->withEntry($i32(1), 2),
        ThriftDynamicValue::makeMap($map, vec[tuple($i32(1), $i32(2))]),
      ),
    ];
    foreach ($cases as list($original, $update, $built)) {
      $before = $original->hash();
      $updated = $update($original);
      expect($original->hash())->toEqual($before);
      expect($updated->hash())->toEqual($built->hash());
      expect($updated->hash())->toNotEqual($before);
    }
  }

  public function testListUpdates(): void {
    $type = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $list = ThriftDynamicValue::makeList($type, vec[
      ThriftDynamicValue::makeI32(1),
      ThriftDynamicValue::makeI32(2),
    ])->asList();
    $updated = $list
      ->withElement(0, ThriftDynamicValue::makeI32(10))
      ->withAppended(3)
      ->withPrepended(ThriftDynamicValue::makeI32(0))
      ->withInsertedAt(4, ThriftDynamicValue::makeI32(4))
      ->withoutElementAt(2)
      ->withExtended($list);
    expect(Vec\map($updated->elements(), $e ==> $e->asI32()))
      ->toEqual(vec[0, 10, 3, 4, 1, 2]);
    expect(Vec\map($list->elements(), $e ==> $e->asI32()))->toEqual(vec[1, 2]);
    expect(
      $list->withExtended(
        ThriftDynamicValue::makeDefault(
          ThriftTypeSystem::listOf(ThriftTypeSystem::i64()),
        )->asList(),
      ),
    )->toEqual($list);

    $points = ThriftDynamicValue::makeDefault(
      ThriftTypeSystem::listOf(self::point()),
    )->asList();
    $origin = ThriftDynamicValue::makeDefault(self::point());
    expect($points->withAppended($origin)->get(0)?->isEqualTo($origin))
      ->toBeTrue();
  }

  /**
   * Native and hashed sets and maps: an update keeps the order of the rest
   * and leaves the original as it was, a value already there or a missing key
   * changes nothing, `-0.0` is the key `0.0`, and the rest are still found
   * after a removal.
   */
  public function testSetAndMapUpdates(): void {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $double = (float $d) ==> ThriftDynamicValue::makeDouble($d);
    $set = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
      vec[$i32(1), $i32(2)],
    )->asSet();
    expect($set->withInserted($i32(1)))->toEqual($set);
    expect($set->withoutElement($i32(9)))->toEqual($set);
    expect(Vec\map(
      $set->withInserted($i32(3))->withoutElement($i32(2))->elements(),
      $e ==> $e->asI32(),
    ))->toEqual(vec[1, 3]);
    expect(Vec\map($set->elements(), $e ==> $e->asI32()))->toEqual(vec[1, 2]);

    $doubles = ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
      vec[$double(1.5), $double(0.0)],
    )->asSet();
    expect($doubles->withInserted($double(-0.0))->count())->toEqual(2);
    $smaller =
      $doubles->withInserted($double(2.5))->withoutElement($double(1.5));
    expect(Vec\map($smaller->elements(), $e ==> $e->asDouble()))
      ->toEqual(vec[0.0, 2.5]);
    expect($smaller->contains($double(2.5)))->toBeTrue();
    expect($smaller->withInserted($double(1.5))->count())->toEqual(3);
    expect($doubles->count())->toEqual(2);
    expect($doubles->withoutElement($double(-0.0))->count())->toEqual(1);

    $map = ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32()),
      vec[tuple($i32(1), $i32(10)), tuple($i32(2), $i32(20))],
    )->asMap();
    expect($map->withoutKey($i32(9)))->toEqual($map);
    expect(Vec\map(
      $map->withEntry($i32(1), 11)
        ->withEntry($i32(3), $i32(30))
        ->withoutKey($i32(2))
        ->entries(),
      $e ==> tuple($e[0]->asI32(), $e[1]->asI32()),
    ))->toEqual(vec[tuple(1, 11), tuple(3, 30)]);

    $hashed = ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::double(),
        ThriftTypeSystem::i32(),
      ),
      vec[tuple($double(1.5), $i32(1)), tuple($double(0.0), $i32(2))],
    )->asMap();
    $updated = $hashed->withEntry($double(-0.0), 20)
      ->withEntry($double(3.5), 3)
      ->withoutKey($double(1.5));
    expect(Vec\map(
      $updated->entries(),
      $e ==> tuple($e[0]->asDouble(), $e[1]->asI32()),
    ))->toEqual(vec[tuple(0.0, 20), tuple(3.5, 3)]);
    expect($updated->get($double(3.5))?->asI32())->toEqual(3);
    expect($hashed->get($double(1.5))?->asI32())->toEqual(1);
  }

  /**
   * Updates of a container of an opaque alias type keep the alias type.
   */
  public function testUpdatesKeepAliasTypes(): void {
    $prefix = 'meta.com/thrift/test/';
    $types = (new ThriftTypeSystemBuilder())
      ->addType(
        $prefix.'Ids',
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::list(ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        $prefix.'IdSet',
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::set(ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        $prefix.'Counts',
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::map(ThriftTypeIds::i32(), ThriftTypeIds::i32()),
        ),
      )
      ->build();
    $alias = (string $name) ==> $types->userDefined($prefix.$name);
    $i32 = ThriftDynamicValue::makeI32(1);
    $updated = vec[
      ThriftDynamicValue::makeDefault($alias('Ids'))->asList()->withAppended(1),
      ThriftDynamicValue::makeDefault($alias('IdSet'))->asSet()
        ->withInserted($i32),
      ThriftDynamicValue::makeDefault($alias('Counts'))->asMap()
        ->withEntry($i32, 2),
    ];
    expect(Vec\map($updated, $value ==> $value->type()->typeName()))->toEqual(
      vec[$prefix.'Ids', $prefix.'IdSet', $prefix.'Counts'],
    );
  }

  public static function providerUpdateErrors(): dict<string, shape(
    'update' => (function(): IThriftDynamicValue),
    'message' => string,
  )> {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $list = ThriftDynamicValue::makeList(
      ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      vec[$i32(1)],
    )->asList();
    $point = ThriftDynamicValue::makeDefault(self::point());
    $map = ThriftDynamicValue::makeDefault(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32()),
    )->asMap();
    return dict[
      'list index past the end' => shape(
        'update' => () ==> $list->withElement(1, 2),
        'message' => 'Index 1 is out of range for a list of size 1',
      ),
      'negative list index' => shape(
        'update' => () ==> $list->withElement(-1, 2),
        'message' => 'Index -1 is out of range for a list of size 1',
      ),
      'removing past the end' => shape(
        'update' => () ==> $list->withoutElementAt(1),
        'message' => 'Index 1 is out of range for a list of size 1',
      ),
      'insert index past the size' => shape(
        'update' => () ==> $list->withInsertedAt(2, 2),
        'message' => 'Index 2 is out of range for a list of size 1',
      ),
      'element of the wrong type' => shape(
        'update' => () ==> $list->withAppended(ThriftDynamicValue::makeI64(2)),
        'message' => "Value of type 'i64' doesn't match type 'i32'",
      ),
      'extending with another element type' => shape(
        'update' => () ==> $list->withExtended(
          ThriftDynamicValue::makeList(
            ThriftTypeSystem::listOf(ThriftTypeSystem::i64()),
            vec[2],
          )->asList(),
        ),
        'message' => "List of 'i64' can't extend a list of 'i32'",
      ),
      'set element of the wrong type' => shape(
        'update' => () ==> ThriftDynamicValue::makeDefault(
          ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
        )->asSet()->withInserted($i32(1)),
        'message' => "Value of type 'i32' doesn't match type 'double'",
      ),
      'field of the wrong type' => shape(
        'update' => () ==> $point->asStruct()->withField('x', 'a'),
        'message' => "Raw data doesn't match type 'i32'",
      ),
      'unsetting a non-optional field' => shape(
        'update' => () ==> $point->asStruct()->withoutOptionalField('x'),
        'message' => "Field 'x' is not optional and cannot be cleared",
      ),
      'unsetting a non-optional field by id' => shape(
        'update' => () ==> $point->asStruct()->withoutOptionalFieldById(1),
        'message' => "Field 'x' is not optional and cannot be cleared",
      ),
      'map key of the wrong type' => shape(
        'update' => () ==> $map->withEntry(ThriftDynamicValue::makeI64(1), 1),
        'message' => "Value of type 'i64' doesn't match type 'i32'",
      ),
      'map value of the wrong type' => shape(
        'update' => () ==> $map->withEntry($i32(1), 'a'),
        'message' => "Raw data doesn't match type 'i32'",
      ),
    ];
  }

  <<DataProvider('providerUpdateErrors')>>
  public function testUpdateErrors(
    (function(): IThriftDynamicValue) $update,
    string $message,
  ): void {
    expect($update)->toThrow(nameof ThriftInvalidValueException, $message);
  }

  /**
   * Annotation records type through a type system and back, as C++
   * `deserializeAnnotations` and `serializeAnnotations`: Thrift's own
   * annotations are left out and the first value of a URI wins.
   */
  public function testAnnotationRecords(): void {
    $experimental = 'facebook.com/thrift/annotation/Experimental';
    $types = (new ThriftTypeSystemBuilder())
      ->addTypes(ThriftTypeSystemTestFixture::serialized())
      ->addType($experimental, ThriftTypeDefinitionHelper::struct(vec[]))
      ->build();
    $point = $types->userDefined(ThriftTypeSystemTestFixture::POINT)
      ->asStruct();
    $first = ThriftDynamicValue::makeStruct($point, dict[
      'x' => ThriftDynamicValue::makeI32(1),
    ]);
    $records = ThriftDynamicValue::toAnnotationRecords(vec[
      ThriftDynamicValue::makeDefault($types->userDefined($experimental)),
      $first,
      ThriftDynamicValue::makeStruct($point, dict[
        'x' => ThriftDynamicValue::makeI32(2),
      ]),
    ]);
    expect(Vec\keys($records))->toEqual(
      vec[ThriftTypeSystemTestFixture::POINT],
    );
    $annotations = ThriftDynamicValue::fromAnnotationRecords($records, $types);
    expect($annotations[ThriftTypeSystemTestFixture::POINT]->isEqualTo($first))
      ->toBeTrue();

    expect(
      () ==> ThriftDynamicValue::fromAnnotationRecords(
        dict[$experimental => $first->toRecord()],
        ThriftTypeSystemTestFixture::typeSystem(),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Type with URI '".$experimental."' is not defined in this TypeSystem.",
    );
    expect(
      () ==> ThriftDynamicValue::toAnnotationRecords(
        vec[ThriftDynamicValue::makeI32(1)],
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Type 'i32' is not a struct.",
    );
  }

  private static function shape(): ThriftUnionTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE)
      ->asUnion();
  }

  private static function point(): ThriftStructTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT)
      ->asStruct();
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
      ->userDefined($uri)
      ->asStruct();
  }

  private static function color(): ThriftEnumTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::COLOR)
      ->asEnum();
  }
}
